---
title: Documents
description: Specs and other documents, versions, margin comments, suggestions, ask blocks, approvals, block links, and search.
sidebar:
  order: 3
---

Every issue has one main document, its **spec**, on the Spec tab. An issue can hold other documents
too, listed on its Artifacts tab, and a project can hold documents that belong to no single issue,
on the project's Documents tab. All of them work the same way.

![An issue's Spec tab, with the document in the middle and comment threads in the margin](/legion/media/dispatch/issue-spec.png)

## Editing

A document is live: you and everyone else with it open edit the same text at the same time, and
see each other's changes as they happen. There is no save button. Dispatch saves what you type as
you go.

A dot at the end of the tab row shows the document's connection: connecting, connected, offline,
or failed. Point at it to read which. A document left open stays connected while nobody types in
it: the page renews its presence every 15 to 18 seconds and Dispatch answers each renewal (a page
that can only read gets an empty answer, since it cannot change who is shown present), so neither
the page nor a proxy in front of Dispatch takes the quiet connection for a dead one.

## Tab and Shift+Tab

If the reference picker shows a highlighted result, `Tab` and `Shift+Tab` insert that result.

Put the caret in a list item's paragraph, or select text that includes list items.
You can select items across nested lists or separate lists, including with `Ctrl+A` (`Command+A` on a Mac).
Each selected item moves one level where it can, and its children move with it.
An empty item is included if the selection starts or ends inside it.
Text outside the list items stays unchanged.
`Tab` moves the items under the item above them unless the move would exceed the document's nesting limit.
`Shift+Tab` moves nested items out one level, just after their parent item.
Later siblings stay at their original depth, now under the last item moved out, so the text stays in order.
Other blocks that follow the nested list keep their indent and follow the moved items.

Bullet and numbered items keep their text and formatting.
Numbered lists count on without gaps.
A numbered sublist created by `Tab` or `Shift+Tab` starts at 1.
If the item above ends in a sublist of the same kind, `Tab` adds the moved items to that sublist.

`Tab` leaves the first item of a list in place but can indent the items selected after it.
`Shift+Tab` leaves top-level items in place but can outdent selected nested items.
If no item can move, the text, caret and focus stay in place.
Decision options stay flat.
In a table, the keys move to the next or previous cell when there is one.
In a heading, quoted paragraph, code block or other paragraph outside a list item, the keys move focus without changing the text.

The same list keys work in a priority description, an issue's Conversation row, and every writing box.
In a textarea, put the caret on a bullet, numbered or task item's marker line.
The item and its descendants move together.
`Shift+Tab` also changes the indentation and numbers of later siblings to keep them as its children.
Other lines stay unchanged.
Dispatch uses the parent item's marker and following whitespace to set the Markdown indentation.
A standard `- ` marker adds two spaces.
Tab stops are four columns apart.
One undo restores the text before one indent or outdent.

To leave a list with the keyboard, press `Control+M`, then immediately `Tab` or `Shift+Tab`.
Use the Control key on a Mac too, not Command.
Another key or leaving the box cancels that exit.
The keyboard shortcuts list (`?`) names these list keys under **Writing**.
Outside a list, both keys move focus as before.
The existing send and close keys do not change.

## Versions

When the text settles, about two seconds after a change, Dispatch records a new version. The
controls at the end of the Spec tab row work with them:

- **Version** picks a version to read. An older version is read-only.
- **Name version** records the current text as a version and asks **What changed?** for a short
  description.
- **Diff vs current** appears while you read an older version, and shows how it differs from the
  current text.

Other documents carry the same controls in their header.

Every version records how big it is stored: a document's markdown in bytes, as a file's are. The
issue's Artifacts tab and the project's Documents tab show each document's latest size beside its
kind, and a document's version list shows every version's, so you can find a document close to
the 1 MiB limit without opening it.

## Comments in the margin

Comments on a document sit in the margin beside the text they are about. On a wide screen the
margin is a column on the right; `Shift+M` hides and shows it. On a narrower screen it opens as a
sheet from the bottom.

![A comment thread in the margin, next to its highlighted text](/legion/media/dispatch/margin-thread.png)

To comment, select some text.
A bar appears with these actions:

- **Comment** opens a comment on the selection. `Ctrl+Alt+M` (`⌘+⌥+M` on a Mac) does the same
  from the keyboard.
- **Suggest** proposes replacement text for the selection.
- **Ask** opens a question on the selection, with an urgency, options, and **Allow multiple**.
- **Define** shows what the selected words mean in this document, beside them.
  Dispatch reads the meaning from what it holds on the document's issue or project, and links to where it read it.
  It changes nothing in the document, and nobody else sees it.
  `Ctrl+Alt+Y` (`⌘+⌥+Y`) does the same while you edit, and `d` while you read.

You can switch between the first three in the composer before you send.
The selection is highlighted in the document, and choosing a highlight opens its thread in the margin.

Define is on every document of an issue or a project: in the editor, in a view you cannot edit, and in a past version.
It answers only where the deployment gives it a model.
Words in an ask block get the question's definition, with the asking agent's answer beside it when that answer comes within a minute ([Define](/legion/dispatch/inbox-and-asks/#define)).
A view you cannot edit offers no Suggest and no Ask.
A file, an image and an agent conversation's upload offer no Define.

A thread is a card with its replies in order. In a thread you can:

- reply,
- edit your own comments,
- **Resolve** the thread when it is done.

Resolved threads fold into **Resolved (N)**. A resolved thread has **Reopen**. The same comments
also appear on the issue's Conversation tab, one card per thread, where a resolved one is listed
under **Closed**.

### Suggestions

A suggestion shows the text it would remove and the text it would add. A person decides it:

- **Accept suggestion** applies the change to the document.
- **Reject suggestion** closes it and leaves the text as it was.

Anyone can propose a suggestion, with **Suggest** or through an agent's tools. Only a person can
accept or reject one.

## Ask blocks

An ask block is a question written into the document itself, at the end of the section it is
about. It shows as a card with its urgency and the word **Decision**, and its options as rows you
can pick. It is an ask like any other: it appears in your Inbox too, and an answer or **Ask back**
made in either place shows in both. Your answer is kept on the ask, not in the document's text:
no version of the document holds your words or the options you chose. Answering, resolving or
declining the ask, or closing or reopening its issue, writes one version of the document. When the
answer, resolve, decline, close or reopen is that version's whole change, the version changes only
the ask block's `state` and, where the ask is answered, `answered_by` and `answered_at`. The block
of an open ask holds no `state`.

A person's **Rewrite** of an ask block ([Rewrite](/legion/dispatch/inbox-and-asks/#rewrite)) is a new version of the document.

To edit an ask block's options, click into its question. The option list appears for that block,
and folds away again when you click elsewhere.

When a document has open ask blocks, a link under the tab row, such as **2 open decisions**, jumps
to the next one.

A decision an agent made is a `decision` block in the spec's `## Decisions` part. It asks nothing.
The issue's Decisions tab lists it for your review
([Issues and projects](/legion/dispatch/issues-and-projects/#the-tabs)).

## Approvals

An agent can ask you to approve a document at its current version. Approval belongs to a version,
the way a code review belongs to a commit. Once someone has asked, the document header shows a chip
with the approval state:

| Chip | Meaning |
| --- | --- |
| `Awaiting approval` | Approval was requested and nobody has reviewed this version yet. |
| `Approved v12` | Version 12 is approved, and it is the latest version. |
| `Approved v12 · changed since` | Version 12 was approved, then a later version changed the document, and Dispatch did not carry the approval to it (below). |
| `Changes requested` | A reviewer asked for changes. |

Choose the chip to see the review history. Beside it:

- **Approve** approves the latest version. When the approved version is out of date, the button
  names the latest one, for example **Approve v13**.
- **Request changes** asks you for a reason, which goes back to the agent.

The request also reaches your Inbox as an **Approval requested** card. Answering either one is the
same review. When you approved an earlier version of the document, the card puts
`Approved at version N on <date> by <who>.` under the question, with a **Show diff** control that
shows what changed between that version and the one you are asked to approve, with every ask
block left out of both, so you read what changed outside the questions you already answered; the
agent's summary names it in a sentence.

An approval stands at the version it names. Dispatch carries it forward to a later version when
that version's text is the text approved, such as an edit undone exactly, or when every change
since that version is one of these, none of which changes a decision:

- An answer to an ask block that version holds, or the block's resolve or decline, whoever gave it.
  Such a change writes one version, which changes only the block's `state`, who answered and when,
  never the answer's words.
- A reading an agent wrote, changed or removed inside a decision or an answered ask.
- An attribute of an ask block that the server owns, which holds no answer.
- What Dispatch's decisions step wrote when it moved answered asks and decisions into the spec's
  `## Decisions` part.
- A check block that gains the mark `subject`, the mark `program`, or both, where its block at that
  version held neither.

Dispatch then records an approval in the approver's name at the new version, with a reason that
begins `Carried forward from the approval of version`. The chip reads `Approved` at that version,
and the review history shows it carried, so nobody asks anyone to approve again what was only
decided or marked. An answer carries an approval that already stands; it never approves a document
nobody approved. After a carry, the approval stands at the version it was carried to, and the next
version is compared with that one: add both marks of a check in one edit, since a check that holds
one mark there and gains the other leaves the document `changed since`. So does any other change,
and the next request shows you the diff: other text, a change of a mark a block already held, a
check's words or other attributes changed beside its marks, an ask block added or removed, a
decided ask block whose question or options were changed, or a request for changes newer than the
approval.

When the architect adds an ask block to a document you approved, that version leaves the document
`changed since`. Your own answer to that block, given in the browser or under a credential with the
approve scope, carries your approval again when it is the whole change since the version you
approved. If text that a person was editing in the browser is settled into the same version as an
answer, the approval does not carry, and the request goes back to its agent.

When Legion's design gate is on, Legion waits for this approval before it builds what a root
issue's spec describes.

## Block links

Every paragraph, list, and other block in a document has a stable link. Put your cursor in a
block and choose **Copy link to block** in the Spec tab row. The link ends in `#b-` and the block's
id. Opening it scrolls to that block and highlights it briefly. Dispatch gives each block its id.
Markdown an agent writes can name one as `{#id}`. Dispatch stores an id of any length, but a block
whose id is longer than 256 bytes is left out of the links between documents: text that links it
is no link, and nothing lists what cites it. A block link names its block only while the
document's key and name and the block's id, `<KEY>/<name>#<id>`, come to at most 2048 bytes, the
bound every reference is held to (References, below); a longer one names no block, and opening it
opens the document.

## References

Anything in Dispatch can be linked with a `dispatch://` reference: `dispatch://CORE-12` for an
issue, `dispatch://CORE-12/spec` for its spec, and similar forms for documents, asks, comments, and
messages. In a document or a comment, a reference shows as a link titled with what it points to.
Rest the pointer on a link, or focus it with the keyboard, to see a preview card.

A reference names what it points to only while the id Dispatch records the link under comes to at
most 2048 bytes: an issue's key, a document's `<KEY>/<name>`, a block's `<KEY>/<name>#<id>`, a
comment's or message's block's `comment/<id>#<block>` or `message/<id>#<block>`, or an ask's,
comment's or message's id. A longer one is no link: your text is posted as written. The
bound decides only what links: a document with a longer name is still read, edited and opened as
any other.

An id can be written short: 8 or more of the characters it starts with name the one item that
carries them, on a page address and in a reference alike, and the page then puts the whole id back
in its address, so an address you copy from the page keeps working. A short id two items share
opens a page listing both.

An issue key on its own, such as `CORE-12`, links to that issue once that issue exists, and `#`
with a question block's id links to that question of the document the text belongs to. Both show
their target's title and both join the **Referenced by** list below, as a `dispatch://` reference
does.

To write a literal `#id` in a document rather than a link to that question, put it in a code
span: a document keeps no escape of its own, since it stores `\#q2` as `#q2`, and code shows as
text on every surface.

Every issue, document, and ask has a **Referenced by** list of what links to it. A document page
shows the list open; an issue shows it in its header.

## Search

Press `Ctrl+K` (`⌘K` on a Mac), or choose **Search** in the sidebar, to open the palette. Press `/`
to open it for search alone.

![The search palette with actions for the current page above search results](/legion/media/dispatch/palette.png)

Search covers issue titles, the latest text of every document, comments, asks and their answers,
and messages. A query needs at least two characters and can be up to 1,000. You can use quotes for
a phrase, `OR` between words, and `-` before a word to leave it out: `"merge queue" -draft`.

A very long text made almost entirely of words that each appear once, such as a list of hundreds
of kilobytes of identifiers, holds more words than one search index entry can. Search then indexes
its opening part, the largest of its first half, quarter, eighth and so on that fits, up to the
last whole word in it, and does not index the words after it. When the opening part has no
whitespace before the cut, none of its words are indexed. An issue is always found by its key.

Results are grouped by the issue or document they belong to. Choosing a document result opens the
document and highlights the first place the words appear. Text typed into a live document can take
about two seconds to show up in search.

[Keyboard shortcuts](/legion/dispatch/keyboard/#the-help-and-the-palette) covers the palette's
other modes.
