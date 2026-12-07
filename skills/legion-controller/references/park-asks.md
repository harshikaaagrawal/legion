# Asking whether to park a tree

Read this when a wake or the walk sends you a tree whose wait has a cause that stays, when a person answers a park ask, and when the weekly plan defers a root ([A root the plan defers](#a-root-the-plan-defers)). The tree stays admitted and keeps working while you ask. A comment or reply from any session counts as yours, since your session id changes.

## The key of each wait

Each wait has a `<key>`, the same at every run but for the words that say what an issue delivers or what an event is, and a `<cause>`, its wording today: what the tree waits on and what ends the wait, in plain words that do not repeat the key. Build the key exactly from `read_state` (an event's key from its reference, below), and its words about what an issue delivers from that issue. A comment's second line matches `<key>` when it is the key word for word but for those words, or is exactly the key's older form, which a comment from before this form holds:

- an escalated hold: `Held in <heldFrom>: the issue that <what it delivers> (dispatch://<ISSUE>), whose <role> failed at <failure.at>.`, from `issues.<ISSUE>.heldFrom`, that phase's role and `issues.<ISSUE>.workers.<role>.claim.failure.at` (older: `held <ISSUE> in <heldFrom> (<role>) at <failure.at>`);
- a failed root architect: `architect failed: <cause word> at <failure.at>`, from `issues.<KEY>.architect.failure`'s `cause` and `at`;
- the owner of a root's acceptance that the daemon starts again at each failure: `The architect that owns the acceptance of the tree that <what its root delivers> (dispatch://<KEY>) fails at each start, in Legion's run <n> of that root.`, from `issues.<KEY>.generation` (older: `owner of <KEY>'s acceptance fails, generation <n>`): the restart clears `issues.<KEY>.architect.failure` and `failure.at` changes at each failure, so the key names neither;
- an event outside Legion: `Waits on an event outside Legion: <the event, in plain words> (<its reference>).` (older: `event: <its reference>`) (below).

With no `failure.at` (`<n>` is `issues.<ISSUE>.generation`), a hold's key ends `failed in Legion's run <n> of that issue.` in place of `failed at <failure.at>.`, and any other key, the older forms included, ends `generation <n>` in place of `at <failure.at>`. A tree with an escalated hold or a failed architect takes that key, never an event's.

## Ask

1. Find your earlier ask for this key:

   ```text
   notes=$(dispatch api --path '/api/v1/issues/<root>/comments') || { printf 'Dispatch read failed: %s\n' "$notes" >&2; exit 1; }
   printf '%s' "$notes" | jq -cn 'input | if type == "array" then [.[] | select(.author.kind == "session" and (.body | startswith("Asked whether to park: "))) | {id, created_at, body}] else error("Dispatch did not answer the list") end'
   ```

   Take the newest whose second line matches `<key>`, and `dispatch read --ref` the ask its first line names. Open, resolved with no answer, or your reply under it starts `Left admitted`: do nothing. Answered with no reply of yours: step 4. Your reply starts `Parked` or `Not parked`: the ask is spent; go on to step 2. No such comment: step 2.
2. Open a `dispatch ask` naming the root and `<cause>`, options `Park it` and `Leave it admitted`, saying that after a park Legion sets the root back to `todo` when the wait ends. Follow it (`dispatch follow --ask '<ref>'`). Comment on the root (`dispatch comment --issue <root> --body-file -`): first line `Asked whether to park: the person answers in this ask, which names the cause below (dispatch://<ASK KEY>/ask/<id>)`, second line `<key>`, then `<cause>`.
3. Name the tree and the ask in the day's report while it is open.
4. On `Park it`, while the root's `phase` is not `done` and the key `read_state` builds now still matches the ask comment's second line (for the owner of a root's acceptance: while the root stands in `accepting` at that generation): park the tree, with a comment citing the answer whose first line is `Parked by Legion while it waits on: <cause>`, the mark that makes the park your own hold. Otherwise, or on `Leave it admitted`, move nothing. Then reply under the ask, first line exactly `Parked the tree that <what its root delivers, in plain words> (dispatch://<root>)`, `Not parked: the tree that <what its root delivers> (dispatch://<root>) stays as it was, because <why, in plain words, with the field of read_state or the status that shows it and the time you read it>` or `Left admitted the tree that <what its root delivers> (dispatch://<root>)` (`dispatch comment --issue <the ask's issue> --reply-to-ask '<ask id>' --body-file -`). Dispatch cannot resolve an answered ask, so that reply is its record.

Set a root parked with that mark back to `todo` once its cause is gone or its event has happened, with a comment on the root citing the mark and what you checked; or when a person asks, or a person's decision after the park gives it a next step (`skill://legion-controller/references/parked-decisions.md`).

## A tree that waits on an event outside Legion

A wait that a `blocked_by` link names gives its slot back by itself: there is nothing to ask. For any other event outside Legion (a deploy, another project's release, a vendor, a person outside the company) the tree keeps its slot: ask as above, with an event's key. Its reference is one fixed reference: a `dispatch://` reference, or a pull request, release or run URL, or the message that names what the tree waits on. Choose it at the first ask, and after that copy it from that ask's comment, whichever form of the key the comment holds.

## A root the plan defers

A labelled root the daemon queued or runs, which the weekly plan says to defer, is parked at your next pass only when the plan's line names a person's request: `set_status` to `backlog` (`icebox` for longer) at its `sequence` (`skill://legion-controller/references/session.md#sequence`), citing that request in a comment. A plan row with no such request moves nothing. Ask instead:

1. Find your earlier ask: step 1 of [Ask](#ask), with `Asked whether to defer: ` for `Asked whether to park: `, its second line the plan row. Open or resolved with no answer, or your reply starts `Deferred` or `Let run`: do nothing. Answered with no reply of yours: step 4. Your reply starts `Not deferred`: step 2.
2. Check that Legion runs the root: it carries the label, stands in `admission.active` or `admission.waiting`, and its `phase` is not `done`. If not, do nothing. Else open a `dispatch ask` naming the root and the plan row, options `Defer it` and `Let it run`, follow it, and comment on the root: first line `Asked whether to defer: the person answers in this ask, which quotes the plan row below (dispatch://<ASK KEY>/ask/<id>)`, second line the plan row exactly.
3. Name the row and the ask in the day's report while it is open.
4. On `Defer it` while step 2's check holds, park the root as above, citing the answer. On `Let it run`, move nothing and take the deferral off that plan row with `dispatch doc-edit`. Reply under the ask, first line exactly `Deferred the tree that <what its root delivers> (dispatch://<root>)`, `Not deferred: the tree that <what its root delivers> (dispatch://<root>) is not one Legion runs now` or `Let run the tree that <what its root delivers> (dispatch://<root>)` (`dispatch comment --issue <the ask's issue> --reply-to-ask '<ask id>' --body-file -`).
