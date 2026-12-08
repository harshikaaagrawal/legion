# Rolling back the release that frees the slot past review

This release adds two columns to `issues`: `moved_at` (`20261111010031_issue_moved_at`), when the daemon last saw that issue move, and `tree_stalled_told_at` (`20261111041503_tree_stalled_told_at`), the movement a tree's stalled notice was told at.
A rollback needs no statement for either one.
An earlier image names neither column anywhere — it neither selects it nor inserts it — so a column it never reads costs it nothing, and only a column a release drops needs a statement to put it back.
`moved_at` keeps its `not null default now()` under that daemon's writes, since the default fills it for every insert that names it nowhere, and a marked row keeps its `tree_stalled_told_at` for the roll forward.
A third migration, `20261110233602_past_review_starts_unmarked`, takes the admission-slot mark off every queued start of `accepting`, `retro` and `merging`, and a rollback needs no statement for that either: the earlier release reads a start with no mark as one claimable at once, which is what it does with every start that carries none.

**A queued `tree-stalled` notice must go before the earlier image is pinned.**
The payload carries only fields an earlier release's `record.ControllerNotice` already names, so the strict decode (`DisallowUnknownFields` in `record/outbox.go`) passes it.
What refuses it is the kind check that `DecodeOutboxPayload` runs after that decode: `validateOutboxPayload` asks a controller notice's kind of `controllerOnlyNoticeKind` and `validNoticeKind`, and neither of them knows `tree-stalled` on the earlier release.
Its `execute` returns that error, which is a permanent refusal for no row, so a row still queued fails and is retried on its backoff for ever and fails every state read that passes it (`WaitingNotices`, `pacedCatchUps`), which is `GET /legion/v1/state` for the whole project.
Run this with the daemon stopped, before the earlier image is pinned:

```sql
delete from outbox where kind = 'controller_notice' and payload->>'kind' = 'tree-stalled';
```

The row's `kind` is `controller_notice`, not `notice`: a controller notice is an outbox kind of its own (`record.ControllerNotice.OutboxKind` answers `controller_notice`), where the statements of the two sections, [Rolling back the release whose cap counts issues](rolling-back-the-release-whose-cap-counts-issues.md#rolling-back-the-release-whose-cap-counts-issues) and [Rolling back the release that keeps a slot to the merge](rolling-back-the-release-that-keeps-a-slot-to-the-merge.md#rolling-back-the-release-that-keeps-a-slot-to-the-merge), name `notice` for rows that were architect notices.
A statement naming `notice` here deletes nothing and leaves the row standing.

**`stalled_tree_notice_hours` must come out of `legion.yaml` in the same change.**
The loader refuses a key it does not know, naming it (`unknown key stalled_tree_notice_hours`), and the earlier release's loader knows nothing of this key, so that daemon refuses to start while the line stands in the file.
Take the line out, and `legion start --check-config` on the earlier image reads the file clean.

What the rollback brings back is the earlier release's slot rule: an issue holds one of the cap's slots through every phase up to its merge, so an issue in `accepting`, `retro` or `merging` counts against the cap again.
That release's first admission pass gives each of them a row again out of its cap, and its `legion state` counts them among the slot holders.
A cap sized for this release's issues at work holds fewer trees in progress once those three count again.

**Every daemon sharing the database moves together.**
Several projects' daemons can share one database ([Daemon-launched controller](../../kubernetes.md#daemon-launched-controller), step 3), and `issues` is one table for all of them, so this release's backfill stamps every project's rows with the moment its migration ran, not only the rows of the daemon that ran it.
A daemon left on the earlier image records no movement of an issue it already holds, because it names `moved_at` nowhere, so those rows keep that one time until that daemon rolls onto this release; a row it inserts takes the column's default, the time of its own write.
Read against that time, its trees are quiet for the whole of the gap, and the first passes after it rolls can tell that project's controller a `tree-stalled` notice for each tree of it that is quiet past `stalled_tree_notice_hours`.
The cost is one notice per tree, cleared by that tree's next movement, which stamps `moved_at` again and lets the measure start from a time the daemon watched.
Upgrade, and roll back, every daemon of one database in the same change.
