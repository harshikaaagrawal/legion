20261205212853_claim_launch_failure_times, of dispatch://INFRA-8048, adds the columns `claims.launch_failure_times`, the moments of a claim's failed launches within the hour, the empty array on every claim it finds, `claims.readmissions`, the newest re-admission of each issue whose reset a claim took, the empty object on every claim it finds, `issues.readmitted_generation` and `issues.readmitted_seq`, the generation of an issue its newest re-admission opened and the sequence of that move in its Dispatch event log, 0 on every issue it finds, and `issues.children_wait_readmission`, `plan_tasks.children_wait_readmission` and `plan_tasks.start_readmission`, the re-admission a waiting start keeps, null on every row it finds; it touches none of the six, so the block holds over it, and it writes no outbox kind check and inserts no row into `outbox_kinds`; a rollback past it first runs the ways back of 20261206053940_sign_off_wake, then 20261203182606_release_suspends_claims, then 20261203182604_pod_resume_claim, then 20261203131223_step_suspension_and_delivery_agent, where the store recorded them, since their releases reached main later whatever their stamps, then 20261207001429_production_check_of_each_merge, and then the block of [Rolling back the release that holds a claim to its failed launches within the hour](#rolling-back-the-release-that-holds-a-claim-to-its-failed-launches-within-the-hour), its own section, before 20261205174728_release_cyber_policy_holds and the older releases' ways back.

## Rolling back the release that holds a claim to its failed launches within the hour

This release's migration `20261205212853_claim_launch_failure_times.up.sql` adds `claims.launch_failure_times`, when each failed launch the launch budget counted within the last hour was charged, oldest first, and at most `launch_failure_limit` of them.
A claim whose column holds the limit within the hour is launched no more, and takes no turn of the wake pacing, until the oldest of them is an hour old.
The agent's ready, a retry a person or the controller asks, and the first start of a person's re-admission that reaches the claim empty it; the workflow's every other retry of a failed claim leaves it.
The column keeps that hour across a daemon restart.
It adds `issues.readmitted_generation` and `issues.readmitted_seq`, the generation of an issue that its newest re-admission opened, a person's or the controller's move of it back to `todo`, and the sequence of that move in the issue's Dispatch event log: the issue and that sequence name the re-admission, and every start it produces names it, the key `readmission` of a `supervise` start (`record.SuperviseRequest.Readmission`).
A person's `todo` on a held root, which opens no generation, names its own sequence on the starts it writes and records neither column.
A start a re-admission leaves to a later fact keeps it on the wait that holds the start, a JSON object of the issue and the sequence, or null for none: `issues.children_wait_readmission` and `plan_tasks.children_wait_readmission` on a start the issue's open Dispatch children hold, which the return out of `awaiting_children` names, and `plan_tasks.start_readmission` on a step that waits for its agent and on a stopped task a held root's release left waiting for its first step, which the start of that step names.
It adds `claims.readmissions`, the sequence of the newest re-admission of each issue whose reset the claim took, written with the window it emptied: a claim takes a re-admission only where it is newer than every one of its issue it took, so each re-admission empties each claim's window once, however often the outbox attempts a start and whatever re-admission of another issue came between.
Every row the migration finds takes the defaults: the empty array, which counts no failed launch, since the release before kept no moment of a failed launch to fill it from, and no re-admission, the empty object on a claim and none on an issue or a task, since the release before recorded none.
The release before names each column of `claims`, `issues` and `plan_tasks` it reads and writes, so it neither reads nor writes these, and every row it inserts takes the defaults.
The release before decodes an outbox payload strictly (`DisallowUnknownFields` in `record/outbox.go`) and knows no key `readmission`, so a start left queued with it fails its decode at every attempt, and so does every read of its role's runs.
This release also writes four keys on a `catch-up` notice that the wake pacing held and let out after a wait in its queue: `paced_due`, `paced_passed_by`, `paced_left_ahead` and `paced_late`, the account of the wait that its `supervise: wake ran` line names.
The let-out writes them (`record.ReleaseHeldCatchUp`), the publish strips them, and a re-held copy keeps them (`record.Notice.WithPacingOf`).
The release before knows none of these keys either, so a catch-up let out and still queued at the rollback fails on its backoff for ever, and every later notice for its architect waits behind it.
The migration writes no queued row, so the way back takes these keys off.

Run the way back below in a rollback to a release that does not hold this migration, with every project's daemon on that database stopped.
Which ways back a rollback runs depends on the release it goes to: `git ls-tree --name-only <tag> packages/daemon/internal/store/migrations`, with `<tag>` that release's tag, lists the migrations that release holds, and `select version from schema_version order by version desc` lists the versions the store recorded.
A rollback runs the way back of each migration that the store recorded and that release does not hold, newest first, whatever its version (a version number does not say which release added a migration, so one below `20261201223437_done_by_checks`, such as `20261201090000_run_retro_beside_merge`, can be one of them), each as that migration's own rollback section gives it, and at the place of `20261201223437` in that order block A of [the release that closes an issue when its checks pass](20261201223437_done_by_checks.md#rolling-back-the-release-that-closes-an-issue-when-its-checks-pass) for each project, and block B only where that release does not hold `20261201223437` either, as that section says.
First run the way back in the header of `20261206053940_sign_off_wake.up.sql` ([`docs/rollbacks/20261206053940_sign_off_wake.md`](20261206053940_sign_off_wake.md)), the last paragraph of that header, where the rollback runs it.
Run this one after `20261203182606_release_suspends_claims`, then `20261203182604_pod_resume_claim`, then `20261203131223_step_suspension_and_delivery_agent`, where the rollback runs them: those releases reached main later despite their lower stamps.
Between those three and this one, run the way back of `20261207001429_production_check_of_each_merge`, where the rollback runs it.
Run it before the way back of [the release that releases the claims held for OpenAI's cyber_policy refusal](20261205174728_release_cyber_policy_holds.md), then that of [the starting time's release of dispatch://INFRA-4113](20261205154717_claim_starting_since.md), then that of [the release that keeps the cap's prompt for its agent](20261204085751_cap_prompt.md#rolling-back-the-release-that-keeps-the-caps-prompt-for-its-agent), then that of [the release that clears stacked merge snapshots](20261204000500_stacked_merge_snapshots.md#rolling-back-the-release-that-clears-stacked-merge-snapshots), and before the remaining older releases' ways back.
It touches only `claims.launch_failure_times`, `claims.readmissions`, `issues.readmitted_generation`, `issues.readmitted_seq`, `issues.children_wait_readmission`, `plan_tasks.children_wait_readmission`, `plan_tasks.start_readmission`, the key `readmission` of each queued `supervise` row, the keys `paced_due`, `paced_passed_by`, `paced_left_ahead` and `paced_late` of each queued `notice` row and this migration's version row, which no other way back reads or writes (each way back that strips a key of a queued row strips its own), so it changes nothing another way back depends on.
Run it with `psql '<postgres_dsn>' -X -v ON_ERROR_STOP=1`.
It is one transaction, and each of its statements runs again with no error.

```sql
begin;
update outbox set payload = payload - 'readmission' where kind = 'supervise' and payload ? 'readmission';
update outbox set payload = payload - 'paced_due' - 'paced_passed_by' - 'paced_left_ahead' - 'paced_late'
where kind = 'notice' and (payload ? 'paced_due' or payload ? 'paced_passed_by' or payload ? 'paced_left_ahead' or payload ? 'paced_late');
alter table claims drop column if exists launch_failure_times;
alter table claims drop column if exists readmissions;
alter table issues drop column if exists readmitted_generation;
alter table issues drop column if exists readmitted_seq;
alter table issues drop column if exists children_wait_readmission;
alter table if exists plan_tasks drop column if exists children_wait_readmission;
alter table if exists plan_tasks drop column if exists start_readmission;
delete from schema_version where version = 20261205212853;
commit;
```

The header of `20261205212853_claim_launch_failure_times.up.sql` carries this same block.

The way back takes the key `readmission` off each queued `supervise` row and the four keys of a wait's account off each queued `notice` row, and leaves every other key, so the release before starts the claim as it did, a re-admission's start leaving the hour of the claim's failed launches as its every other start does, and publishes each catch-up as it did; it drops the seven columns and deletes this migration's version row, so the roll forward applies the migration again and gives every row the defaults.
What the drops cost is the hour of each claim's failed launches and the re-admissions on record: after the roll forward a claim held for its failed launches counts none, so a claim that keeps failing to start launches up to `launch_failure_limit` more times before the hold meets it again, and the first phase of an issue re-admitted before the rollback, or a start a re-admission left waiting then, names no re-admission.
What the strip costs is the account of the wait in the `supervise: wake ran` line of each catch-up it strips, which the release before does not write anyway.
