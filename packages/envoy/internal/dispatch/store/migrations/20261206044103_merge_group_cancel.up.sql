-- 20261206044103_merge_group_cancel.up.sql
--
-- The merge-group cancel's durable record: each merge-group event of a
-- repository DISPATCH_MERGE_GROUP_CANCELS names, as the delivery intake recorded it before it
-- acknowledged the message, and each force-cancel the cancel worker asked GitHub for. Package
-- internal/dispatch/mergewindow/cancel holds every statement on both tables.
--
-- merge_group_cancel_events: one row for each event and workflow of the list.
--   id                  the row's own number, which the worker's statements name it by.
--   delivery_key        the envelope's dedupe_key, `github.<delivery GUID>`: a repeated delivery of
--                       the same webhook carries it again, and finds this row. The envelope's
--                       event_id, which each publish generates anew, is never the key. One delivery
--                       is one row for each workflow its repository lists (unique with workflow).
--   source_guid         the envelope's source_event_id, GitHub's delivery GUID, for the logs and for
--                       the calls the event made (merge_group_cancel_calls.delivery_guid).
--   repo, workflow      the list's entry: the repository, lowercased, and its workflow file.
--   action              checks_requested or destroyed.
--   head_ref, head_sha  the merge group's gh-readonly-queue branch and its commit.
--   base_ref, base_sha  the branch the group merges into and its commit, as the event names them.
--   reason              GitHub's reason for a destroyed group (dequeued, invalidated, merged); null
--                       where the payload carries none, as checks_requested and an older listener's
--                       payload carry none.
--   issued_at           when the listener made the envelope (its issued_at).
--   received_at         when Dispatch recorded the event, or recorded it again on a reopen.
--   next_due_at         when the worker is next due to act on the event.
--   first_snapshot_at,  the first and the second read of the removed branch and its base, with
--   second_snapshot_at  the branch's commit ('' where the branch was gone) and the base's commit,
--                       each read's three columns null until it is persisted.
--   owner_token         the worker pass that holds the event; null while none does. A pass that
--                       leaves the event waiting for its next due time keeps it held.
--   claim_expires_at    when that hold ends unless it is renewed.
--   request_deadline    when every GitHub request the holder makes has ended.
--                       Another worker takes the event over only once both times have passed.
--   waiting_worker      the worker (one a process) whose pass left the event waiting for
--                       next_due_at under its hold, which lasts past that time: that worker takes
--                       the event back at next_due_at, and no other before the hold has passed;
--                       null while a pass works the event, and while none holds it.
--   decided_at, outcome when the worker decided the event and what it decided; null while open.
--
-- merge_group_cancel_calls: one row for each workflow run a force-cancel was asked for.
--   repo, run_id        the run.
--   delivery_guid       the delivery GUID of the event whose pass asked last.
--   state               attempting from before the request until its answer is recorded;
--                       answered with GitHub's status; unknown where no answer was read, or where a
--                       pass took the event over from the one that was attempting.
--   attempt_owner       the owner token of the pass that asked last, and attempted_at when.
--   http_status         GitHub's status, set exactly when the state is answered.
--   answered_at         when the answer was recorded.
--
-- Two new tables: nothing existing is read, locked or rewritten, and the release before this one
-- neither reads nor writes them, so it rolls beside this one (cmd/dispatch/README.md, "Database
-- migrations"). The census answers 0.
create table merge_group_cancel_events (
    id bigint generated always as identity primary key,
    delivery_key text not null,
    source_guid text not null,
    repo text not null,
    workflow text not null,
    action text not null check (action in ('checks_requested', 'destroyed')),
    head_ref text not null,
    head_sha text not null,
    base_ref text not null,
    base_sha text not null,
    reason text,
    issued_at timestamptz not null,
    received_at timestamptz not null,
    next_due_at timestamptz not null,
    first_snapshot_at timestamptz,
    first_branch_sha text,
    first_base_sha text,
    second_snapshot_at timestamptz,
    second_branch_sha text,
    second_base_sha text,
    owner_token text,
    claim_expires_at timestamptz,
    request_deadline timestamptz,
    waiting_worker text,
    decided_at timestamptz,
    outcome text,
    unique (delivery_key, workflow),
    check ((first_snapshot_at is null) = (first_branch_sha is null)
        and (first_snapshot_at is null) = (first_base_sha is null)),
    check ((second_snapshot_at is null) = (second_branch_sha is null)
        and (second_snapshot_at is null) = (second_base_sha is null)),
    check ((owner_token is null) = (claim_expires_at is null)
        and (owner_token is null) = (request_deadline is null)),
    check (waiting_worker is null or owner_token is not null),
    check ((decided_at is null) = (outcome is null)),
    check (decided_at is null or owner_token is null)
);

-- The open events in the order they fall due: the worker's claim and its read of the next due time.
create index merge_group_cancel_events_due on merge_group_cancel_events (next_due_at) where decided_at is null;

create table merge_group_cancel_calls (
    repo text not null,
    run_id bigint not null,
    delivery_guid text not null,
    state text not null check (state in ('attempting', 'answered', 'unknown')),
    attempt_owner text not null,
    attempted_at timestamptz not null,
    http_status integer,
    answered_at timestamptz,
    primary key (repo, run_id),
    check ((state = 'answered') = (http_status is not null)),
    check (state <> 'answered' or answered_at is not null),
    check (state <> 'attempting' or answered_at is null)
);
