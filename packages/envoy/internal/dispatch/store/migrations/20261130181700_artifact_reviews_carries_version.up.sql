-- 20261130181700_artifact_reviews_carries_version.up.sql — the version of the approval that a
-- review Dispatch carried stands for, on the review's row.
--
-- Dispatch carries a person's approval to a later version in the person's name
-- (docs.writeCarriedReview), and until now the carry's only mark was its reason, a sentence of
-- docs/approval_carry.go, so no reader could tell Dispatch's carry from the person's own
-- approval. carries_version is the version the person approved, however many carries stand
-- between, and null on every review that is no carry. Every row written before this migration
-- reads null, and 20261130181734_artifact_reviews_carries_version_backfill fills the carries
-- among them by the rule below.
--
-- The column is nullable and added with no default and no check, so the ALTER writes only the
-- catalog: it reads no row and rewrites none, and holds artifact_reviews' ACCESS EXCLUSIVE lock
-- for the catalog write alone; the runner's lock_timeout (pgmigrate.LockTimeout, 5 s) bounds the
-- wait for the lock. The default 0 is a second statement: set once the column exists, it changes
-- only what a later insert that leaves the column out writes, so every earlier row still reads
-- null.
--
-- The default is how a row that the release before this one writes is filled: that release
-- serves beside this one while the release rolls, and again for as long as a rollback lasts, and
-- its one insert of a review (docs.queueReview) names no carries_version. This release's insert
-- names the column every time, null where the review is no carry. A trigger keyed on a null, as
-- 0120's is on event_seq, cannot tell the two apart: 0120's works because this release writes
-- event_seq itself and no earlier release ever does, while here the release before's row and this
-- release's deliberate null would both be null, and such a trigger would mark as a carry a
-- person's own approval whose reason is a carry sentence word for word, though no reason's words
-- may set carries_version. 0 is no version, so only an insert that names no carries_version
-- gets it, which is the release before's; the trigger below runs on that value alone and
-- replaces it with the rule's answer, a version or null. The check keeps 0, and every other value
-- below 1, out of every stored row. It is added `not valid`, so it reads no stored row, and it
-- still refuses every row written or updated after it; no release validates it, since every row
-- below it is null.
--
-- The rule, which the trigger and the back-fill read (artifact_review_carried_version): a review
-- is a carry when it is itself an approval, its reason is one of the sentences below, which the
-- releases before this one write when they carry an approval, naming a version N below the
-- review's own version (artifact_review_named_version), and the same document holds an approval
-- at version N whose actor has the same kind and the same id. Every other review carries null.
-- The approval a carry's reason names can itself be a carry: the earlier releases name the version
-- of the review they carried, and a later release's carry of a chain they began can name a
-- version that holds only carries too. So the rule walks the chain of reasons itself, through the
-- same actor's approvals at each version a reason names. Where one of them is no carry by this
-- rule, a person's own approval of that version, or one with no reason, the walk ends there.
-- Where each of them is a carry, the walk goes on from the reason of the newest of them in
-- docs.ReviewOrder, the review a carry of the earlier releases carried. The review carries the
-- version of the approval the walk ends at, the version the person approved. The rule reads the
-- reviews' reasons, versions, states and actors, never a stored carries_version, so its answer
-- does not depend on which rows the back-fill or the trigger have filled: a carry the release
-- before inserts while the back-fill runs gets from the trigger the answer the back-fill gives
-- every row it reads, whatever the back-fill has not yet written or committed. The sentences,
-- each opening "Carried forward from the approval of version N: " and ending with its full stop:
--   - whole, the three the earlier releases write: "the answer to a decision block was the whole
--     change since it", "this version's text is that version's, unchanged" and "this version's
--     text is that version's, with the questions it showed resolved open again";
--   - whole, the restore of a version an approval was carried to: "this version's text is version
--     M's, unchanged, which that approval was carried to", N being the version of the approval,
--     the one the rule matches, and M the version whose text the review's version holds;
--   - by its parts, the carry of the carry cases: the changes of the cases that carried, joined,
--     as any text that is not empty, and then, at the very end, ", were the whole change since
--     it", or, where the approval N names had been carried to the version the changes are
--     compared with, ", were the whole change since version M, which that approval was carried
--     to" (carriedChainReasonEnd), M being that version. Its middle is not spelled out, since a
--     release that adds a case changes it.
-- More about the rule:
--   - An approval alone: a carry writes state 'approved' (docs.writeCarriedReview), so a request
--     for changes whose reason a person wrote as a carry sentence is no carry.
--   - The whole reason: Dispatch writes nothing before or after the sentence, and a reason that
--     only opens with its words is a person's. The sentences are written here as the releases
--     before write them; a release that changes their words names carries_version on its own
--     inserts, which this trigger does not touch.
--   - 1 to 9 digits with no leading zero, for N and for M: every such number is below integer's
--     largest, 2^31 - 1, so its cast never fails the insert or the back-fill, and a reason naming
--     a longer number carries nothing.
--   - The kind and the id, compared exactly, read as every other statement here reads an actor
--     (actor->>'kind', actor->>'id'): a carry copies the carried review's actor whole
--     (writeCarriedReview passes review.Actor), so every real carry matches, and no looser match
--     is needed. Each step of the walk reads the review's own actor, so a chain is one actor's.
--   - A version below the review's own: a carry takes an approval of an earlier version to a
--     later one, and its reason names that approval's version or a version below it
--     (docs.approvalOrigin answers the approval's own version or the version it carries), so a
--     reason that names the review's own version or a later one is no carry. Each step of the walk
--     therefore reaches a lower version, so the walk ends, and no step reaches the review itself:
--     the trigger runs before its row is stored, the back-fill reads the row among the others, and
--     both answer alike for every row.
-- The functions read the reviews of the review's own document alone, by artifact_id, which the
-- indexes of 0014 and 0120 key first.
--
-- Every statement here is one the census admits as catalog-only (cmd/dispatch/README.md,
-- "Pre-deploy census": an alter table of add column with no default, set default and a not valid
-- check; a create function in sql and in plpgsql; a create trigger), so the migration is exempt
-- from the census's table size limit, and it holds the table's lock for catalog writes alone. A
-- trigger runs only on later writes, never on the rows already there. The migration is additive,
-- so rolling Dispatch back past it is an image rollback alone: the release before inserts over
-- this schema unchanged, and the trigger fills every review it writes. The identifier is the UTC
-- moment this was written, as `migrationid` requires of every migration past the numbered series.
alter table artifact_reviews add column carries_version integer;
alter table artifact_reviews alter column carries_version set default 0;
alter table artifact_reviews add constraint artifact_reviews_carries_version_check
  check (carries_version is null or carries_version >= 1) not valid;

-- artifact_review_named_version is the version N a reason names when it is, whole, one of the
-- sentences above and N is below the review's own version, and null for every other reason. The
-- literal dot that ends each sentence is written `[.]`, not with a backslash, so the pattern reads
-- the same whatever standard_conforming_strings a session that calls the function has.
create function artifact_review_named_version(review_version integer, review_reason text)
returns integer language sql immutable as $$
  select named.version
  from (select (regexp_match(review_reason,
    '^Carried forward from the approval of version ([1-9][0-9]{0,8}): (?:the answer to a decision block was the whole change since it|this version''s text is that version''s, unchanged|this version''s text is that version''s, with the questions it showed resolved open again|this version''s text is version [1-9][0-9]{0,8}''s, unchanged, which that approval was carried to|.+, were the whole change since it|.+, were the whole change since version [1-9][0-9]{0,8}, which that approval was carried to)[.]$'))[1]::integer) named (version)
  where named.version < review_version
$$;

-- artifact_review_carried_version is the rule's answer for a review: `walk` is the review, then
-- each approval the walk reaches. From each row it steps to the same actor's approvals at the
-- version that row's reason names, taking first one that is no carry, one whose own reason names
-- no version holding an approval of that actor, and else the newest in docs.ReviewOrder. A row
-- that is no carry has nowhere to step, so the walk ends at it. The answer is the lowest version
-- the walk reached, the last, and null where it reached none below the review's own.
create function artifact_review_carried_version(
  review_artifact_id uuid, review_version integer, review_state text, review_actor jsonb, review_reason text
) returns integer language sql stable as $$
  with recursive walk (version, reason) as (
    select review_version, review_reason
    where review_state = 'approved'
    union all
    select step.version, step.reason
    from walk
    cross join lateral (
      select approval.version, approval.reason
      from artifact_reviews approval
      where approval.artifact_id = review_artifact_id
        and approval.version = artifact_review_named_version(walk.version, walk.reason)
        and approval.state = 'approved'
        and approval.actor->>'kind' = review_actor->>'kind'
        and approval.actor->>'id' = review_actor->>'id'
      order by
        exists (
          select 1
          from artifact_reviews carried
          where carried.artifact_id = review_artifact_id
            and carried.version = artifact_review_named_version(approval.version, approval.reason)
            and carried.state = 'approved'
            and carried.actor->>'kind' = review_actor->>'kind'
            and carried.actor->>'id' = review_actor->>'id'
        ),
        approval.event_seq desc nulls last, approval.created_at desc, approval.id desc
      limit 1
    ) step
  )
  select nullif(min(walk.version), review_version) from walk
$$;

create function artifact_reviews_carries_version() returns trigger language plpgsql as $$
begin
  new.carries_version := artifact_review_carried_version(new.artifact_id, new.version, new.state, new.actor, new.reason);
  return new;
end $$;

create trigger artifact_reviews_carries_version before insert on artifact_reviews
  for each row when (new.carries_version = 0)
  execute function artifact_reviews_carries_version();
