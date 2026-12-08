-- 20261130181734 writes artifact_reviews.carries_version, which 20261130181700 adds in the same
-- release, on each review whose reason is a sentence Dispatch writes when it carries an approval,
-- naming a version below the review's own that holds the same actor's approval: the version the
-- person approved. It refuses no row and changes no value any reader had before it, so there is
-- nothing to inspect before the deploy. It cannot name the column, which does not exist yet when
-- the census is taken.
select 0;
