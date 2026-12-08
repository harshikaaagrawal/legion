package cancel

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// callColumns are the columns scanCall reads, in its order.
const callColumns = `repo, run_id, delivery_guid, state, attempt_owner, attempted_at, http_status, answered_at`

// scanCall reads prefix, then one row of callColumns, each of which may be null: a row a left join
// found none for reads as the zero Call.
func scanCall(row pgx.Row, prefix ...any) (Call, error) {
	var (
		repo, guid, state, owner *string
		run                      *int64
		attemptedAt, answeredAt  *time.Time
		status                   *int
	)
	if err := row.Scan(append(prefix, &repo, &run, &guid, &state, &owner, &attemptedAt, &status, &answeredAt)...); err != nil {
		return Call{}, err
	}
	return Call{
		Repo: deref(repo), RunID: deref(run), GUID: deref(guid), State: CallState(deref(state)),
		Owner: deref(owner), AttemptedAt: deref(attemptedAt), Status: deref(status), AnsweredAt: deref(answeredAt),
	}, nil
}

// recordAttempt writes, at $4, run $3 of event $1's repository as attempting under owner token $2
// and the event's delivery GUID, while $2 holds the event with a claim and a request deadline that
// have not passed at $4, only where the run's row stands as the caller observed it: no row where
// $5 is null, and otherwise a row whose state, delivery GUID, attempt owner, attempt time, status
// and answer time are $5-$10, and which is neither attempting nor a 202 or 409 GitHub answered. It
// answers the event's repository (null where $2 does not hold it), whether it wrote, and the row
// it wrote, or else the run's row as the statement found it (nulls where there was none): every
// CTE but the writes reads the table as it stood before them. held locks the event's row until the
// statement ends (for update), waiting for a write in flight on it and reading it as that write
// left it. Each write joins held, so that lock is taken before a write can wait on the run's row,
// and a claim, which skips a locked row (claimEvent), cannot take the event over while this
// statement may still commit.
const recordAttempt = `
	with held as (
		select repo, source_guid from merge_group_cancel_events
		where id = $1 and owner_token = $2 and claim_expires_at > $4 and request_deadline > $4
		for update
	), found as (
		select c.repo, c.run_id, c.delivery_guid, c.state, c.attempt_owner, c.attempted_at, c.http_status, c.answered_at
		from merge_group_cancel_calls c join held on c.repo = held.repo
		where c.run_id = $3
	), inserted as (
		insert into merge_group_cancel_calls (repo, run_id, delivery_guid, state, attempt_owner, attempted_at)
		select repo, $3, source_guid, 'attempting', $2, $4 from held where $5::text is null
		on conflict (repo, run_id) do nothing
		returning repo, run_id, delivery_guid, state, attempt_owner, attempted_at, http_status, answered_at
	), updated as (
		update merge_group_cancel_calls c
		set delivery_guid = held.source_guid, state = 'attempting', attempt_owner = $2, attempted_at = $4,
			http_status = null, answered_at = null
		from held
		where c.repo = held.repo and c.run_id = $3
			and c.state = $5 and c.delivery_guid = $6 and c.attempt_owner = $7 and c.attempted_at = $8
			and c.http_status is not distinct from $9 and c.answered_at is not distinct from $10
			and c.state <> 'attempting' and not (c.state = 'answered' and c.http_status in (202, 409))
		returning c.repo, c.run_id, c.delivery_guid, c.state, c.attempt_owner, c.attempted_at, c.http_status, c.answered_at
	), written as (
		select * from inserted union all select * from updated
	), stands as (
		select * from written union all select * from found where not exists (select 1 from written)
	)
	select held.repo, exists (select 1 from written),
		stands.repo, stands.run_id, stands.delivery_guid, stands.state, stands.attempt_owner, stands.attempted_at,
		stands.http_status, stands.answered_at
	from (select 1) one left join held on true left join stands on true`

// RecordAttempt records, at now, that token's pass is about to ask GitHub to force-cancel run runID
// of event id's repository: the run's row attempting, under token and the event's delivery GUID,
// in place of observed, the row as the pass last read it (ReadCalls, or an earlier RecordAttempt's
// answer), the zero Call where it read none. Make the request only where it answers recorded.
//
// It is a compare-and-set on observed: it records nothing where the row does not stand as
// observed in every column, its attempt owner and times among them, so a row another pass
// inserted, attempted, answered, marked unknown or deleted since the pass read it is never
// overwritten into a new attempt on that read. It refuses too, whatever was observed, a run GitHub
// accepted the force-cancel of already (Call.Accepted: 202 or 409), whoever asked, and a run whose
// row is attempting, a request not answered yet; a row answered with another status, or unknown,
// is attempted again where it stands as observed. A refusal answers recorded false and the run's
// row as the statement found it (the zero Call for none), which the pass acts on as it stands
// before it records again: a row another pass changed while the statement ran is found as it was
// before, and a record on that is refused in turn. A record answers the row it wrote. It answers
// ErrNotOwner where token no longer holds the event, or where its claim or its request deadline
// has passed by now.
//
// It holds the event's row locked until it ends, so no claim takes the event over while it runs.
// Any attempt it records commits before takeover, so that takeover's MarkUnknown finds it.
// A record using the previous owner's token after takeover answers ErrNotOwner.
func RecordAttempt(ctx context.Context, db DB, id int64, token string, runID int64, observed Call, now time.Time) (call Call, recorded bool, err error) {
	args := []any{id, token, runID, now, nil, nil, nil, nil, nil, nil}
	if observed.State != "" {
		args[4], args[5], args[6], args[7] = string(observed.State), observed.GUID, observed.Owner, observed.AttemptedAt
		if observed.Status != 0 {
			args[8] = observed.Status
		}
		if !observed.AnsweredAt.IsZero() {
			args[9] = observed.AnsweredAt
		}
	}
	var repo *string
	call, err = scanCall(db.QueryRow(ctx, recordAttempt, args...), &repo, &recorded)
	switch {
	case err != nil:
		return Call{}, false, fmt.Errorf("record the force-cancel of run %d for merge group event %d: %w", runID, id, err)
	case repo == nil:
		return Call{}, false, fmt.Errorf("record the force-cancel of run %d for merge group event %d: %w", runID, id, ErrNotOwner)
	}
	return call, recorded, nil
}

// RecordAnswer records, at now, the answer GitHub gave token's request to force-cancel run runID of
// repo: answered with status, or, for a status of 0, no answer read (a request that failed before
// GitHub answered, or that its deadline ended), unknown. It records over the row token attempted,
// or that a pass taking the event over has marked unknown since, and answers whether it did: false
// where another pass has attempted the run since, whose row it leaves as it stands.
func RecordAnswer(ctx context.Context, db DB, repo string, runID int64, token string, status int, now time.Time) (bool, error) {
	if status < 0 {
		return false, fmt.Errorf("record the answer to the force-cancel of %s run %d: %d is no status", repo, runID, status)
	}
	tag, err := db.Exec(ctx, `update merge_group_cancel_calls
		set state = case when $4 > 0 then 'answered' else 'unknown' end, http_status = nullif($4, 0), answered_at = $5
		where repo = $1 and run_id = $2 and attempt_owner = $3 and state in ('attempting', 'unknown')`,
		repo, runID, token, status, now)
	if err != nil {
		return false, fmt.Errorf("record the answer to the force-cancel of %s run %d: %w", repo, runID, err)
	}
	return tag.RowsAffected() > 0, nil
}

// markUnknown marks unknown each row of event $1's delivery GUID that is attempting under an owner
// token no event holds any longer, while $2 holds event $1, and answers the rows it marked by run;
// where $2 does not hold the event it answers one row whose first column is false. A takeover
// replaced the token of the pass that was attempting, so its rows are those; a pass that still
// holds an event, $2 among them, keeps its own.
const markUnknown = `
	with held as (
		select source_guid from merge_group_cancel_events where id = $1 and owner_token = $2
	), marked as (
		update merge_group_cancel_calls c set state = 'unknown'
		from held
		where c.delivery_guid = held.source_guid and c.state = 'attempting'
			and not exists (select 1 from merge_group_cancel_events e where e.owner_token = c.attempt_owner)
		returning c.repo, c.run_id, c.delivery_guid, c.state, c.attempt_owner, c.attempted_at, c.http_status, c.answered_at
	)
	select true, marked.* from marked
	union all
	select false, null, null, null, null, null, null, null, null where not exists (select 1 from held)
	order by run_id`

// MarkUnknown marks unknown, for the pass token that has just taken event id over, each call row of
// the event's delivery that an earlier pass left attempting: whether GitHub took that request is
// not known, so the pass reads the run before it asks again. It answers the rows it marked, by
// run, and ErrNotOwner where token does not hold the event.
func MarkUnknown(ctx context.Context, db DB, id int64, token string) ([]Call, error) {
	rows, err := db.Query(ctx, markUnknown, id, token)
	if err != nil {
		return nil, fmt.Errorf("mark the unanswered force-cancels of merge group event %d unknown: %w", id, err)
	}
	held := true
	calls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Call, error) {
		var marked bool
		call, err := scanCall(row, &marked)
		held = held && marked
		return call, err
	})
	switch {
	case err != nil:
		return nil, fmt.Errorf("mark the unanswered force-cancels of merge group event %d unknown: %w", id, err)
	case !held:
		return nil, fmt.Errorf("mark the unanswered force-cancels of merge group event %d unknown: %w", id, ErrNotOwner)
	}
	return calls, nil
}

// ReadCalls answers the call rows of repo's runs among runIDs, by run.
func ReadCalls(ctx context.Context, db DB, repo string, runIDs []int64) ([]Call, error) {
	rows, err := db.Query(ctx, `select `+callColumns+` from merge_group_cancel_calls
		where repo = $1 and run_id = any($2) order by run_id`, repo, runIDs)
	if err != nil {
		return nil, fmt.Errorf("read the force-cancels of %s: %w", repo, err)
	}
	calls, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Call, error) { return scanCall(row) })
	if err != nil {
		return nil, fmt.Errorf("read the force-cancels of %s: %w", repo, err)
	}
	return calls, nil
}
