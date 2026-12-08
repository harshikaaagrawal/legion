package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

var _ supervise.Store = (*Store)(nil)

// claimSelect reads a claim with the delivery pending on it, if any: the two tables are written
// separately (a delivery changes far more often than the claim it rides on) and read together.
// It does not read workspace_lost: nothing carries a disk forward for a launch to find lost
// (INFRA-80). The column stays unread rather than dropped — migrations here are forward-only, and
// the previous release's daemon still reads its own claims table, so dropping it would make
// rolling the image back need a database restore.
// The two marks of how a claim answered its update round are an exception, dropped by
// migration 20261113110610 once no rule read them: an operator who rolls the image back runs the
// statements in docs/kubernetes.md under "Rolling back the release whose update round ends at its
// bound" first, which add them again and let a roll forward run the migration again, and needs no
// restore.
//
// The four activity columns are read here beside the eight step columns and under the same rule
// (putClaim's own comment): PutClaimActivity and PutClaimStep own them, and a machine's write
// leaves them alone, but for a launch's, which clears the four activity columns. Reading them is
// what lets the daemon's minute sweep see what a quiet worker's own session says it is waiting
// on (supervise.Claim's ActivityAt and the three beside it, internal/daemon's
// tellSilentPhaseWorkers).
//
// Whether the delivery is a task of news alone (supervise.Delivery.NewsOnly) is the delivery's own
// column (news_only), written and read beside the news it carries, so no writer of that news can
// drop the mark. What the prompt a confirmation answers carried of that news
// (supervise.Delivery.Carried) is read beside both (carried_news, design_news_told.go), and so is
// whether that turn's result said it ran (supervise.Delivery.Ran, carried_ran). The machine writes
// that mark at every clean result of a task, news or none, by the mark's own fenced write
// (MarkDeliveryRan), so a machine built from this read (a daemon start, the read after a refused
// claim write) tells a confirmation its prompt's result backs from one that rests on its turn
// alone. The column keeps the name of the news it was first written for, and only a delivery with
// a copy holds a credit for the mark to make final (settleDesignNews).
//
// Where a task of a next change written before the generation's start at the branch ran starts
// the working copy, and what that start answered (supervise.Delivery.StartAt), is the delivery's
// start_at, null for every other task: a restart between the queue and the send still starts the
// working copy first, and one after the start neither moves it again nor loses what moved.
const claimSelect = `select c.token, c.project, c.tree, c.issue, c.role, c.generation, c.tree_epoch, c.session,
	c.session_file, c.locator, c.working_repository, c.working_repository_incarnation,
	c.state, c.failure, c.pod_end, c.failure_cause, c.failed_at, c.pending_cause, c.leak_check_cause,
	c.launch_failures, c.deaths, c.prompt_failures, c.prompt_retires,
	c.boot_token_hash, c.capability_hash, c.uncertain_streak, c.last_start_row, c.serving_generation,
	c.given_entry, c.served_entry, c.handshake_entry, c.handshake_generation, c.handshake_queued_at,
	c.handshake_confirmed_at, c.serving_check_look, c.serving_check_opened_at, c.serving_retro_run,
	c.agent_secrets_enrollment, c.agent_secrets_enrollment_incarnation, c.suspended_by,
	c.plugin_contract, c.plugin_relaunch_for, c.agent_resume_generation,
	coalesce(c.review_launch_head, ''), coalesce(c.review_launch_generation, 0), c.delivered_rows,
	c.last_turn_start, c.last_turn_end, c.message_mark_at, coalesce(c.sign_off_mark_row, 0), c.sign_off_mark_at,
	coalesce(c.sign_off_mark_entry, 0),
	c.last_death_cause, c.last_death_at, c.last_death_digest,
	c.last_start_failure, c.last_start_failure_at, c.last_start_failure_digest, c.last_ready,
	c.turn_outcomes, c.abandoned_session, c.ended_work, c.session_run,
	c.update_round, c.update_reasons, c.update_repository, c.update_repository_round,
	c.update_opened_at, c.update_tasked_at, c.update_signalled_at, c.update_head, c.update_told_at,
	c.update_left_round, c.provider_error_run, c.death_charged,
	c.step_at, c.turn_started_at, c.step_tool, c.step_call_id, c.step_args_bytes,
	c.step_args_hash, c.step_started_at, c.step_ended_at,
	c.activity_at, c.activity_background, c.activity_kinds, c.activity_next_reminder_at,
	c.start_phase, c.start_generation, c.session_agent, c.step_suspended, c.launch_failure_times, c.readmissions,
	d.delivery_id, d.task, d.phase, d.generation, d.entry, d.check_look, d.check_opened_at, d.retro_run,
	d.queued_at, d.delivered_at, d.marked_by, d.confirmed_at, d.interrupted, d.prompted, d.out_of_memory,
	d.send_failures, d.last_send_failure_at, d.last_send_error,
	d.kept_decisions, d.provider_error_retries, d.provider_error_note, d.resume, d.design_news,
	d.carried_news, coalesce(d.carried_ran, false), coalesce(d.news_only, false), d.round_named, d.start_at, coalesce(d.look_id, ''), coalesce(d.agent, ''),
	coalesce(d.plan_task, ''), coalesce(d.branch, '')
	from claims c left join pending_task_deliveries d on d.claim_token = c.token`

// PutClaim persists an admitted claim's state: every write a claim's machine makes. A claim enters
// the store through AdmitClaim, which binds it to its tree's open lifecycle first; PutClaim alone
// writes historical state in migrations and test fixtures. The write and any role-holder
// publication or state event it queues share one transaction (putClaim).
//
// It never writes the claim's message mark (claims.message_mark_at) or its sign-off mark
// (claims.sign_off_mark_row, sign_off_mark_at, sign_off_mark_entry): a machine writes the whole
// claim it holds in memory, so a mark written here would undo one made since that machine read the
// claim, and MarkClaimMessageTx and MarkClaimSignOff alone write them. It clears the message mark
// as the claim retires. It ends the sign-off mark, nulling its time and keeping its row, as the
// claim moves into retired and where the claim ended the mark of the row the store holds
// (supervise's endSignOffMark), never a newer one. A retired claim takes no message mark
// (MarkClaimMessageTx), but it takes the sign-off mark of the newer start row that brings it back
// (MarkClaimSignOff), and that start's admission writes the claim still retired (AdmitClaim), so
// only the move into retired ends it there.
func (s *Store) PutClaim(ctx context.Context, c supervise.Claim) error {
	var wrote error
	if err := Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		wrote = s.putClaim(ctx, tx, c)
		return wrote
	}); err != nil {
		if wrote == nil {
			return fmt.Errorf("put claim %s: %w", c.Token, err)
		}
		return err
	}
	return nil
}

// PutClaimTx is PutClaim inside a caller's transaction: the stop a project's pause makes writes
// the claim with the pause's records in one transaction (decision 6 of dispatch://INFRA-3759,
// supervise.Deps.PauseStopped), so a stopped claim never stands without them. Like every claim
// write it goes through putClaim, so the publication of the issue's role sessions and the state
// event it queues are in the same transaction, and so are the wakes of what it queued, which run
// once the caller's transaction commits.
func (s *Store) PutClaimTx(ctx context.Context, tx pgx.Tx, c supervise.Claim) error {
	return s.putClaim(ctx, tx, c)
}

// PutClaimActivity writes the four activity columns of token's claim row and nothing else: what
// that claim's session last reported of what it is doing (INFRA-945). The report is no part of
// the claim's machine state — it arrives between a machine's writes, and the machine's in-memory
// claim does not carry it — so one write of the whole row would erase every report sent since
// that machine read its claim; the claim's own writes carry no report and leave these columns
// alone but for a launch's, which clears them (putClaim), and the idle rule reads them through
// its own view (IdleClaim).
//
// It writes only onto the launch the report belongs to, generation: a report of the claim's
// earlier launch — a dead process's, authenticated just before the relaunch — is never written
// over the launch's clear and the new process's empty report, since the update's own condition
// names the generation.
//
// A report older than the one recorded is dropped rather than written: a session fires its
// reports without an in-flight guard, so an earlier reading can land after a later one, and the
// pod would then be released on a reading the session has already replaced.
//
// It answers whether the store held the claim at generation when the statement began, which is
// not always whether it wrote. The answer is the outer select's, read from the snapshot the
// statement took as it began, while an update that waits on a row lock checks its condition
// again against the row the lock's holder committed (Postgres's READ COMMITTED). So a report of
// the earlier launch whose statement began after the launch's write committed finds no row at
// generation and is answered unknown, as the route answers a secret of a launch that is gone;
// and one whose update waited behind that write's row lock writes nothing, since the row it
// reads again is at the next generation, and is answered known all the same, so the route
// answers it 204. A report dropped as older than the one recorded is answered known too.
//
// The report's own clock is bounded to the daemon's, as the listener's is (decodeListenerWake):
// the session chooses every field of what it sends, and one reading dated ahead of the daemon's
// clock — a session whose host stepped its clock forward, corrected back afterwards — would
// drop every honest report after it under that same ordering guard, while the stale reading it
// left behind went on counting as current, background work and all.
func (s *Store) PutClaimActivity(ctx context.Context, token claim.Token, generation uint64, a claim.SessionActivity) (bool, error) {
	if generation > math.MaxInt64 {
		// No row holds it (putClaim refuses one), so no launch of the claim is this.
		return false, nil
	}
	var reminder *time.Time
	if a.Phase.NextReminderAt != nil && !a.Phase.NextReminderAt.IsZero() {
		at := a.Phase.NextReminderAt.UTC()
		reminder = &at
	}
	at := a.At.UTC()
	if received := time.Now().UTC(); at.After(received) {
		at = received
	}
	var known bool
	err := Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `with reported as (
			update claims set activity_at = $2, activity_background = $3, activity_kinds = $4,
				activity_next_reminder_at = $5, updated_at = now()
			where token = $1 and generation = $6 and (activity_at is null or activity_at <= $2) returning token)
			select exists (select 1 from claims where token = $1 and generation = $6)`,
			// Only the three known kinds are kept (claim.BackgroundWork.KnownKinds): they reach the
			// architect's worker-background-stalled notice and the daemon's log.
			string(token), at, a.BackgroundWork.Running,
			strings.Join(a.BackgroundWork.KnownKinds(), ","), reminder, int64(generation),
		).Scan(&known)
	})
	if err != nil {
		return false, fmt.Errorf("put the activity of claim %s: %w", token, err)
	}
	return known, nil
}

// PutClaimStep writes the eight step columns of token's claim row and nothing else: what the
// daemon last saw that claim's agent do (INFRA-1274). The record is no part of the claim's
// machine state — it is built from the tool frames that arrive between a machine's writes, and
// the machine's in-memory claim does not carry it — so one write of the whole row would erase
// every step seen since that machine read its claim; the claim's own writes leave these columns
// alone, and the backstop reads them back with the claim (supervise.Claim.Step).
//
// A step older than the one recorded is dropped rather than written, as a session's activity
// report is: a connection hands its unflushed frames to the next one, so an earlier step can
// land after a later one, and a worker that has since gone quiet would read as stepping. It
// answers whether the store holds the claim at all, which a step of a claim the daemon has
// forgotten does not. Nothing bounds the step's clock the way PutClaimActivity bounds a
// session's: no frame carries a time of its own, and the daemon stamps every one of them on
// receipt from its own clock.
//
// Three fields of the record say what the write is for, each by its own zero value, which is how
// this package spells "not yet" to SQL (instant):
//
//   - A zero At records the call and leaves the claim's last-step time where it is. That is the
//     fence on a frame of a connection that is no longer the claim's — it has none now, or the
//     one it has was registered after that frame's (supervise's staleStep) — which is a frame of
//     a process the daemon has already replaced: it says what that agent was doing, and nothing
//     at all about what the claim is doing now. The shim's own backlog is not this case: it is
//     held while no daemon is attached and replayed on the next, live connection (internal/shim's
//     outbox), so those frames are stamped at receipt like any other.
//   - A zero TurnStartedAt leaves the stored turn start alone, so an ordinary step does not
//     erase the turn it belongs to. A turn's start writes it.
//   - An empty CallID carries no call, and the six call columns are left exactly as they stand.
//     The record is overwritten by the next call and never cleared, least of all at a turn's
//     end: the recovery this record exists for ends the hung process and starts a turn on the
//     replacement, and a turn's start that cleared the call would erase the one fact anybody
//     wanted — which call was open when the agent stopped. A write that does carry a call
//     writes all six, so no field of one call is ever read beside a field of another.
func (s *Store) PutClaimStep(ctx context.Context, token claim.Token, step supervise.StepRecord) (bool, error) {
	var known bool
	err := Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `with stepped as (
			update claims set step_at = coalesce($2, step_at),
				turn_started_at = coalesce($3, turn_started_at),
				step_tool = case when $5 = '' then step_tool else $4 end,
				step_call_id = case when $5 = '' then step_call_id else $5 end,
				step_args_bytes = case when $5 = '' then step_args_bytes else $6 end,
				step_args_hash = case when $5 = '' then step_args_hash else $7 end,
				step_started_at = case when $5 = '' then step_started_at else $8 end,
				step_ended_at = case when $5 = '' then step_ended_at else $9 end,
				updated_at = now()
			where token = $1 and ($2::timestamptz is null or step_at is null or step_at <= $2)
			returning token)
			select exists (select 1 from claims where token = $1)`,
			string(token), instant(step.At.UTC()), instant(step.TurnStartedAt.UTC()),
			step.Tool, step.CallID, step.ArgsBytes, step.ArgsHash,
			instant(step.StartedAt.UTC()), instant(step.EndedAt.UTC()),
		).Scan(&known)
	})
	if err != nil {
		return false, fmt.Errorf("put the step of claim %s: %w", token, err)
	}
	return known, nil
}

// ClaimStep is the step record of one claim: what the daemon last saw that claim's agent do, as
// the store holds it (PutClaimStep). It is the read behind every operator answer about one claim
// (internal/api's operatorAnswer), where reading every claim to serve one would be the whole
// table; the listing of them all reads them with their claims (Claims).
//
// A token no claim holds answers the zero record, which says the daemon has seen nothing of that
// agent — the same answer a claim that has neither begun a turn nor made a call gives, and the
// truthful one for a row that is gone.
func (s *Store) ClaimStep(ctx context.Context, token claim.Token) (supervise.StepRecord, error) {
	var (
		step                   supervise.StepRecord
		stepAt, turnStarted    *time.Time
		stepStarted, stepEnded *time.Time
	)
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select step_at, turn_started_at, step_tool, step_call_id,
			step_args_bytes, step_args_hash, step_started_at, step_ended_at from claims where token = $1`,
			string(token)).Scan(&stepAt, &turnStarted, &step.Tool, &step.CallID,
			&step.ArgsBytes, &step.ArgsHash, &stepStarted, &stepEnded)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.StepRecord{}, nil
	}
	if err != nil {
		return supervise.StepRecord{}, fmt.Errorf("read the step of claim %s: %w", token, err)
	}
	step.At, step.TurnStartedAt = orZero(stepAt), orZero(turnStarted)
	step.StartedAt, step.EndedAt = orZero(stepStarted), orZero(stepEnded)
	return step, nil
}

// ClaimActivity is the activity report the store holds for launch generation of token's claim
// (PutClaimActivity's columns, the phase reminder aside), and whether it holds one: what a
// machine reads of the process it is letting go, which its own claim carries only as the machine
// read it at boot (supervise.Deps.ClaimActivity, the machine's recordEnd). It is read before the
// launch's own write, which clears the four columns as it moves the generation (putClaim).
//
// Only a report of that launch is answered. The columns hold the report of the launch the row
// records and of no other — a report is written onto the launch it was authenticated for alone
// (PutClaimActivity), and the write that moves the generation clears them — so a row at another
// generation, a row whose launch has reported nothing (activity_at null) and a token no claim
// holds all answer no report.
func (s *Store) ClaimActivity(ctx context.Context, token claim.Token, generation uint64) (supervise.ActivityReport, bool, error) {
	if generation > math.MaxInt64 {
		// No row holds it (putClaim refuses one), so no launch of the claim is this.
		return supervise.ActivityReport{}, false, nil
	}
	var (
		reportedAt *time.Time
		report     supervise.ActivityReport
		kinds      string
	)
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select activity_at, activity_background, activity_kinds from claims
			where token = $1 and generation = $2`, string(token), int64(generation)).Scan(&reportedAt, &report.Background, &kinds)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.ActivityReport{}, false, nil
	}
	if err != nil {
		return supervise.ActivityReport{}, false, fmt.Errorf("read the activity of claim %s at generation %d: %w", token, generation, err)
	}
	if reportedAt == nil {
		return supervise.ActivityReport{}, false, nil
	}
	report.At = *reportedAt
	// Kept comma-joined in the session's order, as scanClaim reads them: no kind is no slice.
	if kinds != "" {
		report.Kinds = strings.Split(kinds, ",")
	}
	return report, true, nil
}

// putClaim writes claim c inside tx, the transaction of a claim write and whatever goes with it,
// and queues in the same transaction what the write owes Dispatch. The publication of c's issue's
// role sessions is queued when the write changes the session the row names as the holder of c's
// role (roleHolder, EnqueueRoleHolders): the agent registers, a new session takes the role, or the
// claim leaves the states that hold it (supervise.HoldsRole) — it retires, fails, or is suspended
// by any source but the idle release's — or comes back to them. The idle release's suspension and
// a pause's stop, which both suspend as released, keep the session and its role, and so does the
// launch that resumes that session, so none of them queues a publication. The state event is
// queued when the write moves the state the state route serves at c's issue's role, or lists c's
// issue first (storedClaim.unlisted, queueClaimState). The release of a left session's Dispatch
// claim is queued when the write moves the claim off a session the stored row names — a fresh
// session that clears it, or a new session written over it — as one claim_release row of c's
// issue that names that session (enqueueLeftSessionRelease): while c's issue runs, no move's row
// and no boot row releases the Dispatch claim that session holds (left_sessions.go says why). All
// three are read against the row the write replaces, read under its lock (lockedClaim). The three
// switches (queuesRoleHolders, queuesState, queuesLeftSessionRelease) depend on no stored row, so
// putClaim reads them inside tx before it takes that lock: a write for which all three are off
// writes the row without reading it first (upsertClaim) and queues nothing. A write that changes
// none queues nothing either. A write of a claim of another project's issue queues no publication
// and no release, since only that project's daemon runs a row keyed by its issue
// (queuesRoleHolders, queuesLeftSessionRelease).
// A write that queued a row wakes that row's lane once tx commits, as the hook of tx's commit
// (wakeRoleHolders, wakeLeftSessionRelease, and the state events' wake, PublishState): no caller
// wakes it. Every claim write goes through here — PutClaim, PutClaimAndDelivery, RetireDelivery,
// ReleaseHolds, AdmitClaim, and the pause's stop through PutClaimTx and PutClaimAndDeliveryTx — so
// whichever decision makes a write, the store holds the change and what it queued together, or
// neither, and each row it queued is woken once for the commit that queued it.
func (s *Store) putClaim(ctx context.Context, tx pgx.Tx, c supervise.Claim) error {
	holders, state, left := s.queuesRoleHolders(c), s.queuesState(c), s.queuesLeftSessionRelease(c)
	if !holders && state == nil && !left {
		return upsertClaim(ctx, tx, c)
	}
	stored, err := lockedClaim(ctx, tx, c, state)
	if err != nil {
		return fmt.Errorf("put claim %s: %w", c.Token, err)
	}
	if err := upsertClaim(ctx, tx, c); err != nil {
		return err
	}
	if holders && roleHolder(c.State, c.SuspendedBy, c.Session) != roleHolder(stored.state, stored.suspendedBy, stored.session) {
		queued, err := EnqueueRoleHolders(ctx, tx, c.Project, c.Issue, time.Now().UTC())
		if err != nil {
			return fmt.Errorf("put claim %s: %w", c.Token, err)
		}
		if queued {
			OnCommit(ctx, func() { s.wakeRoleHolders(c.Issue) })
		}
	}
	if state != nil {
		queued, err := queueClaimState(ctx, tx, state, c, stored)
		if err != nil {
			return fmt.Errorf("put claim %s: %w", c.Token, err)
		}
		if queued {
			OnCommit(ctx, state.woken)
		}
	}
	if left && stored.session != "" && c.Session != stored.session {
		if err := enqueueLeftSessionRelease(ctx, tx, c.Issue, stored.session, time.Now().UTC()); err != nil {
			return fmt.Errorf("put claim %s: %w", c.Token, err)
		}
		OnCommit(ctx, func() { s.wakeLeftSessionRelease(c.Issue) })
	}
	return nil
}

// storedClaim is what the row of a claim holds before a write replaces it (lockedClaim): its state,
// the source of its suspension and its session, all empty for a claim the store does not hold yet.
// unlisted is whether the write is the first to list the claim's issue in the state route at all:
// the issue has no issues row of the daemon's Dispatch project, so the route serves it for its
// claims alone, at phase unrecorded (internal/projection's Project, over the issues
// internal/daemon's projectRecords keeps), and no claim of the claim's project names it yet. It is
// false for a claim the store holds a row of, since that row names the issue already, and it is
// read only with the state events on (PublishState).
type storedClaim struct {
	state       supervise.ClaimState
	suspendedBy supervise.SuspendSource
	session     string
	unlisted    bool
}

// lockedClaim reads the row of c before c is written, under the row's lock, so that no other write
// of the claim lands between this read and the write that replaces it. A claim's first row is its
// admission (AdmitClaim), which is globally serialized, so two first writes of one claim never race
// past this read. With the state events on (state), a claim the store holds no row of is read for
// whether the write lists c's issue first (storedClaim.unlisted): whether the issue has a record of
// state's project, and, only for an issue that has none, whether any claim of c's project names it.
// That second read is rare, since almost every claim write is of a claim the store already holds,
// and the claims table has no index on the issue.
func lockedClaim(ctx context.Context, tx pgx.Tx, c supervise.Claim, state *statePublication) (storedClaim, error) {
	var stored storedClaim
	var storedState, by, session *string
	err := tx.QueryRow(ctx, `select state, suspended_by, session from claims where token = $1 for update`,
		string(c.Token)).Scan(&storedState, &by, &session)
	if errors.Is(err, pgx.ErrNoRows) {
		if state == nil {
			return stored, nil
		}
		if err := tx.QueryRow(ctx, `select case when exists (select 1 from issues where key = $1 and project = $2) then false
			else not exists (select 1 from claims where issue = $1 and project = $3) end`,
			c.Issue, state.project, c.Project).Scan(&stored.unlisted); err != nil {
			return storedClaim{}, fmt.Errorf("read whether %s lists %s first: %w", c.Token, c.Issue, err)
		}
		return stored, nil
	}
	if err != nil {
		return storedClaim{}, fmt.Errorf("read the row of %s: %w", c.Token, err)
	}
	if storedState != nil {
		stored.state = supervise.ClaimState(*storedState)
	}
	if by != nil {
		stored.suspendedBy = supervise.SuspendSource(*by)
	}
	if session != nil {
		stored.session = *session
	}
	return stored, nil
}

// upsertClaim writes the row of claim c inside tx, putClaim's transaction.
//
// The write that records a retirement stamps the claim with retired_at_write_mark, a number
// from outbox_write_mark_seq, and every other write leaves the column where it stands: the mark
// and the state are one write, so no claim is ever read as retired at a moment the store does
// not hold. It is taken from SQL rather than from the claim in memory, on the transition into
// retired alone — the inserted state on the insert, `excluded.state = 'retired' and claims.state
// <> 'retired'` on the update — so a second write of a claim that is already retired leaves the
// stop's own moment untouched. What reads it is admit's stopOutlivedStart, against the write
// mark of a start row the issue owes: outbox rows take their numbers from that same sequence,
// through the column's own default on every insert — the start written in place of one an
// issue already owed among them (record.Store.EnqueueStart) — so one sequence numbers both
// sides.
//
// An upsert of a claim already in the table evaluates its insert's case too, since the row to
// insert is built before the conflict is found, so a write of a retired claim takes a number
// the update then discards. Only the branch that writes the column decides the mark, and a
// number nobody reads costs nothing: the sequence orders writes and counts nothing.
//
// What the mark guarantees is an order over writes, not over what a reader can see. A sequence
// hands its numbers out in the order the statements ask for them and never hands one out twice,
// whatever order the transactions that asked then commit in or whether they commit at all. So a
// write made after this retirement committed took its number after this one and is above the
// mark; a write already committed when this retirement ran took its number before it and is
// below; and a write still in flight when it ran took its number just before or just after,
// with nothing ordering the two, so its row is read on whichever side it landed. A claim an
// earlier release retired carries the column's default, 0, which is below every number the
// sequence hands out, so no owed row of it is ever ended and it behaves as it did before the
// column existed (20261109191929_outbox_write_mark).
//
// The write that moves a claim into suspended or retired from a state that is neither stamps
// stopped_at with this write's own time, Postgres's now(), a move between the
// two keeps the moment the claim first stopped, and every write of a claim in any other state
// clears it. It is taken from SQL on the transition, as the write mark is, so a machine's write
// carries no time of its own for it, and supervise.Claim holds none: its one reader is the slots
// reading, which dates a stranded claim's `stopped` by it (record.Store.HolderClaims). A claim an
// earlier release stopped holds none, which reads as a stop the record holds no time for.
//
// The write that moves a claim into a state of a start under way that has not reached its agent's
// ready — supervise's unready set (supervise.UnreadyStates: queued, launch_uncertain, launching,
// shim_connected, registered), the states the slots reading dates a claim's start in — from a
// state that is none of them, or that inserts the claim in one of them, stamps starting_since with
// this write's own time, Postgres's now(); a move between two of them keeps the moment the claim's
// start first began, so a launch tried again after a refusal or a death before ready reads as the
// one start it is; and every write of a claim in any other state clears it. It is taken from SQL
// on the transition, as stopped_at is, and supervise.Claim holds none: its one reader is the slots
// reading, which dates a starting claim by it where nothing else of its start holds a time
// (record.Store.HolderClaims, record.HolderClaimFacts). A claim the upgrade found starting holds
// none until its next move into a start.
//
// It refuses in Go, before its statement, a row no column of the table can hold, each refusal of
// the type supervise's rule reads as refused (supervise.RowRefusedError): a uint64 past the bigint
// column that holds it (supervise.RuleBigintFit), an int past its integer column (claimInt4Columns,
// supervise.RuleInt4Fit), which pgx would refuse too but with an error the rule could not tell from
// an outage, and a value of a json column that does not encode (supervise.RuleJSONEncode). Each is
// a refusal of the row memory holds, which the same write meets again for as long as memory holds
// it, so the machine must not owe it.
//
// The write that records a claim's process records its launch too, in the same statement: the
// leading insert adds the row of claim_launches at the claim's generation where the write carries
// a locator. A launch is the generation a locator is first written under (supervise's launchNow),
// so a later write of the same launch finds the row and adds none. A write with no locator adds
// none either, and nor does one at generation 0, which no launch has: launchNow raises the
// generation before it starts a process. The rows are what a step's counts read of its agent's
// launches (record.Store.AgentLaunches).
func upsertClaim(ctx context.Context, tx pgx.Tx, c supervise.Claim) error {
	for _, fit := range []struct {
		what  string
		value uint64
	}{
		{"generation", c.Generation},
		{"tree epoch", c.TreeEpoch},
		{"serving generation", c.ServingGeneration},
		{"handshake's generation", c.Handshake.Generation},
		{"generation of its resume by Oh My Pi's own lookup", c.AgentResumeGeneration},
		{"generation of its reviewer's launch head", c.ReviewLaunchGeneration},
		{"serving retro run", uint64(c.ServingRetroRun)},
		{"start's run", c.Start.Generation},
	} {
		if fit.value > math.MaxInt64 {
			return refusedRow(supervise.RuleBigintFit, "put claim %s: its %s %d does not fit a bigint", c.Token, fit.what, fit.value)
		}
	}
	if column, unfit := unfitInt4(claimInt4Columns(c)); unfit {
		return refusedRow(supervise.RuleInt4Fit, "put claim %s: %s %d does not fit an integer column", c.Token, column.name, column.value)
	}
	var locator []byte
	if c.Locator != nil {
		encoded, err := json.Marshal(c.Locator)
		if err != nil {
			return refusedRow(supervise.RuleJSONEncode, "put claim %s: encode its locator: %w", c.Token, err)
		}
		locator = encoded
	}
	// The window is written as the array it is, never jsonb null: a claim with no report yet reads
	// back as the empty array the column defaults to.
	outcomes := []byte("[]")
	if len(c.TurnOutcomes) > 0 {
		encoded, err := json.Marshal(c.TurnOutcomes)
		if err != nil {
			return refusedRow(supervise.RuleJSONEncode, "put claim %s: encode its turn outcomes: %w", c.Token, err)
		}
		outcomes = encoded
	}
	// Null is a claim that has abandoned no session; one that has records the session, why and
	// when, for the fresh agent's first task to name (supervise's abandonedTask).
	var abandoned []byte
	if c.Abandoned.Session != "" {
		encoded, err := json.Marshal(c.Abandoned)
		if err != nil {
			return refusedRow(supervise.RuleJSONEncode, "put claim %s: encode its abandoned session: %w", c.Token, err)
		}
		abandoned = encoded
	}
	// Null is a claim no let-go of whose process ended anything worth telling, but in the cases
	// supervise's EndedWork lists; one that did records what it ended, for the next process to be
	// told (supervise's EndedWork, recordEnd).
	var endedWork []byte
	if c.EndedWork.Cause != "" {
		encoded, err := json.Marshal(c.EndedWork)
		if err != nil {
			return refusedRow(supervise.RuleJSONEncode, "put claim %s: encode what its last let-go ended: %w", c.Token, err)
		}
		endedWork = encoded
	}
	// The run of the claim's session since it last finished a turn, as JSON: never null, the
	// empty run `{}` for a session that has ended no launch and finished no turn (supervise's
	// SessionRun, dispatch://INFRA-2045 R1).
	sessionRun, err := json.Marshal(c.SessionRun)
	if err != nil {
		return refusedRow(supervise.RuleJSONEncode, "put claim %s: encode its session's run: %w", c.Token, err)
	}
	var enrollmentID, enrollmentIncarnation *string
	if c.Enrollment != nil {
		enrollmentID = &c.Enrollment.ID
		if c.Enrollment.Incarnation != "" {
			enrollmentIncarnation = &c.Enrollment.Incarnation
		}
	}
	// The column holds an array, never NULL, and a claim no row has given a task holds no slice at
	// all, which encodes as NULL: it is written as the empty array those two mean.
	delivered := c.DeliveredRows
	if delivered == nil {
		delivered = []int64{}
	}
	// The moments of the claim's failed launches within the hour (Claim.LaunchFailureTimes): the
	// column holds an array, never NULL, and a claim with none holds no slice, which encodes as NULL,
	// so it is written as the empty array, which scanClaim reads back as no slice.
	launchFailureTimes := c.LaunchFailureTimes
	if launchFailureTimes == nil {
		launchFailureTimes = []time.Time{}
	}
	// The newest re-admission of each issue the claim took (Claim.Readmissions): the column holds
	// an object, never NULL, and a claim that took none holds no map, which encodes as null, so it
	// is written as the empty object, which scanClaim reads back as no map.
	readmissions := []byte("{}")
	if len(c.Readmissions) > 0 {
		if readmissions, err = json.Marshal(c.Readmissions); err != nil {
			return fmt.Errorf("put claim %s: encode its re-admissions: %w", c.Token, err)
		}
	}
	repository, repositoryRound := roundRepositoryColumns(c)
	working, workingIncarnation := workingRepositoryColumns(c)
	// The row whose sign-off mark the machine ended, 0 where it ended none.
	var endedSignOff int64
	if c.SignOffMarkAt.IsZero() {
		endedSignOff = c.SignOffMarkRow
	}
	_, err = tx.Exec(ctx, `with launched as (insert into claim_launches (claim, generation)
		select $1::text, $6::bigint where $10::jsonb is not null and $6::bigint > 0 on conflict do nothing)
		insert into claims (token, project, tree, issue, role, generation, tree_epoch,
		session, session_file, locator, state, failure, launch_failures, deaths, prompt_failures, prompt_retires,
		boot_token_hash, capability_hash, uncertain_streak, last_start_row,
		serving_generation, given_entry, served_entry, agent_secrets_enrollment, agent_secrets_enrollment_incarnation, suspended_by,
		plugin_contract, plugin_relaunch_for, agent_resume_generation, delivered_rows,
		last_turn_start, last_turn_end,
		last_death_cause, last_start_failure, last_ready, turn_outcomes, abandoned_session,
		update_round, update_reasons, update_opened_at, update_tasked_at, update_signalled_at,
		update_head, update_told_at,
		update_left_round, provider_error_run, serving_check_look, serving_check_opened_at, serving_retro_run, death_charged,
		pod_end, failure_cause, failed_at, pending_cause, leak_check_cause, ended_work,
		handshake_entry, handshake_generation, handshake_queued_at, handshake_confirmed_at,
		update_repository, update_repository_round,
		working_repository, working_repository_incarnation,
		last_death_at, last_start_failure_at, last_death_digest, last_start_failure_digest, session_run,
		review_launch_head, review_launch_generation,
		start_phase, start_generation, session_agent, step_suspended, launch_failure_times, readmissions,
		retired_at_write_mark, stopped_at, starting_since)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
		$27, $28, $29, $30, $31, $32, $33, $34, $35, $36, $37, $38, $39, $40, $41, $42, $43, $44, $45, $46, $47, $48, $49, $50, $51, $52, $53, $54,
		$55, $56, $57, $58, $59, $60, $61, $62, $63, $64, $65, $66, $67, $68, $69, $70, $71, $72, $73, $74, $75, $76, $77,
		case when $11 = 'retired' then nextval('outbox_write_mark_seq') else 0 end,
		case when $11 in ('suspended', 'retired') then now() end,
		case when $11 = any($78::text[]) then now() end)
		on conflict (token) do update set project = excluded.project, tree = excluded.tree,
		issue = excluded.issue, role = excluded.role, generation = excluded.generation, tree_epoch = excluded.tree_epoch,
		session = excluded.session, session_file = excluded.session_file,
		locator = excluded.locator, state = excluded.state, failure = excluded.failure,
		pod_end = excluded.pod_end,
		launch_failures = excluded.launch_failures, deaths = excluded.deaths,
		prompt_failures = excluded.prompt_failures,
		prompt_retires = excluded.prompt_retires, boot_token_hash = excluded.boot_token_hash,
		capability_hash = excluded.capability_hash, uncertain_streak = excluded.uncertain_streak,
		last_start_row = excluded.last_start_row,
		-- The number outbox_write_mark_seq hands this write, taken on the transition into
		-- retired and left alone by every other write (this function's doc).
		retired_at_write_mark = case when excluded.state = 'retired' and claims.state <> 'retired'
			then nextval('outbox_write_mark_seq') else claims.retired_at_write_mark end,
		-- When the claim stopped, for a suspended or a retired claim (record.HolderClaim.StoppedAt):
		-- this write's own time on the move into either from a state that is neither, the moment
		-- already held on a move between the two, and nothing once it runs again (this function's
		-- doc).
		stopped_at = case when excluded.state not in ('suspended', 'retired') then null
			when claims.state in ('suspended', 'retired') then claims.stopped_at else now() end,
		-- When the claim's start began, for a claim in a state of a start that has not reached its
		-- agent's ready (record.HolderClaim.StartingSince): this write's own time on the move into
		-- one of them from a state that is none of them, the moment already held on a move between
		-- two of them, and nothing once it is ready, in a turn or stopped (this function's doc).
		starting_since = case when excluded.state <> all($78::text[]) then null
			when claims.state = any($78::text[]) then claims.starting_since else now() end,
		serving_generation = excluded.serving_generation,
		given_entry = excluded.given_entry,
		served_entry = excluded.served_entry,
		agent_secrets_enrollment = excluded.agent_secrets_enrollment,
		agent_secrets_enrollment_incarnation = excluded.agent_secrets_enrollment_incarnation,
		suspended_by = excluded.suspended_by,
		plugin_contract = excluded.plugin_contract,
		plugin_relaunch_for = excluded.plugin_relaunch_for,
		agent_resume_generation = excluded.agent_resume_generation,
		review_launch_head = excluded.review_launch_head,
		review_launch_generation = excluded.review_launch_generation,
		delivered_rows = (select coalesce(array_agg(distinct delivered order by delivered), '{}'::bigint[])
			from unnest(claims.delivered_rows || excluded.delivered_rows) as delivered),
		last_turn_start = excluded.last_turn_start, last_turn_end = excluded.last_turn_end,
		message_mark_at = case when excluded.state = 'retired' then null else claims.message_mark_at end,
		-- The row stays as the tombstone of an ended mark, which no retry of that row marks again
		-- (markClaimSignOffTx). The time ends on the move into retired, and where the machine ended
		-- the mark of the row the store still holds ($79): never a newer mark it has not read.
		sign_off_mark_at = case when excluded.state = 'retired' and claims.state <> 'retired'
			or claims.sign_off_mark_row = nullif($79::bigint, 0) then null else claims.sign_off_mark_at end,
		last_death_cause = excluded.last_death_cause, last_death_at = excluded.last_death_at,
		last_death_digest = excluded.last_death_digest,
		last_start_failure = excluded.last_start_failure, last_start_failure_at = excluded.last_start_failure_at,
		last_start_failure_digest = excluded.last_start_failure_digest,
		last_ready = excluded.last_ready, turn_outcomes = excluded.turn_outcomes,
		abandoned_session = excluded.abandoned_session,
		update_round = excluded.update_round, update_reasons = excluded.update_reasons,
		update_opened_at = excluded.update_opened_at, update_tasked_at = excluded.update_tasked_at,
		update_signalled_at = excluded.update_signalled_at, update_head = excluded.update_head,
		update_told_at = excluded.update_told_at,
		update_left_round = excluded.update_left_round,
		update_repository = excluded.update_repository,
		update_repository_round = excluded.update_repository_round,
		working_repository = excluded.working_repository,
		working_repository_incarnation = excluded.working_repository_incarnation,
		provider_error_run = excluded.provider_error_run,
		serving_check_look = excluded.serving_check_look,
		serving_check_opened_at = excluded.serving_check_opened_at,
		serving_retro_run = excluded.serving_retro_run,
		death_charged = excluded.death_charged,
		failure_cause = excluded.failure_cause,
		failed_at = excluded.failed_at,
		pending_cause = excluded.pending_cause,
		leak_check_cause = excluded.leak_check_cause,
		ended_work = excluded.ended_work,
		session_run = excluded.session_run,
		handshake_entry = excluded.handshake_entry,
		handshake_generation = excluded.handshake_generation,
		handshake_queued_at = excluded.handshake_queued_at,
		handshake_confirmed_at = excluded.handshake_confirmed_at,
		start_phase = excluded.start_phase,
		start_generation = excluded.start_generation,
		session_agent = excluded.session_agent,
		step_suspended = excluded.step_suspended,
		launch_failure_times = excluded.launch_failure_times,
		readmissions = excluded.readmissions,
		-- The four activity columns (activity_at, activity_background, activity_kinds,
		-- activity_next_reminder_at) and the eight step columns (step_at, turn_started_at,
		-- step_tool, step_call_id, step_args_bytes, step_args_hash, step_started_at,
		-- step_ended_at) are no part of a claim's write: PutClaimActivity and PutClaimStep own
		-- them, and a machine's write carries whatever its in-memory claim last read, so a
		-- report the session sent, or a step the stream reported, since that read would be
		-- erased by the next state it persists.
		--
		-- The one exception: a write that moves the generation is a launch (supervise's
		-- launchNow), and it clears the report. The report describes the process that made it,
		-- and the launch replaces that process; a Claude Code worker reports only at its Stop
		-- hook, so its dead process's report would otherwise stand, background work and all.
		-- This is the one place the rule lives. Two readers check the generation as well, each
		-- because it holds a launch apart from the row: ClaimActivity answers only the launch it
		-- is asked of, and the update round (internal/daemon's roundGroup) takes a row's report
		-- onto a machine's view only where the view is of the row's own generation, because a
		-- view of another launch is a process the row's report does not describe.
		activity_at = case when claims.generation <> excluded.generation
			then null else claims.activity_at end,
		activity_background = case when claims.generation <> excluded.generation
			then false else claims.activity_background end,
		activity_kinds = case when claims.generation <> excluded.generation
			then '' else claims.activity_kinds end,
		activity_next_reminder_at = case when claims.generation <> excluded.generation
			then null else claims.activity_next_reminder_at end,
		updated_at = now()`,
		string(c.Token), c.Project, c.Tree, c.Issue, string(c.Role), int64(c.Generation), int64(c.TreeEpoch),
		c.Session, c.SessionFile, locator, string(c.State), c.Failure,
		c.Budgets.LaunchFailures, c.Budgets.Deaths, c.Budgets.PromptFailures, c.Budgets.PromptRetires,
		c.BootTokenHash, c.CapabilityHash, c.UncertainStreak, c.LastStartRow, int64(c.ServingGeneration), c.GivenEntry, c.ServedEntry,
		enrollmentID, enrollmentIncarnation, string(c.SuspendedBy),
		c.PluginContract, c.PluginRelaunchFor, int64(c.AgentResumeGeneration), delivered,
		instant(c.LastTurnStart), instant(c.LastTurnEnd),
		c.LastDeathCause, c.LastStartFailure, instant(c.LastReady), outcomes, abandoned,
		c.UpdateRound, c.UpdateReasons, c.UpdateOpenedAt, c.UpdateTaskedAt, c.UpdateSignalledAt,
		c.UpdateHead, c.UpdateToldAt,
		c.UpdateLeftRound, c.ProviderErrorRun, c.ServingCheckLook.Look, instant(c.ServingCheckLook.OpenedAt), int64(c.ServingRetroRun), c.DeathCharged,
		c.PodEnd, string(c.FailureCause), instant(c.FailedAt), string(c.PendingCause), c.LeakCheckCause, endedWork,
		c.Handshake.Entry, int64(c.Handshake.Generation), instant(c.Handshake.QueuedAt), instant(c.Handshake.ConfirmedAt),
		repository, repositoryRound,
		working, workingIncarnation,
		instant(c.LastDeathAt), instant(c.LastStartFailureAt),
		causeDigest(c.LastDeathCause, c.LastDeathAt), causeDigest(c.LastStartFailure, c.LastStartFailureAt), sessionRun,
		c.ReviewLaunchHead, int64(c.ReviewLaunchGeneration),
		string(c.Start.Phase), int64(c.Start.Generation), string(c.SessionAgent), c.StepSuspended,
		launchFailureTimes, readmissions, unreadyStates(), endedSignOff,
	)
	if err != nil {
		return fmt.Errorf("put claim %s: %w", c.Token, err)
	}
	return nil
}

// refusedRow is a claim write the store refuses itself, in Go, before the statement: the error
// format and args spell, under rule, of the type supervise's rule reads as refused
// (supervise.RowRefusedError). A %w in format keeps the error it wraps in the chain.
func refusedRow(rule, format string, args ...any) error {
	return &supervise.RowRefusedError{Rule: rule, Err: fmt.Errorf(format, args...)}
}

// int4Column is one integer column a claim write sends, by its name, with the value it sends.
type int4Column struct {
	name  string
	value int
}

// claimInt4Columns is every integer column of claims that a claim write sends (upsertClaim), each
// with the value c gives it: the one inventory the store's range check reads, which
// TestEveryIntegerColumnOfAClaimWriteIsCheckedBeforeTheStatement holds to the migrated schema.
// step_args_bytes is no column of a claim write: PutClaimStep writes it alone.
func claimInt4Columns(c supervise.Claim) []int4Column {
	return []int4Column{
		{"launch_failures", c.Budgets.LaunchFailures},
		{"deaths", c.Budgets.Deaths},
		{"prompt_failures", c.Budgets.PromptFailures},
		{"prompt_retires", c.Budgets.PromptRetires},
		{"uncertain_streak", c.UncertainStreak},
		{"plugin_contract", c.PluginContract},
		{"plugin_relaunch_for", c.PluginRelaunchFor},
		{"provider_error_run", c.ProviderErrorRun},
		{"serving_check_look", c.ServingCheckLook.Look},
	}
}

// deliveryInt4Columns is every integer column of pending_task_deliveries that a delivery write
// sends (putDelivery), each with the value d gives it, as claimInt4Columns is of claims.
func deliveryInt4Columns(d supervise.Delivery) []int4Column {
	return []int4Column{
		{"check_look", d.CheckLook.Look},
		{"send_failures", d.SendFailures},
		{"provider_error_retries", d.ProviderErrorRetries},
	}
}

// unfitInt4 is the first of columns whose value no integer column holds, and false where each
// fits. It is checked before the statement, so pgx's own refusal of such a value (pgtype), which
// carries no SQLSTATE and would be read as an outage, is never what a claim write answers.
func unfitInt4(columns []int4Column) (int4Column, bool) {
	for _, column := range columns {
		if column.value < math.MinInt32 || column.value > math.MaxInt32 {
			return column, true
		}
	}
	return int4Column{}, false
}

// Claims reads every claim with its pending delivery, in token order. A stored locator that does
// not validate refuses the whole read, naming the claim: a daemon that loaded it would believe in
// a process it has no way to act on.
func (s *Store) Claims(ctx context.Context) ([]supervise.Claim, error) {
	return ReadOnly(ctx, s.pool, "read claims", func(ctx context.Context, tx pgx.Tx) ([]supervise.Claim, error) {
		return readClaims(ctx, tx, "")
	})
}

// ClaimsTx is Claims through tx's snapshot. State reports use it with their durable issue and
// outbox reads, so a claim's state and the queued start that might wake it cannot come from two
// moments.
func (s *Store) ClaimsTx(ctx context.Context, tx pgx.Tx) ([]supervise.Claim, error) {
	return readClaims(ctx, tx, "")
}

// ClaimTx is the claim of token through tx, as Claims reads every claim: with its pending
// delivery, the entry it last served and its update round, which is what a rule of the claim's
// own reads where a narrower read of it carries less, such as the entry it serves
// (supervise.Claim.ServingEntry) after the released-claim read (ReleasedClaimsOf). A token no
// claim holds is refused.
func ClaimTx(ctx context.Context, tx pgx.Tx, token claim.Token) (supervise.Claim, error) {
	claims, err := readClaims(ctx, tx, " where c.token = $1", string(token))
	if err != nil {
		return supervise.Claim{}, err
	}
	if len(claims) == 0 {
		return supervise.Claim{}, fmt.Errorf("no claim holds token %s", token)
	}
	return claims[0], nil
}

// readClaims reads the claims filter selects — a where clause over claims c, binding args, and ""
// for every claim — with their pending deliveries, in token order.
func readClaims(ctx context.Context, tx pgx.Tx, filter string, args ...any) ([]supervise.Claim, error) {
	rows, err := tx.Query(ctx, claimSelect+filter+" order by c.token", args...)
	if err != nil {
		return nil, fmt.Errorf("read claims: %w", err)
	}
	defer rows.Close()
	var claims []supervise.Claim
	for rows.Next() {
		c, err := scanClaim(rows)
		if err != nil {
			return nil, err
		}
		claims = append(claims, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read claims: %w", err)
	}
	return claims, nil
}

// ClaimIssue is the issue the claim of token is on, from the daemon's own claims and nothing a pane
// can write: what a tmux pane adopted after a restart is told its own repository by (the daemon's
// claimRepository, the tmux runtime's Options.ClaimRepository), the one its bundle's write token
// reaches, since a token spells its issue lowercased. A token no claim holds is refused.
func (s *Store) ClaimIssue(ctx context.Context, token claim.Token) (string, error) {
	return s.claimColumn(ctx, token, "issue")
}

// ClaimRole reads the claim's stored role, not the agent encoded in its token.
// The tmux refresher uses it for panes whose launches this daemon did not see.
func (s *Store) ClaimRole(ctx context.Context, token claim.Token) (claim.Role, error) {
	role, err := s.claimColumn(ctx, token, "role")
	return claim.Role(role), err
}

// claimColumn reads a claim by token in a read-only transaction. Callers pass only a fixed
// column name, never user input.
func (s *Store) claimColumn(ctx context.Context, token claim.Token, column string) (string, error) {
	var value string
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select `+column+` from claims where token = $1`, string(token)).Scan(&value)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("no claim holds token %s", token)
	}
	if err != nil {
		return "", fmt.Errorf("read the %s of claim %s: %w", column, token, err)
	}
	return value, nil
}

// claimMayRun is the stored claim that may still hold a process: one in a state that runs, or one
// that still records a locator.
const claimMayRun = `(state not in ('suspended', 'failed', 'retired') or locator is not null)`

// StoredClaimMayRun is whether the stored claim of token may still hold a process and was last
// started no later than row. A stop row that finds no machine for such a claim is a wait: the
// supervisor persists a claim before it publishes its machine, and the stop is for that machine.
func (s *Store) StoredClaimMayRun(ctx context.Context, token claim.Token, row int64) (bool, error) {
	var may bool
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists (select 1 from claims where token = $1 and last_start_row <= $2 and `+claimMayRun+`)`,
			string(token), row).Scan(&may)
	})
	if err != nil {
		return false, fmt.Errorf("read stored claim %s: %w", token, err)
	}
	return may, nil
}

// StoredClaimMayRunIn is whether the stored claim of token stands in tree and may still hold a
// process. Its caller can wait for the supervising machine rather than treating no machine as no
// process. Unlike StoredClaimMayRun, it has no start-row term: no start of another tree runs
// against a claim still standing in this tree.
func (s *Store) StoredClaimMayRunIn(ctx context.Context, token claim.Token, tree string) (bool, error) {
	var may bool
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists (select 1 from claims where token = $1 and tree = $2 and `+claimMayRun+`)`,
			string(token), tree).Scan(&may)
	})
	if err != nil {
		return false, fmt.Errorf("read stored claim %s in tree %s: %w", token, tree, err)
	}
	return may, nil
}

// ClaimUnretired is whether the store holds token's claim in any state but retired: the claims the
// daemon's orphan sweep knows (knownClaims), read at the moment the runtime decides rather than when
// the sweep read its claims. A token no claim holds is not unretired.
func (s *Store) ClaimUnretired(ctx context.Context, token claim.Token) (bool, error) {
	var unretired bool
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists (select 1 from claims where token = $1 and state <> $2)`,
			string(token), string(supervise.StateRetired)).Scan(&unretired)
	})
	if err != nil {
		return false, fmt.Errorf("read whether claim %s is retired: %w", token, err)
	}
	return unretired, nil
}

// runsNothingStates is supervise's runs-nothing set (supervise.RunsNothingStates), as the text
// array a query binds: the store names no state of that set itself.
func runsNothingStates() []string { return claimStateNames(supervise.RunsNothingStates()) }

// goneStates is supervise's gone set (supervise.GoneStates: suspended, failed, retired), as the
// text array a query binds: the store names no state of that set itself.
func goneStates() []string { return claimStateNames(supervise.GoneStates()) }

// unreadyStates is supervise's unready set (supervise.UnreadyStates: queued, launch_uncertain,
// launching, shim_connected, registered), as the text array a query binds: the store names no
// state of that set itself.
func unreadyStates() []string { return claimStateNames(supervise.UnreadyStates()) }

// claimStateNames is states as the text array a query binds.
func claimStateNames(states []supervise.ClaimState) []string {
	names := make([]string, len(states))
	for i, state := range states {
		names[i] = string(state)
	}
	return names
}

// IssueRunsElsewhere names, as token:state, a stored claim of issue whose tree is not tree and that
// does not run nothing: a claim in a state with a process of its own, running or coming up
// (supervise.RunsNothingStates), or one that still records a locator. It answers "" when none
// does. A child carried into a tree of its own keeps its Sandbox, labelled with the tree it left,
// until a launch of its new tree relabels it: while a claim of the old tree runs there, the relabel
// would end it.
func (s *Store) IssueRunsElsewhere(ctx context.Context, project, issue, tree string) (string, error) {
	var running string
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select token || ':' || state from claims where project = $1 and issue = $2 and tree <> $3
			and not (state = any($4) and locator is null) order by token limit 1`, project, issue, tree, runsNothingStates()).Scan(&running)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read the claims of issue %s outside tree %s: %w", issue, tree, err)
	}
	return running, nil
}

// HasLegacySandboxClaims is a raw JSON census used before Claims unmarshals locators. A legacy
// per-claim Sandbox locator lacks podUid/container/generation, so the normal strict locator
// decoder would refuse first without naming the layout migration that is needed.
func (s *Store) HasLegacySandboxClaims(ctx context.Context, project string) (bool, error) {
	var legacy bool
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select exists (
			select 1 from claims where project = $1 and locator->>'runtime' = 'sandbox'
			and (locator->'sandbox'->>'podUid' is null or locator->'sandbox'->>'container' is null
				or locator->'sandbox'->>'generation' is null)
		)`, project).Scan(&legacy)
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			// A brand-new database has no claims table until the first migration, and therefore
			// cannot contain a legacy locator. This preserves the no-schema-write-before-census
			// ordering for existing databases.
			return false, nil
		}
		return false, fmt.Errorf("census legacy Sandbox claims for %s: %w", project, err)
	}
	return legacy, nil
}

// ClaimByBootTokenHash finds the claim whose current launch minted the boot token with this hash
// — how a shim's hello and an agent's registration find the claim they belong to.
func (s *Store) ClaimByBootTokenHash(ctx context.Context, hash []byte) (supervise.Claim, bool, error) {
	return s.claimWhere(ctx, "c.boot_token_hash = $1", hash)
}

// ReadClaim is the claim of token with its pending delivery, read as Claims reads each claim at a
// daemon start (claimSelect, scanClaim), and false with no error where no row holds token: the
// read a machine makes after a claim write the store refused, to build itself again over the row
// the store holds (supervise.Store.ReadClaim).
func (s *Store) ReadClaim(ctx context.Context, token claim.Token) (supervise.Claim, bool, error) {
	c, found, err := s.claimWhere(ctx, "c.token = $1", string(token))
	if err != nil {
		return supervise.Claim{}, false, fmt.Errorf("read claim %s: %w", token, err)
	}
	return c, found, nil
}

// claimWhere is the one claim, with its pending delivery, that the condition where holds for with
// arg as its $1, read in a read-only transaction as Claims reads each claim (claimSelect,
// scanClaim), and false with no error where no row does.
func (s *Store) claimWhere(ctx context.Context, where string, arg any) (supervise.Claim, bool, error) {
	var c supervise.Claim
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		c, err = scanClaim(tx.QueryRow(ctx, claimSelect+" where "+where, arg))
		return err
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.Claim{}, false, nil
	}
	if err != nil {
		return supervise.Claim{}, false, err
	}
	return c, true, nil
}

// PutDelivery writes the claim's pending delivery, replacing the one it had: a claim has at most
// one. A token no claim carries is refused. It is one transaction, because the write carries what
// the task names of the decisions a person made while nobody in its root's tree could hear them:
// queued or taken back, the delivery holds those rows; confirmed, it tells them (kept_decisions.go).
// The news of the approved design the task carries is held the other way round: confirmed, the
// row is itself the credit of what the prompt its turn answers carried; final, the write folds that
// credit into the told rows (design_news_told.go).
func (s *Store) PutDelivery(ctx context.Context, token claim.Token, d supervise.Delivery) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error { return putDelivery(ctx, tx, token, d) })
}

// putDelivery writes a delivery through the caller's transaction: the one PutDelivery opens, or
// the one that carries the claim the delivery is confirmed against. It takes a transaction
// because it reads the row it is about to replace and holds that reading until it has written
// (kept_decisions.go's putBackARetakenConfirmation), which no autocommit statement can do. The
// rows the task names go with it: a delivery still unconfirmed holds them, under this claim and
// this delivery id, taking each from the start row that claimed it and from whatever id the
// claim's previous delivery held it under; the write that records the confirmation tells them.
// The news a prompt of it carried (Delivery.Carried) is the delivery's credit while the row holds
// a confirmation, which the readers of what an audience took read from the row. The machine
// records the turn's clean result (Delivery.Ran, carried_ran) by the mark's own write
// (MarkDeliveryRan), and a write here of a delivery that holds it — the settle that makes a mark
// the store did not take, or any later write before the retirement — writes the mark beside the
// rest; either makes the credit final and folds it into the told rows (settleDesignNews), and on a
// delivery with no copy folds nothing. Each rendering of its news takes the next mark of the order
// of opening writes when it is first written, and the copy keeps the mark of the rendering it
// copies (deliveryMarks).
// All of it is in the caller's transaction, so no row is ever held by a delivery the store does
// not hold, and no confirmation commits without telling what it confirmed.
//
// It refuses, before any statement, a delivery no column holds, as upsertClaim refuses a claim:
// a generation or retro run past its bigint column, an int past its integer column
// (deliveryInt4Columns) and a resume mark whose JSON does not encode, each a
// supervise.RowRefusedError.
func putDelivery(ctx context.Context, tx pgx.Tx, token claim.Token, d supervise.Delivery) error {
	if d.Generation > math.MaxInt64 {
		return refusedRow(supervise.RuleBigintFit, "put delivery %s on %s: generation %d does not fit a bigint", d.ID, token, d.Generation)
	}
	if d.RetroRun > math.MaxInt64 {
		return refusedRow(supervise.RuleBigintFit, "put delivery %s on %s: retro run %d does not fit a bigint", d.ID, token, d.RetroRun)
	}
	if column, unfit := unfitInt4(deliveryInt4Columns(d)); unfit {
		return refusedRow(supervise.RuleInt4Fit, "put delivery %s on %s: %s %d does not fit an integer column", d.ID, token, column.name, column.value)
	}
	kept, news, carried := keptDecisions(d.Kept), designNews(d.News), designNews(d.Carried)
	var startAt []byte
	if d.StartAt.Set() {
		encoded, err := json.Marshal(d.StartAt)
		if err != nil {
			return fmt.Errorf("put delivery %s on %s: encode its start at the branch: %w", d.ID, token, err)
		}
		startAt = encoded
	}
	resume, err := resumeColumn(d)
	if err != nil {
		return refusedRow(supervise.RuleJSONEncode, "put delivery %s on %s: %w", d.ID, token, err)
	}
	unconfirmed := d.ConfirmedAt.IsZero()
	if unconfirmed {
		if err := putBackARetakenConfirmation(ctx, tx, token, d.ID, kept); err != nil {
			return err
		}
	}
	newsMark, carriedMark, err := deliveryMarks(ctx, tx, token, news, carried)
	if err != nil {
		return fmt.Errorf("put delivery %s on %s: %w", d.ID, token, err)
	}
	if err := settleDesignNews(ctx, tx, token, d, carried, carriedMark); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `insert into pending_task_deliveries (claim_token, delivery_id, task,
		phase, generation, entry, check_look, check_opened_at, queued_at, delivered_at, marked_by,
		confirmed_at, interrupted, prompted, out_of_memory,
		send_failures, last_send_failure_at, last_send_error, kept_decisions,
		provider_error_retries, provider_error_note, resume, design_news, carried_news, carried_ran,
		news_only, round_named, start_at, retro_run, look_id, agent, news_mark, carried_mark, plan_task, branch)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18,
		coalesce($19::jsonb, '{}'::jsonb), $20, $21, $22::jsonb, $23::jsonb, $24::jsonb, $25, $26, $27, $28::jsonb, $29, nullif($30::text, ''),
		$31, $32, $33, $34, $35)
		on conflict (claim_token) do update set delivery_id = excluded.delivery_id,
		task = excluded.task, phase = excluded.phase, generation = excluded.generation,
		entry = excluded.entry, check_look = excluded.check_look,
		check_opened_at = excluded.check_opened_at, retro_run = excluded.retro_run, queued_at = excluded.queued_at,
		delivered_at = excluded.delivered_at, marked_by = excluded.marked_by, confirmed_at = excluded.confirmed_at,
		interrupted = excluded.interrupted, prompted = excluded.prompted,
		out_of_memory = excluded.out_of_memory, send_failures = excluded.send_failures,
		last_send_failure_at = excluded.last_send_failure_at, last_send_error = excluded.last_send_error,
		kept_decisions = excluded.kept_decisions,
		provider_error_retries = excluded.provider_error_retries,
		provider_error_note = excluded.provider_error_note, resume = excluded.resume,
		design_news = excluded.design_news, carried_news = excluded.carried_news,
		carried_ran = excluded.carried_ran, news_only = excluded.news_only,
		round_named = excluded.round_named, start_at = excluded.start_at, look_id = excluded.look_id, agent = excluded.agent,
		news_mark = excluded.news_mark, carried_mark = excluded.carried_mark, plan_task = excluded.plan_task,
		branch = excluded.branch`,
		string(token), d.ID, d.Task, string(d.Phase), int64(d.Generation), d.Entry,
		d.CheckLook.Look, instant(d.CheckLook.OpenedAt), d.QueuedAt, instant(d.DeliveredAt), d.MarkedBy,
		instant(d.ConfirmedAt), d.Interrupted, d.Prompted, d.OutOfMemory,
		d.SendFailures, instant(d.LastSendFailureAt), d.LastSendError, kept,
		d.ProviderErrorRetries, d.ProviderErrorNote, resume, news, carried, d.Ran, d.NewsOnly, d.RoundNamed,
		startAt, int64(d.RetroRun), d.LookID, string(d.Agent), newsMark, carriedMark, d.PlanTask, d.Branch,
	)
	if err != nil {
		return fmt.Errorf("put delivery %s on %s: %w", d.ID, token, err)
	}
	if unconfirmed {
		return holdKeptDecisions(ctx, tx, token, d.ID, kept)
	}
	return tellKeptDecisions(ctx, tx, token, d.ID)
}

// PutClaimAndDelivery writes a claim and its pending delivery in one transaction: a confirmation
// records both, and a daemon that died between them would leave a claim recorded as working whose
// delivery nothing retires or re-sends — a task the shim has already answered, so its worker is
// never prompted again and the phase waits. It is also where a confirmation tells the decisions
// its delivery holds, in that same transaction and for the same reason.
func (s *Store) PutClaimAndDelivery(ctx context.Context, c supervise.Claim, d supervise.Delivery) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return s.PutClaimAndDeliveryTx(ctx, tx, c, d)
	})
}

// PutClaimAndDeliveryTx is PutClaimAndDelivery inside a caller's transaction, for the stop a
// project's pause makes of a claim that holds a pending delivery (PutClaimTx). The publication of
// the issue's role sessions and the state event the claim's write queues are woken once the
// caller's transaction commits, as every claim write's are (putClaim).
func (s *Store) PutClaimAndDeliveryTx(ctx context.Context, tx pgx.Tx, c supervise.Claim, d supervise.Delivery) error {
	if err := s.putClaim(ctx, tx, c); err != nil {
		return err
	}
	return putDelivery(ctx, tx, c.Token, d)
}

// RetireDelivery removes the claim's pending delivery, fenced on its id: retiring a delivery the
// claim does not hold is refused, and the one it does hold stays. The claim it is given is written
// in the same transaction, because the run a claim serves is set by the retiring of the task that
// ran: a delete that committed without it would leave a daemon crashed in between with a claim
// that has forgotten the run its worker is still working. What the delivery held is left KEPT in
// that same transaction: a retired task tells nothing, so each row waits for the next start or
// catch-up of its own issue's tree to name it. A confirmed delivery whose turn's result never said
// the turn ran ends its credit with its row (pending_task_deliveries.carried_news,
// design_news_told.go), and writes nothing else: a newer task took its place while that turn was
// still running, or the turn ended with no result this daemon was waiting on, and a provider error
// that ends it would be dropped as the result of a task the claim no longer holds. The news is owed
// again, and a later task carries it: told twice, never not at all. A final credit was folded into
// the told rows by the write that made it final, and stays there.
//
// A delete that removes no row is refused two ways, because pending_task_deliveries is keyed on
// the claim: the row holds no delivery at all, or it holds one under another id. The first is
// the retirement this call already committed and whose answer the caller lost, and it carries
// supervise.ErrNoSuchDelivery so that the caller can read it as its own write made good rather
// than as a fresh failure. The second is a different claim altogether — a write that rotated the
// delivery's id committed after its answer was cut off, so the row holds the new delivery while
// the caller is retiring the old one — and it carries supervise.ErrOtherDelivery, naming both
// ids, which is not ErrNoSuchDelivery and must never be read as one: that would drop the
// delivery memory holds and leave the stored one behind, pending and unretired. Which it is can
// only be read from the row, so it is read in the same transaction as the delete that found
// nothing (fencedRefusal).
func (s *Store) RetireDelivery(ctx context.Context, c supervise.Claim, deliveryID string) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := s.putClaim(ctx, tx, c); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			"delete from pending_task_deliveries where claim_token = $1 and delivery_id = $2",
			string(c.Token), deliveryID,
		)
		if err != nil {
			return fmt.Errorf("retire delivery %s on %s: %w", deliveryID, c.Token, err)
		}
		if tag.RowsAffected() == 0 {
			return fencedRefusal(ctx, tx, c.Token, fmt.Sprintf("retire delivery %s on %s", deliveryID, c.Token))
		}
		return releaseKeptDecisions(ctx, tx, c.Token, deliveryID)
	})
}

// MarkDeliveryRan records that the result of the prompt whose turn the claim's delivery's
// confirmation took said that turn ran with no provider error (supervise.Delivery.Ran,
// carried_ran), and writes nothing else of the row: it is the machine's write of a prompt's clean
// result, for every task, news or none. It is fenced on the delivery's id, as RetireDelivery is,
// and refused the same two ways (fencedRefusal), because a write of the whole delivery
// (PutDelivery) is an upsert on the claim: such a write of the mark, made after the store retired
// the delivery, would put the retired task back on the row, and one made after a rotation of the
// id committed would write the delivery memory holds over the one the row holds.
//
// On a confirmed delivery that holds a copy (carried_news), the same transaction makes that credit
// final and folds it into the told rows (settleDesignNews), with the confirmation and the copy's
// mark as the row holds them; on a delivery with no copy or no confirmation it folds nothing. Made
// twice, it sets a mark already set and folds a copy whose second fold changes nothing.
func (s *Store) MarkDeliveryRan(ctx context.Context, token claim.Token, deliveryID string) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		var (
			confirmed *time.Time
			carried   []byte
			mark      int64
		)
		err := tx.QueryRow(ctx, `update pending_task_deliveries set carried_ran = true
			where claim_token = $1 and delivery_id = $2
			returning confirmed_at, carried_news, carried_mark`,
			string(token), deliveryID,
		).Scan(&confirmed, &carried, &mark)
		if errors.Is(err, pgx.ErrNoRows) {
			return fencedRefusal(ctx, tx, token, fmt.Sprintf("mark delivery %s ran on %s", deliveryID, token))
		}
		if err != nil {
			return fmt.Errorf("mark delivery %s ran on %s: %w", deliveryID, token, err)
		}
		marked := supervise.Delivery{ID: deliveryID, ConfirmedAt: orZero(confirmed), Ran: true}
		return settleDesignNews(ctx, tx, token, marked, designNews(carried), mark)
	})
}

// fencedRefusal is the refusal of write, a write fenced on a delivery's id (RetireDelivery,
// MarkDeliveryRan), whose statement found no row of that id on token's claim. Which refusal it is
// can only be read from the row, so it is read here, in the same transaction as the statement that
// found nothing: supervise.ErrNoSuchDelivery where the row holds no delivery at all, and
// supervise.ErrOtherDelivery, naming the id the row holds, where it holds another.
func fencedRefusal(ctx context.Context, tx pgx.Tx, token claim.Token, write string) error {
	var stored string
	switch err := tx.QueryRow(ctx,
		"select delivery_id from pending_task_deliveries where claim_token = $1",
		string(token),
	).Scan(&stored); {
	case errors.Is(err, pgx.ErrNoRows):
		return fmt.Errorf("%s: %w", write, supervise.ErrNoSuchDelivery)
	case err != nil:
		return fmt.Errorf("read the pending delivery of %s: %w", token, err)
	default:
		return fmt.Errorf("%s: the row holds delivery %s: %w", write, stored, supervise.ErrOtherDelivery)
	}
}

func scanClaim(row pgx.Row) (supervise.Claim, error) {
	var (
		c                           supervise.Claim
		token, role, state, by      string
		cause, pendingCause         string
		failedAt                    *time.Time
		generation, treeEpoch       int64
		agentResumeGeneration       int64
		reviewLaunchGeneration      int64
		locator                     []byte
		working                     *string
		workingIncarnation          string
		deliveryID, task            *string
		markedBy                    *string
		deliveryPhase               *string
		deliveryGeneration          *int64
		deliveryEntry               *int64
		deliveryCheckLook           *int
		deliveryCheckOpened         *time.Time
		deliveryRetroRun            *int64
		servingGeneration           int64
		servingCheckLook            int
		servingCheckOpened          *time.Time
		servingRetroRun             int64
		handshakeGeneration         int64
		handshakeQueued             *time.Time
		handshakeConfirmed          *time.Time
		enrollmentID, enrollmentIC  *string
		queuedAt, delivered         *time.Time
		confirmed                   *time.Time
		interrupted, prompted       *bool
		outOfMemory                 *bool
		sendFailures                *int64
		lastSendFailure             *time.Time
		lastSendError               *string
		turnStart, turnEnd          *time.Time
		messageMark, signOffMark    *time.Time
		lastReady                   *time.Time
		deathAt, startFailureAt     *time.Time
		deathDigest, failureDigest  []byte
		outcomes                    []byte
		abandoned                   []byte
		endedWork                   []byte
		sessionRun                  []byte
		updateOpened, updateTasked  *time.Time
		updateSignalled, updateTold *time.Time
		repository, repositoryRound string
		kept, news, carried         []byte
		ran, newsOnly               bool
		retries                     *int64
		note                        *string
		resume                      []byte
		roundNamed                  *bool
		startAt                     []byte
		stepAt, turnStarted         *time.Time
		stepStarted, stepEnded      *time.Time
		reportedAt, reminderAt      *time.Time
		kinds, lookID, planTask     string
		branch, deliveryAgent       string
		startPhase                  string
		startGeneration             int64
		sessionAgent                string
		readmissions                []byte
	)
	err := row.Scan(&token, &c.Project, &c.Tree, &c.Issue, &role, &generation, &treeEpoch, &c.Session,
		&c.SessionFile, &locator, &working, &workingIncarnation,
		&state, &c.Failure, &c.PodEnd, &cause, &failedAt, &pendingCause, &c.LeakCheckCause,
		&c.Budgets.LaunchFailures, &c.Budgets.Deaths, &c.Budgets.PromptFailures,
		&c.Budgets.PromptRetires, &c.BootTokenHash, &c.CapabilityHash, &c.UncertainStreak,
		&c.LastStartRow, &servingGeneration, &c.GivenEntry, &c.ServedEntry,
		&c.Handshake.Entry, &handshakeGeneration, &handshakeQueued, &handshakeConfirmed,
		&servingCheckLook, &servingCheckOpened, &servingRetroRun,
		&enrollmentID, &enrollmentIC, &by,
		&c.PluginContract, &c.PluginRelaunchFor, &agentResumeGeneration, &c.ReviewLaunchHead, &reviewLaunchGeneration, &c.DeliveredRows,
		&turnStart, &turnEnd, &messageMark, &c.SignOffMarkRow, &signOffMark, &c.SignOffMarkEntry,
		&c.LastDeathCause, &deathAt, &deathDigest, &c.LastStartFailure, &startFailureAt, &failureDigest, &lastReady,
		&outcomes, &abandoned, &endedWork, &sessionRun,
		&c.UpdateRound, &c.UpdateReasons, &repository, &repositoryRound, &updateOpened, &updateTasked, &updateSignalled,
		&c.UpdateHead, &updateTold,
		&c.UpdateLeftRound, &c.ProviderErrorRun, &c.DeathCharged,
		&stepAt, &turnStarted, &c.Step.Tool, &c.Step.CallID, &c.Step.ArgsBytes,
		&c.Step.ArgsHash, &stepStarted, &stepEnded,
		&reportedAt, &c.ActivityBackground, &kinds, &reminderAt,
		&startPhase, &startGeneration, &sessionAgent, &c.StepSuspended, &c.LaunchFailureTimes, &readmissions,
		&deliveryID, &task, &deliveryPhase, &deliveryGeneration, &deliveryEntry, &deliveryCheckLook, &deliveryCheckOpened, &deliveryRetroRun,
		&queuedAt, &delivered, &markedBy, &confirmed, &interrupted, &prompted, &outOfMemory,
		&sendFailures, &lastSendFailure, &lastSendError, &kept, &retries, &note, &resume, &news, &carried, &ran,
		&newsOnly, &roundNamed, &startAt, &lookID, &deliveryAgent, &planTask, &branch)
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.Claim{}, err
	}
	if err != nil {
		return supervise.Claim{}, fmt.Errorf("read claim: %w", err)
	}
	// An empty array is a claim no row has given a task, which the supervisor holds as no slice at
	// all: the two read the same everywhere, and a restored claim equals the one that was written.
	if len(c.DeliveredRows) == 0 {
		c.DeliveredRows = nil
	}
	// So is an empty array of failed launches a claim that counts none (upsertClaim).
	if len(c.LaunchFailureTimes) == 0 {
		c.LaunchFailureTimes = nil
	}
	// And an empty object of re-admissions a claim that took none (upsertClaim).
	if err := json.Unmarshal(readmissions, &c.Readmissions); err != nil {
		return supervise.Claim{}, fmt.Errorf("read the re-admissions of claim %s: %w", token, err)
	}
	if len(c.Readmissions) == 0 {
		c.Readmissions = nil
	}
	c.Token, c.Role, c.State, c.SuspendedBy = claim.Token(token), claim.Role(role), supervise.ClaimState(state), supervise.SuspendSource(by)
	c.FailureCause, c.PendingCause = supervise.FailureCause(cause), supervise.FailureCause(pendingCause)
	c.FailedAt = orZero(failedAt)
	c.Generation, c.TreeEpoch, c.ServingGeneration = uint64(generation), uint64(treeEpoch), uint64(servingGeneration)
	c.AgentResumeGeneration = uint64(agentResumeGeneration)
	c.ReviewLaunchGeneration = uint64(reviewLaunchGeneration)
	c.ServingCheckLook = supervise.CheckLook{Look: servingCheckLook, OpenedAt: orZero(servingCheckOpened)}
	c.ServingRetroRun = supervise.RetroRun(servingRetroRun)
	// The handshake's two moments are nullable (20261114020537_claim_entry_handshake): a claim queued
	// no task carrying an entry has neither, and one whose task of its entry no turn has confirmed
	// has no confirmed moment, each of which the handshake holds as the zero time.
	c.Handshake.Generation = uint64(handshakeGeneration)
	c.Handshake.QueuedAt, c.Handshake.ConfirmedAt = orZero(handshakeQueued), orZero(handshakeConfirmed)
	if len(outcomes) > 0 {
		if err := json.Unmarshal(outcomes, &c.TurnOutcomes); err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: decode its turn outcomes: %w", token, err)
		}
		if len(c.TurnOutcomes) == 0 {
			// The column's empty array is a claim no turn has been reported for, which is the
			// claim a machine holds before its first report: it reads back as that claim, not as
			// an empty window of its own.
			c.TurnOutcomes = nil
		}
	}
	if abandoned != nil {
		if err := json.Unmarshal(abandoned, &c.Abandoned); err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: decode its abandoned session: %w", token, err)
		}
	}
	// Null is a claim no let-go of whose process ended anything worth telling (putClaim).
	if endedWork != nil {
		if err := json.Unmarshal(endedWork, &c.EndedWork); err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: decode what its last let-go ended: %w", token, err)
		}
	}
	// The run of the session since it last finished a turn, `{}` for none (putClaim).
	if err := json.Unmarshal(sessionRun, &c.SessionRun); err != nil {
		return supervise.Claim{}, fmt.Errorf("read claim %s: decode its session's run: %w", token, err)
	}
	c.LastTurnStart, c.LastTurnEnd, c.LastReady = orZero(turnStart), orZero(turnEnd), orZero(lastReady)
	c.MessageMarkAt, c.SignOffMarkAt = orZero(messageMark), orZero(signOffMark)
	// A cause's time is read only beside a cause whose digest is the one stored with the time
	// (causeTime), and a start failure's time before last_ready is read as none, since this
	// release drops the start failure with its time at every ready; the migration's header
	// (20261124073512_claim_cause_times) says what the two rules leave after a rollback.
	c.LastDeathAt = causeTime(c.LastDeathCause, deathAt, deathDigest)
	c.LastStartFailureAt = causeTime(c.LastStartFailure, startFailureAt, failureDigest)
	if c.LastStartFailureAt.Before(c.LastReady) {
		c.LastStartFailureAt = time.Time{}
	}
	c.UpdateOpenedAt, c.UpdateTaskedAt, c.UpdateSignalledAt, c.UpdateToldAt = updateOpened, updateTasked, updateSignalled, updateTold
	if c.UpdateRepository, err = roundRepositoryOf(repository, repositoryRound, c.UpdateRound); err != nil {
		return supervise.Claim{}, fmt.Errorf("read claim %s: %w", token, err)
	}
	c.Step.At, c.Step.TurnStartedAt = orZero(stepAt), orZero(turnStarted)
	c.Step.StartedAt, c.Step.EndedAt = orZero(stepStarted), orZero(stepEnded)
	// Both activity moments are nullable (migration 20261101214123_claim_session_activity): a
	// session that has reported nothing has no activity_at, and one that armed no reminder no
	// activity_next_reminder_at. The kinds are stored comma-joined in the order the session sent
	// them, and a claim that named none keeps the nil slice rather than one empty kind.
	c.ActivityAt, c.ActivityNextReminderAt = orZero(reportedAt), orZero(reminderAt)
	c.Start = supervise.StartWork{Phase: phase.Phase(startPhase), Generation: uint64(startGeneration)}
	c.SessionAgent = plan.AgentID(sessionAgent)
	if kinds != "" {
		c.ActivityKinds = strings.Split(kinds, ",")
	}
	if locator != nil {
		var loc runtime.Locator
		if err := json.Unmarshal(locator, &loc); err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: decode its locator: %w", token, err)
		}
		if err := loc.Validate(); err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: %w", token, err)
		}
		c.Locator = &loc
	}
	if c.WorkingRepository, err = workingRepositoryOf(working, workingIncarnation, c.Locator); err != nil {
		return supervise.Claim{}, fmt.Errorf("read claim %s: %w", token, err)
	}
	if enrollmentID != nil && enrollmentIC != nil {
		c.Enrollment = &supervise.Enrollment{ID: *enrollmentID, Incarnation: *enrollmentIC}
	}
	if deliveryID != nil {
		wait, err := resumeOf(resume, *deliveryID)
		if err != nil {
			return supervise.Claim{}, fmt.Errorf("read claim %s: %w", token, err)
		}
		c.Pending = &supervise.Delivery{
			ID:          *deliveryID,
			Task:        *task,
			Phase:       phase.Phase(*deliveryPhase),
			Generation:  uint64(orZeroInt(deliveryGeneration)),
			Entry:       orZeroInt(deliveryEntry),
			CheckLook:   supervise.CheckLook{Look: *deliveryCheckLook, OpenedAt: orZero(deliveryCheckOpened)},
			RetroRun:    supervise.RetroRun(orZeroInt(deliveryRetroRun)),
			QueuedAt:    *queuedAt,
			DeliveredAt: orZero(delivered),
			MarkedBy:    *markedBy,
			ConfirmedAt: orZero(confirmed),
			Interrupted: orFalse(interrupted),
			Prompted:    orFalse(prompted),
			OutOfMemory: orFalse(outOfMemory),
			// The three the send failures are diagnosed from: a count, the moment of the last
			// failure — null until a send has failed, which the delivery holds as the zero
			// time — and that failure's error.
			SendFailures:         int(orZeroInt(sendFailures)),
			LastSendFailureAt:    orZero(lastSendFailure),
			LastSendError:        *lastSendError,
			Kept:                 keptDecisions(kept),
			Resume:               wait,
			News:                 designNews(news),
			Carried:              designNews(carried),
			Ran:                  ran,
			NewsOnly:             newsOnly,
			ProviderErrorRetries: int(orZeroInt(retries)),
			ProviderErrorNote:    *note,
			// A delivery a release before this one wrote takes the column's default, false: its
			// task names no review round (supervise's Delivery.message).
			RoundNamed: orFalse(roundNamed),
			// A delivery of the release before can hold a look id that its task does not give
			// (docs/kubernetes.md, "Rolling back the release whose look report gives its look id"),
			// or none, which reads as none. An id holds the task only where it is the current look
			// id of the look the task names (record.LookHolds).
			LookID: lookID,
			// A delivery a release before this one wrote takes the column's default, the empty
			// string: its task names no step's agent for the acknowledgement to record (the rule
			// supervise.Delivery.Agent owns).
			Agent: plan.AgentID(deliveryAgent),
			// A delivery a release before this one wrote names no plan task, which the send-time
			// read of its text reads as the plan's one task (workflow.SentTask).
			PlanTask: planTask,
			Branch:   branch,
		}
		// Null is a task that starts no working copy (putDelivery).
		if startAt != nil {
			if err := json.Unmarshal(startAt, &c.Pending.StartAt); err != nil {
				return supervise.Claim{}, fmt.Errorf("read claim %s: decode its delivery's start at the branch: %w", token, err)
			}
		}
	}
	return c, nil
}

// roundRepositoryColumns is the repository the pod of the claim's update round was built from
// (supervise.Claim.UpdateRepository) as claims.update_repository and update_repository_round
// hold it: its name and the round it was written with, both empty for no repository
// (20261112012123_issue_repository_correction).
func roundRepositoryColumns(c supervise.Claim) (repository, round string) {
	repository = c.UpdateRepository.StringOrEmpty()
	if repository != "" {
		round = c.UpdateRound
	}
	return repository, round
}

// roundRepositoryOf is the repository the two columns hold for round, the round the claim
// records now, and the zero Repository where they hold none for it: an empty name, and a name
// written with another round. A daemon of an earlier release names neither column, so its write
// of the claim leaves both standing through the end of the round they were written with and the
// open of the next, and this release recorded no repository for that next round's pod. A
// name written with round that is no repository is an error rather than no repository, as a
// locator that does not validate is (Claims): the daemon writes only a name it parsed, so such a
// value is a row somebody edited, and read as none it would send the roles of a gone pod to the
// issue branch at origin, which is not where their work is.
func roundRepositoryOf(repository, written, round string) (ghrepo.Repository, error) {
	if repository == "" || written != round {
		return ghrepo.Repository{}, nil
	}
	return ghrepo.Parse("its update round's repository", repository)
}

// workingRepositoryColumns is the repository the claim's process works
// (supervise.Claim.WorkingRepository) as claims.working_repository and
// working_repository_incarnation hold it: its name, the empty name for a launch that named no
// repository, and the incarnation of the process it was recorded for; a null name and an empty
// incarnation where none is recorded, which a claim that records no process never does
// (20261112012123_issue_repository_correction).
func workingRepositoryColumns(c supervise.Claim) (repository *string, incarnation string) {
	if c.WorkingRepository == nil || c.Locator == nil {
		return nil, ""
	}
	name := c.WorkingRepository.StringOrEmpty()
	return &name, c.Locator.Incarnation
}

// workingRepositoryOf is the repository the two columns hold for the process loc names, nil where
// they hold none for it: a null name, no locator, and a name written for another incarnation. A
// daemon of an earlier release names neither column, so its relaunch of the claim writes a locator
// of the new process beside the name this release recorded for the one before, and no launch of
// this release recorded the repository that new process works. An empty name is the zero
// Repository, a launch that named none. A name written for loc's incarnation that is no
// repository is an error rather than none, as a round's repository is (roundRepositoryOf): the
// daemon writes only a name it parsed, so such a value is a row somebody edited, and read as none
// it would send the task's line as composed, from the record, to a process that may not work
// there.
func workingRepositoryOf(repository *string, written string, loc *runtime.Locator) (*ghrepo.Repository, error) {
	if repository == nil || loc == nil || written != loc.Incarnation {
		return nil, nil
	}
	if *repository == "" {
		return &ghrepo.Repository{}, nil
	}
	repo, err := ghrepo.Parse("the repository its process works", *repository)
	if err != nil {
		return nil, err
	}
	return &repo, nil
}

// storedResume is pending_task_deliveries.resume (20261112215432_delivery_resume): the wait a
// resume task answers (supervise.Delivery.Resume) under the id of the delivery it was written
// with. The id is what keeps the mark on its own delivery: a daemon of an earlier release writes
// the claim's next delivery over the row without naming the column, which keeps the value, and a
// wait read under another delivery's id is that leftover and marks nothing.
type storedResume struct {
	Delivery string          `json:"delivery"`
	Wait     json.RawMessage `json:"wait"`
}

// resumeColumn is d's resume mark as the column holds it, nil for a task that is no resume.
func resumeColumn(d supervise.Delivery) ([]byte, error) {
	if len(d.Resume) == 0 {
		return nil, nil
	}
	column, err := json.Marshal(storedResume{Delivery: d.ID, Wait: d.Resume})
	if err != nil {
		return nil, fmt.Errorf("encode the wait its resume task answers: %w", err)
	}
	return column, nil
}

// resumeOf is the wait the column holds for the delivery with id, nil for none: a null column, and
// one written under another delivery's id (storedResume).
func resumeOf(column []byte, id string) ([]byte, error) {
	if len(column) == 0 {
		return nil, nil
	}
	var stored storedResume
	if err := json.Unmarshal(column, &stored); err != nil {
		return nil, fmt.Errorf("decode the wait its resume task answers: %w", err)
	}
	if stored.Delivery != id || len(stored.Wait) == 0 {
		return nil, nil
	}
	return []byte(stored.Wait), nil
}

// instant is a time as a nullable column: the zero time is "not yet", which SQL says as null.
func instant(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

// keptDecisions is a delivery's kept-decision record as the column holds it and as the delivery
// carries it: an empty record ("{}", or nothing at all for a claim with no delivery) is a task that
// names no decision, which the delivery holds as no bytes at all, so a restored delivery equals the
// one that was written.
func keptDecisions(kept []byte) []byte {
	if len(kept) == 0 || string(kept) == "{}" {
		return nil
	}
	return kept
}

// orFalse is a nullable boolean column read as false when null: the left join's delivery columns
// are all null for a claim with no pending delivery.
func orFalse(value *bool) bool {
	return value != nil && *value
}

func orZeroInt(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func orZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

// causeTime is the time a row holds for cause, or the zero time where the cause is empty, the row
// holds no time, or the digest stored with the time is of another text than the cause's.
func causeTime(cause string, at *time.Time, digest []byte) time.Time {
	if cause == "" || at == nil || !bytes.Equal(digest, causeDigest(cause, *at)) {
		return time.Time{}
	}
	return *at
}

// causeDigest is the digest upsertClaim writes beside a cause's time, in the same statement: nil
// where the time is zero, else the 64-bit FNV-1a of the cause's text as the row stores it, in 8
// bytes. It tells the read whether the time is still the cause's, after a daemon of an earlier
// release rewrote the cause and not the time (causeTime), and it protects nothing: the text it is
// taken of stands in plain beside it in the same row.
func causeDigest(cause string, at time.Time) []byte {
	if at.IsZero() {
		return nil
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(cause))
	return h.Sum(nil)
}
