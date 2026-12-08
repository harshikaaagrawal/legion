package record

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/store/storetext"
)

// StepPlace is one place of a task where a step runs: the task, the kind of step (step, retro or
// merge) and its place in the task, from 1 for a step and 0 for a retro or a merge, which no plan
// names (workflow's stepOfWalk).
type StepPlace struct {
	Task  string
	Kind  string
	Place int
}

// StepRun is where the latest run of one place of an issue stands in the store.
type StepRun string

const (
	// RunOpen is a latest start whose run has no end yet: the next end of the step running there
	// is that run's end.
	RunOpen StepRun = "open"
	// RunEnded is a latest start whose run has its end: a later end of that run writes nothing.
	RunEnded StepRun = "ended"
	// RunUncounted is a place whose counted run is over and whose run now, where it holds one,
	// started under an earlier release, which counts no start. Only the roll forward of a rollback
	// writes it (store migration 20261117064152_step_starts_roll_forward), for each place of an
	// issue that release moved, and the daemon's boot opens the run it stands for at the next count
	// (OpenUncountedStep), so its end ends an open run like any other.
	RunUncounted StepRun = "uncounted"
)

// StepStart is the count of starts of one place of an issue, the agent and the moment its latest
// start wrote, and where that start's run stands: what the end of the step running there computes
// the record's id from and writes again (workflow's endStep), so the start and the end agree
// whichever reaches Dispatch first. The zero StepStart is a place no start of this release has
// raised: a step that was running when the release deployed. StartedAt is zero where the moment
// is unknown: an end of such a step whose role's entry recorded none. StartTotals is what the
// latest start read of its agent (KeepStartTotals), nil where it kept nothing.
type StepStart struct {
	Starts      int64
	Agent       string
	StartedAt   time.Time
	Run         StepRun
	StartTotals *StartTotals
}

// RaiseStepStarts counts one more start of place on issue, marks its run open whatever the run
// before it stood at, and answers that start's write: run, given the count with that start in it,
// is the write of the start's record (workflow's startStep). The row keeps the agent and the
// moment that write names, which the run's end writes again, and the write itself — the identity
// of the record, its id among them, and the moment; a start writes nothing else (workflow's
// startStep) — which the roll forward of a rollback ends the record under where an earlier
// release ended the run (store migration 20261117064152_step_starts_roll_forward). It clears the
// start totals the run before kept (KeepStartTotals): the new run's end counts from its own start.
// The new run starts with no owner-step of it told to any claim (MarkOwnerStepTold), no
// owner-step of it ended (MarkOwnerStepEnded) and no sign-off of the place owed (MarkSignedOff).
// It is called in the transaction that writes the start's record.
func (s *Postgres) RaiseStepStarts(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, run func(starts int64) StepRecord) (StepRecord, error) {
	var starts int64
	if err := tx.QueryRow(ctx, `insert into step_starts (issue, task, kind, place, starts, agent, run) values ($1, $2, $3, $4, 1, '', 'open')
		on conflict (issue, task, kind, place) do update set starts = step_starts.starts + 1, run = 'open', start_totals = null,
		owner_told_launch = 0, owner_told_session = '', owner_notice_ended_at = null, sign_off_generation = null, sign_off_unproved = null
		returning starts`, issue, place.Task, place.Kind, place.Place).Scan(&starts); err != nil {
		return StepRecord{}, fmt.Errorf("count a start of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	write := run(starts)
	if err := keepStart(ctx, tx, issue, place, write); err != nil {
		return StepRecord{}, err
	}
	return write, nil
}

// keepStart keeps write, the record of the latest start of place on issue, on the place's row: the
// agent and the moment it names, which the run's end writes again, and the write itself, which the
// roll forward of a rollback ends the record under where an earlier release ended the run.
func keepStart(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, write StepRecord) error {
	identity, err := json.Marshal(write)
	if err != nil {
		return fmt.Errorf("keep the start of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	if _, err := tx.Exec(ctx, `update step_starts set agent = $5, started_at = $6, record = $7
		where issue = $1 and task = $2 and kind = $3 and place = $4`,
		issue, place.Task, place.Kind, place.Place, write.Agent, write.StartedAt, identity); err != nil {
		return fmt.Errorf("keep the start of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	return nil
}

// KeepStartTotals keeps start, what the latest start of place on issue read of its agent, on the
// place's row, which the run's end reads (StepStarts, EndStepStart). The next start of the place
// clears it (RaiseStepStarts). It is called in the start's transaction, after RaiseStepStarts, so
// a place with no row is refused.
func (s *Postgres) KeepStartTotals(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, start StartTotals) error {
	encoded, err := json.Marshal(start)
	if err != nil {
		return fmt.Errorf("keep the start totals of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	tag, err := tx.Exec(ctx, `update step_starts set start_totals = $5 where issue = $1 and task = $2 and kind = $3 and place = $4`,
		issue, place.Task, place.Kind, place.Place, encoded)
	if err != nil {
		return fmt.Errorf("keep the start totals of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("keep the start totals of %s %s/%s/%d: no start of that place is counted", issue, place.Task, place.Kind, place.Place)
	}
	return nil
}

// StepStarts is the count of starts of place on issue, with the agent, the moment, the run and the
// start totals of the latest, unchanged: the zero StepStart where the place has no row.
func (s *Postgres) StepStarts(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (StepStart, error) {
	start, err := scanStepStart(tx.QueryRow(ctx, `select starts, agent, started_at, run, start_totals from step_starts
		where issue = $1 and task = $2 and kind = $3 and place = $4`, issue, place.Task, place.Kind, place.Place))
	if errors.Is(err, pgx.ErrNoRows) {
		return StepStart{}, nil
	}
	if err != nil {
		return StepStart{}, fmt.Errorf("read the starts of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	return start, nil
}

// MarkSignedOff writes generation as the sign-off owed on place, the acceptance's place, and ends
// any sign-off the backfill could not prove there (TakeSignOff). A place with no row, a run no
// start counted and no boot opened, gets one at the count 0 with its run ended, which the next
// start counts on from as from no row.
func (s *Postgres) MarkSignedOff(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, generation uint64) error {
	if _, err := tx.Exec(ctx, `insert into step_starts (issue, task, kind, place, starts, agent, run, sign_off_generation)
		values ($1, $2, $3, $4, 0, '', 'ended', $5)
		on conflict (issue, task, kind, place) do update set sign_off_generation = excluded.sign_off_generation, sign_off_unproved = null`,
		issue, place.Task, place.Kind, place.Place, int64(generation)); err != nil {
		return fmt.Errorf("mark the sign-off of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	return nil
}

// SignOffTaken is what the move into merging found on the acceptance's place (TakeSignOff).
type SignOffTaken struct {
	// Owed is a sign-off of the move's generation: the merger's start it owes carries the mark.
	Owed bool
	// Unproved is the reason the records prove neither that an earlier release's sign-off of that
	// generation was still owed nor that a move into merging used it (store migration
	// 20261206053940_sign_off_wake), and "" for none. Such a start carries no mark.
	Unproved string
}

// TakeSignOff clears what place holds of a sign-off and answers what it held of generation. The
// read locks the row and the clear runs in the same statement, so two moves cannot both take it,
// and the caller's rollback leaves it. A sign-off of another generation is cleared and answers
// the zero SignOffTaken.
func (s *Postgres) TakeSignOff(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, generation uint64) (SignOffTaken, error) {
	var (
		was      int64
		unproved *string
	)
	err := tx.QueryRow(ctx, `with held as (
			select sign_off_generation, sign_off_unproved from step_starts
			where issue = $1 and task = $2 and kind = $3 and place = $4 and sign_off_generation is not null
			for update),
		taken as (
			update step_starts set sign_off_generation = null, sign_off_unproved = null
			where issue = $1 and task = $2 and kind = $3 and place = $4 and exists (select 1 from held))
		select sign_off_generation, sign_off_unproved from held`,
		issue, place.Task, place.Kind, place.Place).Scan(&was, &unproved)
	if errors.Is(err, pgx.ErrNoRows) {
		return SignOffTaken{}, nil
	}
	if err != nil {
		return SignOffTaken{}, fmt.Errorf("take the sign-off of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	switch {
	case was != int64(generation):
		return SignOffTaken{}, nil
	case unproved != nil:
		return SignOffTaken{Unproved: *unproved}, nil
	}
	return SignOffTaken{Owed: true}, nil
}

// UnprovedSignOffs is how many issues of project stand at their generation on a sign-off the
// backfill could prove neither owed nor used (SignOffTaken.Unproved), and are not done: a finished
// issue's run owes no merger start.
func (s *Postgres) UnprovedSignOffs(ctx context.Context, tx pgx.Tx, project string) (int64, error) {
	var count int64
	if err := tx.QueryRow(ctx, `select count(*) from step_starts s join issues i on i.key = s.issue
		where i.project = $1 and i.phase <> 'done' and s.sign_off_unproved is not null
			and s.sign_off_generation = i.generation`, project).Scan(&count); err != nil {
		return 0, fmt.Errorf("count the unproved sign-offs of %s: %w", project, err)
	}
	return count, nil
}

// OwnerTold is whom the owner-step of a step's run reached (MarkOwnerStepTold): the session the
// listener forwarded it to, and the launch generation of the owner's claim where that claim ran in
// that session when the outbox read it, 0 where it did not (the daemon's ownerToldMark). The zero
// OwnerTold reached nobody. Whether the owner's claim as it is ready now holds what the mark
// reached is the workflow's toldThisSession.
type OwnerTold struct {
	Launch  uint64
	Session string
}

// MarkOwnerStepTold records that the owner-step of the run step names reached told, for the
// publish the listener took (the daemon's ownerStepTold, which says what told names). It writes no
// end of that notice: the finish of its row writes that (MarkOwnerStepEnded). It writes only while
// that run is the place's open run, so a notice of a run that ended, or of a run a later start
// replaced, marks nothing. A published row is deleted, so this is the one record that a session
// holds the notice, which the owner's catch-up at a launch reads (workflow's claimReady,
// OwnerStepTold).
func (s *Postgres) MarkOwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep, told OwnerTold) error {
	if _, err := tx.Exec(ctx, `update step_starts set owner_told_launch = $6, owner_told_session = $7
		where issue = $1 and task = $2 and kind = $3 and place = $4 and starts = $5 and run = 'open'`,
		issue, step.Task, step.Kind, step.Place, step.Starts, int64(told.Launch), storetext.Text(told.Session)); err != nil {
		return fmt.Errorf("record the owner-step of %s %s/%s/%d told: %w", issue, step.Task, step.Kind, step.Place, err)
	}
	return nil
}

// MarkOwnerStepEnded records at as the moment the owner-step of the run step names ended: the
// outbox finished its row, told or not, and writes this in the transaction of that finish, where
// the finish's delete removed the row under the outbox's lease (the daemon's finishOwnerStep). It is
// bound to that run as MarkOwnerStepTold is: it writes only while the run is the place's open run
// at the count of starts step names, so the late end of a notice of an earlier run leaves the
// moment of the run open now as it is. The owner's silence runs from the latest of its last step,
// the run's start and this moment (IssueStepRun.NoticeEndedAt), so a notice that reached no turn
// opens a silence of its own.
func (s *Postgres) MarkOwnerStepEnded(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep, at time.Time) error {
	if _, err := tx.Exec(ctx, `update step_starts set owner_notice_ended_at = $6
		where issue = $1 and task = $2 and kind = $3 and place = $4 and starts = $5 and run = 'open'`,
		issue, step.Task, step.Kind, step.Place, step.Starts, at.UTC()); err != nil {
		return fmt.Errorf("record the end of the owner-step of %s %s/%s/%d: %w", issue, step.Task, step.Kind, step.Place, err)
	}
	return nil
}

// ForgetOwnerStepTold clears whom the owner-step of the run step names reached (MarkOwnerStepTold),
// bound to that run as that write is, and leaves the moment its notice ended as it is: the
// workflow's forgetOwnerTold, at a failure of the owner's claim, so the next launch is told again.
func (s *Postgres) ForgetOwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep) error {
	if _, err := tx.Exec(ctx, `update step_starts set owner_told_launch = 0, owner_told_session = ''
		where issue = $1 and task = $2 and kind = $3 and place = $4 and starts = $5 and run = 'open'`,
		issue, step.Task, step.Kind, step.Place, step.Starts); err != nil {
		return fmt.Errorf("forget whom the owner-step of %s %s/%s/%d reached: %w", issue, step.Task, step.Kind, step.Place, err)
	}
	return nil
}

// OwnerStepTold is whom the owner-step of the latest run of place on issue last reached
// (MarkOwnerStepTold): the zero OwnerTold where it reached nobody, or the place has no row.
func (s *Postgres) OwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (OwnerTold, error) {
	var launch int64
	var told OwnerTold
	err := tx.QueryRow(ctx, `select owner_told_launch, owner_told_session from step_starts
		where issue = $1 and task = $2 and kind = $3 and place = $4`, issue, place.Task, place.Kind, place.Place).Scan(&launch, &told.Session)
	if errors.Is(err, pgx.ErrNoRows) {
		return OwnerTold{}, nil
	}
	if err != nil {
		return OwnerTold{}, fmt.Errorf("read whom the owner-step of %s %s/%s/%d reached: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	told.Launch = uint64(launch)
	return told, nil
}

// StepEntry is one run of a step of an issue: the place it runs at and the count of starts of that
// place that began it (StepStart.Starts). The zero StepEntry is no run the record counts.
type StepEntry struct {
	Place  StepPlace
	Starts int64
}

// OpenStep is the run of a step of issue that has no end yet whose start wrote the latest moment,
// a run whose start wrote none coming after every one that wrote one. A start of the step the
// issue stands in is such a start: it first ends each run of the issue that is over (workflow's
// startStep), then writes the moment now. An issue can have several runs open at once, since the
// fact's settle ends each run when its own end rule holds (workflow's settleRuns): a run whose
// place no step of its walk holds stays open beside the issue's current run until a settle of the
// issue ends it (workflow's endOffWalk). A run the daemon's boot opened for a step that started
// under an earlier release (OpenUncountedStep) is open as any other, and is answered with the
// count its row holds: 0 where the place had no row. It is the zero StepEntry where no run is
// open. An architect's request about the step an issue stands in names the run its route read
// here, and the fact refuses it where another run stands under the fact lock (sign_off,
// request_backward_move).
func (s *Postgres) OpenStep(ctx context.Context, tx pgx.Tx, issue string) (StepEntry, error) {
	var entry StepEntry
	err := tx.QueryRow(ctx, `select task, kind, place, starts from step_starts where issue = $1 and run = 'open'
		order by started_at desc nulls last, task, kind, place limit 1`, issue).Scan(&entry.Place.Task, &entry.Place.Kind, &entry.Place.Place, &entry.Starts)
	if errors.Is(err, pgx.ErrNoRows) {
		return StepEntry{}, nil
	}
	if err != nil {
		return StepEntry{}, fmt.Errorf("read the open step of %s: %w", issue, err)
	}
	return entry, nil
}

// EndStepStart is the end of the step running at place on issue, in the transaction that writes
// that run's end. An open run it marks ended, and answers that start, marked, and true. It marks
// nothing otherwise, and answers false: the run's end was written already, since the settle of an
// earlier fact ended it. The update locks the row, so two transactions that end one run at one time
// end it once: the second finds no open run once the first commits.
func (s *Postgres) EndStepStart(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (StepStart, bool, error) {
	start, err := scanStepStart(tx.QueryRow(ctx, `update step_starts set run = 'ended'
		where issue = $1 and task = $2 and kind = $3 and place = $4 and run = 'open'
		returning starts, agent, started_at, run, start_totals`, issue, place.Task, place.Kind, place.Place))
	if errors.Is(err, pgx.ErrNoRows) {
		return StepStart{}, false, nil
	}
	if err != nil {
		return StepStart{}, false, fmt.Errorf("end the latest start of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	return start, true, nil
}

// OpenUncountedStep opens, at the daemon's boot, the run at place on issue that no start of this
// release counted, as a start opens a run: marked open at the count 0 for a place with no row, a
// step that started under the release before this one deployed, and at the count after the one its
// row holds for a row that reads RunUncounted, a step an earlier release started after a rollback,
// so the record of the run that row counted keeps its own id — with the write run gives at that count
// kept as a start keeps its own (keepStart): its agent, its moment and its identity. No start read
// the run's agent, so it keeps no start totals, and clears those of the run before. No owner-step
// of the run has reached anybody (OwnerStepTold). The run's end
// is then the end of an open run (EndStepStart), under the id of that count, and the next start of
// the place counts one more. It queues nothing. It answers false, and writes nothing, where the
// place's row is open or ended: a start of this release counted that run, or a boot before this
// one opened it.
func (s *Postgres) OpenUncountedStep(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, run func(starts int64) StepRecord) (bool, error) {
	var starts int64
	err := tx.QueryRow(ctx, `update step_starts set starts = starts + 1, run = 'open', start_totals = null, owner_told_launch = 0, owner_told_session = '',
		owner_notice_ended_at = null, sign_off_generation = null, sign_off_unproved = null
		where issue = $1 and task = $2 and kind = $3 and place = $4 and run = 'uncounted'
		returning starts`, issue, place.Task, place.Kind, place.Place).Scan(&starts)
	if errors.Is(err, pgx.ErrNoRows) {
		tag, err := tx.Exec(ctx, `insert into step_starts (issue, task, kind, place, starts, agent, run) values ($1, $2, $3, $4, 0, '', 'open')
			on conflict (issue, task, kind, place) do nothing`, issue, place.Task, place.Kind, place.Place)
		if err != nil {
			return false, fmt.Errorf("open the uncounted step of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
		}
		if tag.RowsAffected() == 0 {
			return false, nil
		}
	} else if err != nil {
		return false, fmt.Errorf("open the uncounted step of %s %s/%s/%d: %w", issue, place.Task, place.Kind, place.Place, err)
	}
	if err := keepStart(ctx, tx, issue, place, run(starts)); err != nil {
		return false, err
	}
	return true, nil
}

// scanStepStart reads one step_starts row's starts, agent, started_at, run and start_totals.
func scanStepStart(row pgx.Row) (StepStart, error) {
	var start StepStart
	var at *time.Time
	var totals []byte
	if err := row.Scan(&start.Starts, &start.Agent, &at, &start.Run, &totals); err != nil {
		return StepStart{}, err
	}
	if at != nil {
		start.StartedAt = at.UTC()
	}
	if totals != nil {
		start.StartTotals = new(StartTotals)
		if err := json.Unmarshal(totals, start.StartTotals); err != nil {
			return StepStart{}, fmt.Errorf("read the start totals: %w", err)
		}
	}
	return start, nil
}
