package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// wakeClaimSelect reads a claim of this daemon's project as a wake reads it. It is deliberately
// not claimSelect: a wake reads no delivery and no launch state, only who the claim is, the
// session it kept, the run it was serving, and its state with the source of a suspension, which
// together say whether a wake brings it back (supervise.Claim.Released).
const wakeClaimSelect = `select token, project, tree, issue, role, session, serving_generation, state, suspended_by
	from claims where project = $1`

// releasedClaimSelect reads the released claims among them: suspended with the source `released`
// (supervise.Claim.Released), which is the one state a wake acts on. Every other suspended claim
// is somebody else's to resume — an operator's, a close's — and a path that takes a released
// claim over (an operator's suspend, a linger) re-stamps its source, which takes it out of every
// read of it.
const releasedClaimSelect = wakeClaimSelect + ` and state = $2 and suspended_by = $3`

func scanWakeClaims(rows pgx.Rows) ([]supervise.Claim, error) {
	defer rows.Close()
	var out []supervise.Claim
	for rows.Next() {
		var c supervise.Claim
		var generation int64
		if err := rows.Scan(&c.Token, &c.Project, &c.Tree, &c.Issue, &c.Role, &c.Session, &generation, &c.State, &c.SuspendedBy); err != nil {
			return nil, err
		}
		if generation > 0 {
			c.ServingGeneration = uint64(generation)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ReleasedClaimsOf is every released claim of issue, in token order, which is the set a wake of
// the whole pod resumes.
func ReleasedClaimsOf(ctx context.Context, tx pgx.Tx, project, issue string) ([]supervise.Claim, error) {
	rows, err := tx.Query(ctx, releasedClaimSelect+` and issue = $4 order by token`,
		project, string(supervise.StateSuspended), string(supervise.SuspendedByReleased), issue)
	if err != nil {
		return nil, fmt.Errorf("read the released claims of %s: %w", issue, err)
	}
	claims, err := scanWakeClaims(rows)
	if err != nil {
		return nil, fmt.Errorf("read the released claims of %s: %w", issue, err)
	}
	return claims, nil
}

// ClaimByToken is the claim a listener's report names by the role token a message was published
// to, in whatever state it is, and whether this daemon's project holds one. The listener knows
// nothing of which daemon owns a token, so every daemon reads its own claims and the one that
// holds the claim is the one that acts. The report marks the claim whatever its state
// (MarkMessage), since its wake may wait in the pacing in any of them, and wakes it only where it
// is released.
func (p *PodRecords) ClaimByToken(ctx context.Context, tx pgx.Tx, token string) (supervise.Claim, bool, error) {
	return p.listenerClaim(ctx, tx, `and token = $2`, token, "role token")
}

// ClaimBySession is the claim that keeps session, the session a listener's report names a message
// was sent to, and whether this daemon's project holds one. A released claim keeps its session
// id, which is what lets a message addressed to that session find the pod that must come back
// for it.
func (p *PodRecords) ClaimBySession(ctx context.Context, tx pgx.Tx, session string) (supervise.Claim, bool, error) {
	return p.listenerClaim(ctx, tx, `and session = $2`, session, "session")
}

func (p *PodRecords) listenerClaim(ctx context.Context, tx pgx.Tx, where, value, what string) (supervise.Claim, bool, error) {
	if value == "" {
		return supervise.Claim{}, false, nil
	}
	rows, err := tx.Query(ctx, wakeClaimSelect+" "+where+` order by token limit 1`, p.project, value)
	if err != nil {
		return supervise.Claim{}, false, fmt.Errorf("read the claim of %s %s: %w", what, value, err)
	}
	claims, err := scanWakeClaims(rows)
	if err != nil {
		return supervise.Claim{}, false, fmt.Errorf("read the claim of %s %s: %w", what, value, err)
	}
	if len(claims) == 0 {
		return supervise.Claim{}, false, nil
	}
	return claims[0], true, nil
}

// MarkMessage is MarkClaimMessageTx, as the workflow reaches it for a listener's report.
func (p *PodRecords) MarkMessage(ctx context.Context, tx pgx.Tx, token claim.Token, at time.Time) (time.Time, error) {
	return MarkClaimMessageTx(ctx, tx, token, at)
}

// MarkClaimMessage is MarkClaimMessageTx in a transaction of its own: the write the outbox makes
// before it runs a start row whose wake carried a message.
func MarkClaimMessage(ctx context.Context, pool *Pool, token claim.Token, at time.Time) (time.Time, error) {
	var mark time.Time
	err := Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		mark, err = MarkClaimMessageTx(ctx, tx, token, at)
		return err
	})
	return mark, err
}

// MarkClaimMessageTx marks the claim token for an Envoy message that has waited since at
// (claims.message_mark_at, dispatch://INFRA-5682 R1), and answers the mark it wrote, or else the
// mark that stands once it has run, the zero time for neither. A mark stands while it is later
// than the claim's last turn start (supervise.Claim.MessageMarked), and of two that stand the
// earlier is kept, since it is the message that has waited longest and the first one Envoy drops.
// So at replaces a mark the role has worked past, and never an earlier one that stands. Where no
// mark stands, at is written even when the role has taken a turn since it, and the answer is then
// a mark that does not stand, which moves no wake (the machine moves one only for a mark that
// stands, Claim.MessageMarked).
//
// A retired claim takes no mark, and neither does a token of no claim. Nothing waits for a
// retired claim and nothing is coming, and its token's next run is another run's: a mark left on
// it would put that run's first wake in the message queue and call it late for a message Envoy
// dropped long before (PutClaim clears the mark a claim holds as it retires).
//
// It is the only write of the column but that clear. A machine writes the whole claim it holds in
// memory (PutClaim), so a mark written with the claim would be undone by the next write of a
// machine that read the claim before the mark was made.
func MarkClaimMessageTx(ctx context.Context, tx pgx.Tx, token claim.Token, at time.Time) (time.Time, error) {
	var mark *time.Time
	err := tx.QueryRow(ctx, `with marked as (
			update claims set message_mark_at = $2 where token = $1 and state <> $3 and (
				message_mark_at is null or message_mark_at <= last_turn_start or
				($2 < message_mark_at and (last_turn_start is null or $2 > last_turn_start)))
			returning message_mark_at)
		select message_mark_at from marked
		union all
		select message_mark_at from claims where token = $1 and state <> $3
			and message_mark_at > coalesce(last_turn_start, '-infinity') and not exists (select 1 from marked)`,
		string(token), at, string(supervise.StateRetired)).Scan(&mark)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("mark the message wake of %s: %w", token, err)
	}
	return orZero(mark), nil
}

// MarkClaimSignOff is markClaimSignOffTx in a transaction of its own: the write the outbox makes
// before it runs a start row that carries the mark of the owner's sign-off
// (record.SuperviseRequest.AfterSignOff).
func MarkClaimSignOff(ctx context.Context, pool *Pool, token claim.Token, row int64, at time.Time, entry int64) (supervise.SignOffMarked, error) {
	var mark supervise.SignOffMarked
	err := Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		mark, err = markClaimSignOffTx(ctx, tx, token, row, at, entry)
		return err
	})
	return mark, err
}

// markClaimSignOffTx marks the claim token for the merger's start that start row row, made at at,
// carries after the owner's sign-off of the merger's phase entry entry (claims.sign_off_mark_row,
// sign_off_mark_at, sign_off_mark_entry), and answers the mark the claim holds once it has run,
// whether or not it stands: the zero Row for none, and a row with the zero time for a mark that has
// ended. Only a row newer than the claim's marks it, so a retry of an older row never replaces the
// mark of a newer one, and a retry of the row whose mark ended never marks it again (PutClaim keeps
// that row). The machine reads whether the answer stands against the start rows it has run
// (supervise.Claim.SignOffMarked): its last start row can be ahead of the store's where its own
// write of that row is still owed.
//
// A retired claim takes the mark too, since the start that brings it back is the row the mark is
// of, and the outbox marks it before that start launches anything. A token of no claim takes none.
//
// A machine writes the whole claim it holds in memory (PutClaim), so a mark written with the claim
// would be undone by the next write of a machine that read the claim before the mark was made.
func markClaimSignOffTx(ctx context.Context, tx pgx.Tx, token claim.Token, row int64, at time.Time, entry int64) (supervise.SignOffMarked, error) {
	mark := supervise.SignOffMarked{Claim: token}
	var markAt *time.Time
	err := tx.QueryRow(ctx, `with marked as (
			update claims set sign_off_mark_row = $2, sign_off_mark_at = $3, sign_off_mark_entry = $4 where token = $1
				and (sign_off_mark_row is null or sign_off_mark_row < $2)
			returning sign_off_mark_row, sign_off_mark_at, sign_off_mark_entry)
		select coalesce(sign_off_mark_row, 0), sign_off_mark_at, coalesce(sign_off_mark_entry, 0) from marked
		union all
		select coalesce(sign_off_mark_row, 0), sign_off_mark_at, coalesce(sign_off_mark_entry, 0) from claims
			where token = $1 and not exists (select 1 from marked)`,
		string(token), row, at, entry).Scan(&mark.Row, &markAt, &mark.Entry)
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.SignOffMarked{}, nil
	}
	if err != nil {
		return supervise.SignOffMarked{}, fmt.Errorf("mark the sign-off wake of %s: %w", token, err)
	}
	mark.At = orZero(markAt)
	return mark, nil
}

// CloseOpenResumes closes every resume of issue no first turn has stamped: what the transaction
// that marks a release which suspends a role writes, so the role's next wake records a resume of
// its own rather than meeting the one left open by a pod that has come and gone. A release that
// suspends no role calls it not at all, since it is no wake's to end (ReleaseIdleIssue).
//
// Closing is its own column (closed_at), never a first turn: first_turn_at is the turn the daemon
// observed, which the release records serve as firstTurnAt and the plugin's statistics measure the
// wake's wait by, and a resume closed here is precisely one whose first turn the daemon never saw.
// Written at the transaction's own now(), as the release's mark is, so the close and the mark it
// belongs to carry one time.
func CloseOpenResumes(ctx context.Context, tx pgx.Tx, project, issue string) error {
	_, err := tx.Exec(ctx, `update pod_resumes set closed_at = now()
		where project = $1 and issue = $2 and first_turn_at is null and closed_at is null`, project, issue)
	if err != nil {
		return fmt.Errorf("close the open resumes of %s: %w", issue, err)
	}
	return nil
}

// CancelPodBackstops drops the open backstops of issue that role armed, and every open backstop
// of the issue when role is empty. A wake resumes one role, and it is that role's backstop alone
// that has nothing left to do: another role of the same pod may be waiting on a deploy run with
// nothing but its own backstop to bring it back, and a pod woken for one role may be held again
// before it ever reaches that other role's work.
func CancelPodBackstops(ctx context.Context, tx pgx.Tx, project, issue string, role claim.Role) error {
	_, err := tx.Exec(ctx, `delete from pod_wake_backstops
		where project = $1 and issue = $2 and not fired and ($3 = '' or role = $3)`,
		project, issue, string(role))
	if err != nil {
		return fmt.Errorf("cancel the backstops of %s: %w", issue, err)
	}
	return nil
}

// OwnsBackstop is whether token owns the one backstop of its role: it is the claim that works the
// role's step (record.WorkerClaim, the worker). A role's one backstop belongs to that worker, and
// the four places that act on a role's backstop each act on it alone — the daemon's release arm
// (armBackstop), the pause stop's arm (internal/daemon's projectPause.stopTx), the store's wake
// (TakePodWake) and the store's take-over (CancelPodBackstopsOf). A second claim of the role — the
// role's own claim beside a numbered agent on its step — owns no backstop of its own, so a wake, a
// take-over or a stop of that claim leaves the worker's backstop. This is the one statement of
// that rule; every backstop comment points here.
func OwnsBackstop(token, worker claim.Token) bool {
	return token == worker
}

// WorkerClaimReader reads the claim that works role's step of issue now, in tx: the reader the
// store's wake (PodRecords.TakePodWake) and take-over (CancelPodBackstopsOf) read the step's
// worker through, so each cancels a role's backstop for that worker alone (OwnsBackstop). The
// daemon's release arm (armBackstop), the pause stop's arm (internal/daemon's projectPause.stopTx)
// and the workflow's fire (podBackstopDue) hold a record handle of their own and read the worker
// through record.ReadWorkerClaim or record.WorkerClaim directly, not through this reader.
//
// Which backstop a wake, a take-over or a stop acts on is OwnsBackstop's one rule; the close of an
// issue or of its tree names no claim and drops every backstop of the pod.
//
// The store reads no phases rule itself (IdleRecords says why record it cannot); its one
// implementation is record.ReadWorkerClaim, which the daemon hands in (ReadWorkerClaimWith). Until
// it is, a role's worker reads as its own claim (claim.NewToken), the worker of a role whose step
// no phases row names, so a store a test builds by hand reads every role's worker as its own claim.
type WorkerClaimReader func(ctx context.Context, tx pgx.Tx, project, issue string, role claim.Role) (claim.Token, error)

// ReadWorkerClaimWith hands the backstop's cancel and arm the reader of a role's step worker
// (WorkerClaimReader). The daemon calls it where it wires the backstop (internal/daemon's
// attachIdleRelease). Until it is called a role's worker reads as its own claim, as on a store a
// test builds by hand.
func (s *Store) ReadWorkerClaimWith(read WorkerClaimReader) {
	s.workerClaim.Store(&read)
}

// workerClaimTx is the claim that works issue's role step now, read in tx by the reader the daemon
// handed in (WorkerClaimReader), or the role's own token (claim.NewToken) when none was handed in.
func (s *Store) workerClaimTx(ctx context.Context, tx pgx.Tx, project, issue string, role claim.Role) (claim.Token, error) {
	if read := s.workerClaim.Load(); read != nil {
		return (*read)(ctx, tx, project, issue, role)
	}
	return claim.NewToken(project, issue, role)
}

// CancelPodBackstopsOf cancels, in a transaction of its own, the backstop of the role whose step
// the claim token works, and every open backstop of the issue when token is empty (the whole
// released pod), for a caller outside one. Which backstop a take-over drops is OwnsBackstop's
// one rule, read here per open backstop: a take-over of the step's worker drops that role's
// backstop, a take-over of a second claim of the role or of another role leaves it, and a close
// that names no claim drops them all. Dropping the backstop is the whole of what taking a released
// claim over leaves to do, since a wake's own record is the resume the index holds (TakePodWake).
func (s *Store) CancelPodBackstopsOf(ctx context.Context, project, issue string, token claim.Token) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		if token == "" {
			return CancelPodBackstops(ctx, tx, project, issue, "")
		}
		roles, err := openBackstopRoles(ctx, tx, project, issue)
		if err != nil {
			return err
		}
		for _, role := range roles {
			worker, err := s.workerClaimTx(ctx, tx, project, issue, role)
			if err != nil {
				return err
			}
			if OwnsBackstop(token, worker) {
				return CancelPodBackstops(ctx, tx, project, issue, role)
			}
		}
		return nil
	})
}

// openBackstopRoles is the role of each open backstop of issue (pod_wake_backstops, `not fired`):
// the roles CancelPodBackstopsOf reads the worker of to find the one whose step its token works.
func openBackstopRoles(ctx context.Context, tx pgx.Tx, project, issue string) ([]claim.Role, error) {
	rows, err := tx.Query(ctx, `select role from pod_wake_backstops where project = $1 and issue = $2 and not fired`, project, issue)
	if err != nil {
		return nil, fmt.Errorf("read the open backstops of %s: %w", issue, err)
	}
	defer rows.Close()
	var roles []claim.Role
	for rows.Next() {
		var role string
		if err := rows.Scan(&role); err != nil {
			return nil, err
		}
		roles = append(roles, claim.Role(role))
	}
	return roles, rows.Err()
}

// ReleasedClaimsIn is every released claim of issue, in a transaction of its own: what the
// release's own arming of backstops reads, and what a caller outside a fact transaction asks.
func (s *Store) ReleasedClaimsIn(ctx context.Context, project, issue string) ([]supervise.Claim, error) {
	var claims []supervise.Claim
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		claims, err = ReleasedClaimsOf(ctx, tx, project, issue)
		return err
	})
	return claims, err
}

// ClaimRoleState is one claim of an issue as a log line names it: the role, and the state the
// record holds that role's claim in. It is the claim's state alone and never the whole claim,
// because the one reader of it logs what a pod's roles were doing when the pod went, and a
// reader of that line needs no session, no locator and no budget to understand it.
type ClaimRoleState struct {
	Role  claim.Role
	State supervise.ClaimState
}

// ClaimStates is every claim of one issue, in role order, in the one shape a log line renders:
// `architect=retired implementer=failed`. The release of a pod no role can use logs it beside
// the issue and the Sandbox it deleted (outbox.releaseIssue), since the whole case for that
// release is that every one of those claims is failed, retired or suspended, and the line is
// what lets a reader of the daemon's log check that for themselves.
type ClaimStates []ClaimRoleState

// String is the states as that line renders them, one `role=state` per claim, space separated.
func (c ClaimStates) String() string {
	states := make([]string, 0, len(c))
	for _, s := range c {
		states = append(states, string(s.Role)+"="+string(s.State))
	}
	return strings.Join(states, " ")
}

// MarshalText is String for a handler that encodes an attribute rather than formatting it:
// slog's text handler reads a TextMarshaler and its JSON handler marshals the value, and
// encoding/json writes a TextMarshaler as its text, so the line reads the same under either and
// a deployment that ships JSON logs gets one field rather than an array of objects.
func (c ClaimStates) MarshalText() ([]byte, error) { return []byte(c.String()), nil }

// ClaimStatesIn is the state of every claim of issue, in role order, whatever state it is in:
// what the teardown of a release that suspends no role reads before it deletes the pod
// (outbox.releaseIssue). It is ReleasedClaimsIn's neighbour and not its sibling — that read
// answers the released claims a wake resumes, and this one answers every claim, since a release
// whose whole case is that no claim of the issue can take a turn must say so claim by claim.
//
// One statement reads it in a read-only transaction of its own: there is nothing here for a wider
// transaction to make consistent, and the read is of a pod the release is about to delete anyway.
func (s *Store) ClaimStatesIn(ctx context.Context, project, issue string) (ClaimStates, error) {
	var states ClaimStates
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `select role, state from claims
			where project = $1 and issue = $2 order by role`, project, issue)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var role, state string
			if err := rows.Scan(&role, &state); err != nil {
				return err
			}
			states = append(states, ClaimRoleState{Role: claim.Role(role), State: supervise.ClaimState(state)})
		}
		return rows.Err()
	})
	if err != nil {
		return nil, fmt.Errorf("read the claim states of %s: %w", issue, err)
	}
	return states, nil
}

// PodWakeBackstop is one armed backstop: the phase worker it wakes, when it was armed and when it
// comes due. ArmedAt is the instant the release that armed it computed DueAt from
// (internal/daemon's armBackstops). The backstop of an issue the daemon records as waiting on
// another issue is measured from it in place of DueAt (workflow.WaitSilenceBound).
type PodWakeBackstop struct {
	ID      int64
	Project string
	Issue   string
	Role    claim.Role
	Release int64
	ArmedAt time.Time
	DueAt   time.Time
}

// ArmPodBackstop arms the backstop of issue's role at due, over the release release names. A role
// that already has an open backstop keeps the one it has, so a release retried after a failure
// arms one backstop and not two. A backstop with no arm time is refused as one with no due time
// is, so no caller writes the year 1 by leaving it out.
func (s *Store) ArmPodBackstop(ctx context.Context, b PodWakeBackstop) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		return armPodBackstop(ctx, tx, b)
	})
}

// ArmPodBackstopTx is ArmPodBackstop inside a caller's transaction: the stop a project's pause
// makes of an open phase's worker arms that worker's backstop in the transaction that writes the
// stop (decision 6 of dispatch://INFRA-3759), so a committed stop has its backstop and a
// rolled-back one has none. It cancels no other backstop of the issue.
func ArmPodBackstopTx(ctx context.Context, tx pgx.Tx, b PodWakeBackstop) error {
	return armPodBackstop(ctx, tx, b)
}

func armPodBackstop(ctx context.Context, tx pgx.Tx, b PodWakeBackstop) error {
	// The store's own refusal, of the type the claim write of a pause's stop reads as refused
	// (supervise.RulePauseStop): that stop arms its backstop here (RecordPauseStopTx).
	if b.Project == "" || b.Issue == "" || b.Role == "" || b.ArmedAt.IsZero() || b.DueAt.IsZero() {
		return refusedRow(supervise.RulePauseStop, "a pod wake backstop needs its project, issue, role, arm time and due time")
	}
	_, err := tx.Exec(ctx, `insert into pod_wake_backstops (project, issue, role, release_id, armed_at, due_at)
		values ($1, $2, $3, $4, $5, $6) on conflict do nothing`,
		b.Project, b.Issue, string(b.Role), b.Release, b.ArmedAt, b.DueAt)
	if err != nil {
		return fmt.Errorf("arm the backstop of %s's %s: %w", b.Issue, b.Role, err)
	}
	return nil
}

// DuePodBackstops are project's open backstops due at or before now, oldest first: the ones this
// pass fires. One that came due while the daemon was down is in this read at the next pass after
// the daemon starts, which is what makes the backstop a stored row rather than a timer. Each
// carries its arm time, which the pass reads for a row of an issue the daemon records as waiting
// on another issue (internal/daemon's fireDueBackstops).
func (s *Store) DuePodBackstops(ctx context.Context, project string, now time.Time) ([]PodWakeBackstop, error) {
	return ReadOnly(ctx, s.pool, "read the due backstops of "+project, func(ctx context.Context, tx pgx.Tx) ([]PodWakeBackstop, error) {
		return duePodBackstops(ctx, tx, project, now)
	})
}

func duePodBackstops(ctx context.Context, tx pgx.Tx, project string, now time.Time) ([]PodWakeBackstop, error) {
	rows, err := tx.Query(ctx, `select id, project, issue, role, release_id, armed_at, due_at
		from pod_wake_backstops where project = $1 and not fired and due_at <= $2 order by due_at, id`,
		project, now)
	if err != nil {
		return nil, fmt.Errorf("read the due backstops of %s: %w", project, err)
	}
	defer rows.Close()
	var out []PodWakeBackstop
	for rows.Next() {
		var b PodWakeBackstop
		var role string
		if err := rows.Scan(&b.ID, &b.Project, &b.Issue, &role, &b.Release, &b.ArmedAt, &b.DueAt); err != nil {
			return nil, fmt.Errorf("read the due backstops of %s: %w", project, err)
		}
		b.Role = claim.Role(role)
		out = append(out, b)
	}
	return out, rows.Err()
}

// ReleasedOwnersWithNoBackstop is each issue of project that stands in accepting whose own
// architect's claim, the owner of its acceptance, an idle release released and that holds no
// open backstop of that architect, in key order: an owner the release before this one released
// with no backstop, since that release armed none for an architect. The first wake tick after the
// boot arms one for each (internal/daemon's armMissedOwnerBackstops), so its fire tells the owner
// its acceptance where it is silent (workflow's ownerBackstopFired).
func (s *Store) ReleasedOwnersWithNoBackstop(ctx context.Context, project string) ([]string, error) {
	return ReadOnly(ctx, s.pool, "read the released owners with no backstop of "+project, func(ctx context.Context, tx pgx.Tx) ([]string, error) {
		rows, err := tx.Query(ctx, `select c.issue from claims c join issues i on i.key = c.issue
			where c.project = $1 and c.role = $2 and c.state = $3 and c.suspended_by = $4 and i.phase = $5
			and not exists (select 1 from pod_wake_backstops b where b.project = $1 and b.issue = c.issue and b.role = $2 and not b.fired)
			order by c.issue`, project, string(claim.RoleArchitect), string(supervise.StateSuspended), string(supervise.SuspendedByReleased),
			string(phase.Accepting))
		if err != nil {
			return nil, fmt.Errorf("read the released owners with no backstop of %s: %w", project, err)
		}
		defer rows.Close()
		var issues []string
		for rows.Next() {
			var issue string
			if err := rows.Scan(&issue); err != nil {
				return nil, fmt.Errorf("read the released owners with no backstop of %s: %w", project, err)
			}
			issues = append(issues, issue)
		}
		return issues, rows.Err()
	})
}

// IssuesReleasedForWait is the set of those of keys whose issue the daemon records as waiting on
// another issue: the mark admission writes when it takes a started issue's admission slot back
// for that wait, and clears when it gives the issue a slot again (issues.released_for_wait_at,
// record.Store.ReleaseSlotForWait and ClearReleasedForWait). keys are Dispatch issue keys, the
// issues table's primary key, which is unique across projects: so the read names no project, and
// the primary key's index serves it however many issues the table holds. No keys make no query.
//
// Two passes read it, once each, for the issues they judge: the silence sweep passes the issues of
// its silent claims (internal/daemon's tellSilentPhaseWorkers) and the wake tick the issues of its
// due rows (fireDueBackstops). Each passes over a quiet worker or a backstop of such an issue
// inside workflow.WaitSilenceBound, so a worker that waits costs neither pass a fact transaction a
// minute. The handlers stay the rule: each reads the mark again inside its fact's own transaction,
// the silence handler through workflow.SilenceBound and the backstop handler in workflow's
// backstopWaits.
func (s *Store) IssuesReleasedForWait(ctx context.Context, keys []string) (map[string]bool, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	return ReadOnly(ctx, s.pool, fmt.Sprintf("read which of %d issues wait on another issue", len(keys)), func(ctx context.Context, tx pgx.Tx) (map[string]bool, error) {
		return issuesReleasedForWait(ctx, tx, keys)
	})
}

func issuesReleasedForWait(ctx context.Context, tx pgx.Tx, keys []string) (map[string]bool, error) {
	rows, err := tx.Query(ctx, `select key from issues where key = any($1) and released_for_wait_at is not null`, keys)
	if err != nil {
		return nil, fmt.Errorf("read which of %d issues wait on another issue: %w", len(keys), err)
	}
	defer rows.Close()
	waiting := map[string]bool{}
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, fmt.Errorf("read which of %d issues wait on another issue: %w", len(keys), err)
		}
		waiting[key] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read which of %d issues wait on another issue: %w", len(keys), err)
	}
	return waiting, nil
}

// RecordPodWakeTx is RecordPodWake inside a caller's transaction: a wake decided by an intake
// fact records itself with the outbox row that brings the pod back, so a committed wake is a
// recorded wake and a rolled-back one is neither. It writes the same pod_resumes row.
//
// The insert is the whole of taking a wake. A claim has at most one resume no first turn has
// stamped and nothing has closed (pod_resumes_one_open_per_claim), so a second wake of a claim
// whose pod is already coming back for it conflicts and writes nothing, and `taken` is false: the
// index decides it inside the transaction, where a read could be overtaken between its answer and
// the insert. Another claim of the same role takes a wake of its own: two claims of one issue can
// hold one role (record.WorkerClaim), and each is a claim of its own to bring back. The
// caller's transaction is what makes that atomic, so the workflow's four wakes and the outbox's
// delivery wake are held to it alike.
//
// The row's stuck clock starts at the wake's own moment (clock_at); a reservation of its launch
// or a resume of the project moves it later (SetResumeClock, SetProjectResumeClocksTx). res.Pause
// is the pause that holds the wake, 0 for none; a held wake pairs with no release
// (pod_resumes_held_wake_pairs_with_no_release), so its caller passes release 0.
func RecordPodWakeTx(ctx context.Context, tx pgx.Tx, res PodResume) (id int64, taken bool, err error) {
	// The store's own refusals, of the type the claim write of a pause's stop reads as refused
	// (supervise.RulePauseStop): that stop takes its owed launch's wake here (PodRecords.TakePodWake).
	if res.Project == "" || res.Issue == "" || res.Claim == "" || res.Kind == "" {
		return 0, false, refusedRow(supervise.RulePauseStop, "a pod resume record needs its project, issue, claim and wake kind")
	}
	if res.Pause < 0 || (res.Pause > 0 && res.Release != 0) {
		return 0, false, refusedRow(supervise.RulePauseStop, "a wake held by pause %d of %s pairs with release 0, not %d", res.Pause, res.Issue, res.Release)
	}
	// The release the wake was taken after, of whatever kind, which is what the heal of a stuck
	// resume compares against (newestPodRelease, ClosePodGoneResume). It is read here, in the
	// take's own transaction, so the row answers the heal's question with the reading the heal
	// makes, and the two cannot drift. It is not res.Release, the release this wake ends, which
	// is read with the roles filter the woken share rests on (LatestPodRelease).
	seen, err := newestPodRelease(ctx, tx, res.Project, res.Issue)
	if err != nil {
		return 0, false, err
	}
	err = tx.QueryRow(ctx, `insert into pod_resumes (release_id, project, issue, role, claim, kind, at, seen_release, clock_at, pause_id)
		values ($1, $2, $3, $4, $9, $5, $6, $7, $6, nullif($8::bigint, 0))
		on conflict do nothing returning id`,
		res.Release, res.Project, res.Issue, res.Role, res.Kind, res.At, seen, res.Pause, res.Claim).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("record the wake of %s: %w", res.Issue, err)
	}
	return id, true, nil
}

// newestPodRelease is the newest recorded release of issue of whatever kind, or 0 when the issue
// has none. It is the one reading of "a release of this issue's pod was recorded": a wake records
// it as the release it was taken after (RecordPodWakeTx), and the heal asks whether a release has
// been recorded since (ClosePodGoneResume), so the writer and the healer read the same thing.
//
// It reads pod_releases alone. A release whose teardown gave up on its record took the pod too,
// and writes a pod_release_give_ups row in place of the record. No resume holds the id of that
// row, so the heal compares the row's time with the resume's own (ClosePodGoneResume), as the two
// reads of a pause's stop compare it with the stop's end (podReleaseEnded).
//
// It counts a release that suspended no role, where LatestPodRelease below passes over one. The
// two answer different questions: this one is whether a recorded release took the pod away, and
// every release takes the pod away, while that one is which release a wake ends, which a release
// that woke nobody never is.
func newestPodRelease(ctx context.Context, tx pgx.Tx, project, issue string) (int64, error) {
	var id int64
	if err := tx.QueryRow(ctx, `select coalesce(max(id), 0) from pod_releases
		where project = $1 and issue = $2`, project, issue).Scan(&id); err != nil {
		return 0, fmt.Errorf("read the newest release of %s: %w", issue, err)
	}
	return id, nil
}

// LatestPodRelease is the newest release of issue that suspended a role, or 0 when none is: the
// release a wake of that pod ends, which is what pairs a resume with the release it measures.
//
// A release that suspended no role is passed over, whichever rule wrote it, and the filter on a
// roles column that is not empty is what says so. Two releases record their roles empty: every
// release of a pod no claim of the issue can use (workflow.UnownedPodRelease), which changes no
// claim and saves no bundle, and the rare idle release whose every role stop found a claim that
// had failed or retired since the mark, which suspends nobody and so records nobody
// (pod_releases.roles, written from the set ReleaseSuspendedClaim accumulated). Neither comes
// back on a wake — the first's pod comes back at the next start of a claim of the issue, and
// the second suspended no claim for a wake to resume — so no wake ends either, and a wake that
// paired with one would leave the release it really ends with no woken moment of its own: the
// pod hours of that release would run from its own moment to every later read, for ever, and
// the woken share would count it as a release nothing ever woke. The claim a wake is for was
// suspended by the release it pairs with, and that release named a role. So the filter is of
// what a release did and never of which rule wrote it: narrowing it to the second rule would
// pair a wake with an idle release that ended nothing.
func LatestPodRelease(ctx context.Context, tx pgx.Tx, project, issue string) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, `select id from pod_releases where project = $1 and issue = $2
		and roles <> '' order by id desc limit 1`, project, issue).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read the newest release of %s: %w", issue, err)
	}
	return id, nil
}

// OpenPodResume is the newest wake with no first turn yet that names token, whatever role the
// claim held when its wake took it, the project pause that held it (pod_resumes.pause_id, 0 for a
// wake no pause held), and whether there is one: the resume a pod-ready or first-turn observation
// stamps. The agent of a key takes the role of each step it works, so its role can change between
// its wake and its first turn, and the resume stays its own. It is read rather than remembered so
// a daemon that restarted between the wake and the first turn still stamps it. The delivery
// wake's take reads the same resume in its own transaction (openPodResume, TakeDeliveryWake), and
// answers its pause where that resume refuses the take (DeliveryWake.OpenResumePause).
func (s *Store) OpenPodResume(ctx context.Context, project, issue string, token claim.Token) (id, pause int64, found bool, err error) {
	err = TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		id, pause, found, err = openPodResume(ctx, tx, project, issue, token)
		return err
	})
	return id, pause, found, err
}

// openPodResume is OpenPodResume inside a transaction: OpenPodResume's own; the delivery wake's
// (TakeDeliveryWake), which reads by it whether the claim has an open resume before it reads a
// queued start, and the pause of the resume that refused its take; and the transaction of a
// cancel of a release made while the project is paused, which reads by it whether a wake already
// owes a claim the release stopped its launch (stopReleasedForPause). Two claims can hold one
// role (record.WorkerClaim), and the wake brought back one of them, so the resume is read for the claim
// (pod_resumes.claim).
func openPodResume(ctx context.Context, tx pgx.Tx, project, issue string, token claim.Token) (id, pause int64, found bool, err error) {
	err = tx.QueryRow(ctx, `select id, coalesce(pause_id, 0) from pod_resumes
		where project = $1 and issue = $2 and claim = $3 and first_turn_at is null and closed_at is null
		order by id desc limit 1`, project, issue, string(token)).Scan(&id, &pause)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, fmt.Errorf("read the open resume of %s's claim %s: %w", issue, token, err)
	}
	return id, pause, true, nil
}

// CloseRoleOpenResumeTx closes, at at, the open resume that names token, whatever role the claim
// held at its wake — the one no first turn has stamped and nothing has closed — and answers
// whether one was open: the stop transaction of a pause closes it, since the claim it
// waited for has stopped again before it took a turn. Another claim of the role (record.WorkerClaim) keeps its resume.
// project is the project token, as pod_resumes holds it.
func CloseRoleOpenResumeTx(ctx context.Context, tx pgx.Tx, project, issue string, token claim.Token, at time.Time) (bool, error) {
	tag, err := tx.Exec(ctx, `update pod_resumes set closed_at = $4
		where project = $1 and issue = $2 and claim = $3 and first_turn_at is null and closed_at is null`,
		project, issue, string(token), at)
	if err != nil {
		return false, fmt.Errorf("close the open resume of %s's claim %s: %w", issue, token, err)
	}
	return tag.RowsAffected() > 0, nil
}

// SetResumeClock moves the stuck clock (pod_resumes.clock_at) of the open resume that names
// token, whatever role the claim held at its wake, to at, the moment that claim's launch stopped
// waiting for the wake pacing, and starts a clock that wait had stopped
// (pod_resumes.queued, SetResumeQueued). It answers whether the claim had an open resume. Two
// claims can hold one role (record.WorkerClaim), and the let-out is one claim's, so another claim's resume keeps its
// clock. It never moves a clock backwards (greatest): a clock a resume of the project already
// moved stays. project is the project token, as pod_resumes holds it.
func (s *Store) SetResumeClock(ctx context.Context, project, issue string, token claim.Token, at time.Time) (bool, error) {
	var changed bool
	err := Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `update pod_resumes set clock_at = greatest(clock_at, $4), queued = false
			where project = $1 and issue = $2 and claim = $3 and first_turn_at is null and closed_at is null`,
			project, issue, string(token), at)
		if err != nil {
			return fmt.Errorf("set the stuck clock of %s's claim %s: %w", issue, token, err)
		}
		changed = tag.RowsAffected() > 0
		return nil
	})
	return changed, err
}

// SetResumeQueued stops the stuck clock of the open resume that names token, whatever role the
// claim held at its wake (pod_resumes.queued): that claim's launch has begun to wait in the wake
// pacing's queue, where it has no moment until the pacer lets it out, so there is none to move the
// clock to. Two claims can hold one role (record.WorkerClaim), and the wait is one claim's,
// so another claim's resume keeps its clock running. The stuck warning and the stranded report
// pass over a resume whose clock is stopped (podResumesWithoutAFirstTurn), and the end of the wait
// starts it again (SetResumeClock). project is the project token, as pod_resumes holds it.
func (s *Store) SetResumeQueued(ctx context.Context, project, issue string, token claim.Token) error {
	return Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `update pod_resumes set queued = true
			where project = $1 and issue = $2 and claim = $3 and first_turn_at is null and closed_at is null and not queued`,
			project, issue, string(token))
		if err != nil {
			return fmt.Errorf("stop the stuck clock of %s's claim %s: %w", issue, token, err)
		}
		return nil
	})
}

// StartQueuedResumeClocks starts every stuck clock of project that a wait in the wake pacing's
// queue had stopped (pod_resumes.queued), at at and never backwards, and answers how many it
// started. It is the boot's: the queue is the daemon's memory, so the launches the previous daemon
// left waiting in it wait in none now, and a clock nothing starts again would keep its resume out
// of the stuck warning and the stranded report for good. project is the project token, as
// pod_resumes holds it.
func (s *Store) StartQueuedResumeClocks(ctx context.Context, project string, at time.Time) (int64, error) {
	var started int64
	err := Transact(ctx, s.pool, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `update pod_resumes set clock_at = greatest(clock_at, $2), queued = false
			where project = $1 and queued`, project, at)
		if err != nil {
			return fmt.Errorf("start the stopped stuck clocks of %s: %w", project, err)
		}
		started = tag.RowsAffected()
		return nil
	})
	return started, err
}

// SetProjectResumeClocksTx moves the stuck clock of every open resume of project to at, the
// resume's moment (decision 14), never backwards (greatest), and answers how many resumes are
// open. A wake that waited out the pause is no wake that is stuck. Only the resume's own
// transaction (Resume) sets every clock of a project at once, so it has no form on the pool.
// project is the project token, as pod_resumes holds it.
func SetProjectResumeClocksTx(ctx context.Context, tx pgx.Tx, project string, at time.Time) (int64, error) {
	tag, err := tx.Exec(ctx, `update pod_resumes set clock_at = greatest(clock_at, $2)
		where project = $1 and first_turn_at is null and closed_at is null`, project, at)
	if err != nil {
		return 0, fmt.Errorf("set the stuck clocks of %s's open resumes: %w", project, err)
	}
	return tag.RowsAffected(), nil
}

// ListenerReadyAt is when the Envoy listener last reported itself ready for project, and whether
// it ever has. A daemon that has read no report releases nothing.
func (s *Store) ListenerReadyAt(ctx context.Context, project string) (time.Time, bool, error) {
	var at time.Time
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select ready_at from listener_reports where project = $1`, project).Scan(&at)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read the listener's report for %s: %w", project, err)
	}
	return at.UTC(), true, nil
}

// ListenerLive is R7's verdict for the idle rule: whether the Envoy listener has reported itself
// ready for project within window of now. It answers the report's time and whether there was one
// too, so a caller can say in its log which of the three it is — never reported, reported too
// long ago, or live.
//
// A daemon with no fresh report releases nothing. Without a positive signal "the listener sends
// no reports" and "the listener has nothing to report" are the same silence, and a pod released
// into that silence would not come back for a role message or an agent message, because only the
// listener sees either.
func (s *Store) ListenerLive(ctx context.Context, project string, now time.Time, window time.Duration) (bool, time.Time, bool, error) {
	at, found, err := s.ListenerReadyAt(ctx, project)
	if err != nil || !found {
		return false, at, found, err
	}
	return now.UTC().Sub(at) <= window, at, true, nil
}

// PodResumeReadyAt is when resume id's replacement pod was observed ready, zero while nothing
// has observed it. The stuck warning reads it to name the step the resume waits on: the pod, or
// the woken role's first turn.
func (s *Store) PodResumeReadyAt(ctx context.Context, id int64) (time.Time, error) {
	var at *time.Time
	err := TransactWith(ctx, s.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		return tx.QueryRow(ctx, `select pod_ready_at from pod_resumes where id = $1`, id).Scan(&at)
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil
	}
	if err != nil {
		return time.Time{}, fmt.Errorf("read the pod-ready stamp of resume %d: %w", id, err)
	}
	if at == nil {
		return time.Time{}, nil
	}
	return at.UTC(), nil
}

// PodRecords is the pod tables of one project as a caller outside the store reads and writes
// them: the listener's liveness report, the claims a release left released, the wake that brings
// one back and the backstop a wake fires. It derives the project token the claim-keyed tables
// hold (claim.ProjectToken) once, from the project key its caller already has, so no caller
// carries a second spelling of the project — which is what the workflow engine's own copy of it
// was for, and what filed the listener's report under a project the daemon never read.
//
// The workflow takes it as an interface (workflow.Pods), so nothing of the engine reaches
// Postgres directly.
type PodRecords struct {
	store   *Store
	project string
}

// PodRecordsOf is project's pod tables, refusing a project key that is no project
// (claim.ProjectToken).
func (s *Store) PodRecordsOf(project string) (*PodRecords, error) {
	token, err := claim.ProjectToken(project)
	if err != nil {
		return nil, fmt.Errorf("read the pod records of %s: %w", project, err)
	}
	return &PodRecords{store: s, project: token}, nil
}

// RecordListenerReady stamps when the Envoy listener last said it is alive and reporting, which
// is the whole of R7's gate: the daemon releases no pod while that stamp is older than the
// freshness window.
func (p *PodRecords) RecordListenerReady(ctx context.Context, tx pgx.Tx, at time.Time) error {
	_, err := tx.Exec(ctx, `insert into listener_reports (project, ready_at) values ($1, $2)
		on conflict (project) do update set ready_at = greatest(listener_reports.ready_at, excluded.ready_at)`,
		p.project, at)
	if err != nil {
		return fmt.Errorf("record the listener's report for %s: %w", p.project, err)
	}
	return nil
}

// ReleasedClaimOfToken is the released claim of issue whose token is token, and whether there is
// one. The backstop fire reads the released claim of the role's step worker by its token
// (OwnsBackstop, the one rule of whose backstop it is; workflow's podBackstopDue), since a
// second claim of the role, which the released set holds too, is no backstop's to wake.
func (p *PodRecords) ReleasedClaimOfToken(ctx context.Context, tx pgx.Tx, issue string, token claim.Token) (supervise.Claim, bool, error) {
	claims, err := ReleasedClaimsOf(ctx, tx, p.project, issue)
	if err != nil {
		return supervise.Claim{}, false, err
	}
	for _, c := range claims {
		if c.Token == token {
			return c, true, nil
		}
	}
	return supervise.Claim{}, false, nil
}

// ClaimInReleaseBySession is the live claim that holds session while a release of its issue's pod
// has not ended, when that release was marked, and whether this daemon's project holds one. A
// release stops a role's process before it records the claim as released, so a wake report that
// comes in that gap finds this claim and no released one. Workflow's listenerWake reads this
// first, and the claim of that session in any state (ClaimBySession) only when this finds none.
func (p *PodRecords) ClaimInReleaseBySession(ctx context.Context, tx pgx.Tx, session string) (supervise.Claim, time.Time, bool, error) {
	return claimInRelease(ctx, tx, `c.session = $2`, p.project, session, "session")
}

// ClaimInReleaseByToken is ClaimInReleaseBySession for the claim whose token is token: the role
// token a role message was published to.
func (p *PodRecords) ClaimInReleaseByToken(ctx context.Context, tx pgx.Tx, token string) (supervise.Claim, time.Time, bool, error) {
	return claimInRelease(ctx, tx, `c.token = $2`, p.project, token, "role token")
}

// claimInRelease is the one claim of project that where selects, in a live state, whose issue's
// release mark stands in issue_releases, with the mark's marked_at, and whether there is one. A
// claim that is suspended, failed or retired is no release's to hold back: a released claim is a
// wake's to take, and a claim another source suspended is that source's.
func claimInRelease(ctx context.Context, tx pgx.Tx, where, project, value, what string) (supervise.Claim, time.Time, bool, error) {
	if value == "" {
		return supervise.Claim{}, time.Time{}, false, nil
	}
	var c supervise.Claim
	var generation int64
	var marked time.Time
	err := tx.QueryRow(ctx, `select c.token, c.project, c.tree, c.issue, c.role, c.session, c.serving_generation, c.state, r.marked_at
		from claims c join issue_releases r on r.project = c.project and r.issue = c.issue
		where c.project = $1 and c.state not in ('suspended', 'failed', 'retired') and `+where+`
		order by c.token limit 1`, project, value).Scan(
		&c.Token, &c.Project, &c.Tree, &c.Issue, &c.Role, &c.Session, &generation, &c.State, &marked)
	if errors.Is(err, pgx.ErrNoRows) {
		return supervise.Claim{}, time.Time{}, false, nil
	}
	if err != nil {
		return supervise.Claim{}, time.Time{}, false, fmt.Errorf("read the claim of %s %s in a release: %w", what, value, err)
	}
	if generation > 0 {
		c.ServingGeneration = uint64(generation)
	}
	return c, marked, true, nil
}

// FirePodBackstop marks backstop id fired and answers whether this call was the one that fired
// it, so a backstop read by two passes wakes its pod once.
func (p *PodRecords) FirePodBackstop(ctx context.Context, tx pgx.Tx, id int64) (bool, error) {
	tag, err := tx.Exec(ctx, `update pod_wake_backstops set fired = true where id = $1 and not fired`, id)
	if err != nil {
		return false, fmt.Errorf("fire backstop %d: %w", id, err)
	}
	return tag.RowsAffected() > 0, nil
}

// PodBackstopArmedAt is when open backstop id was armed (pod_wake_backstops.armed_at), and
// whether such a row is open: one fired, or cancelled by a wake or a take-over, answers false.
// The backstop's handler reads it inside its fact's transaction, before FirePodBackstop, for an
// issue the daemon records as waiting on another issue, whose backstop wakes its pod only
// workflow.WaitSilenceBound after it was armed (workflow's podBackstopDue).
func (p *PodRecords) PodBackstopArmedAt(ctx context.Context, tx pgx.Tx, id int64) (time.Time, bool, error) {
	var at time.Time
	err := tx.QueryRow(ctx, `select armed_at from pod_wake_backstops where id = $1 and not fired`, id).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("read the arm time of backstop %d: %w", id, err)
	}
	return at.UTC(), true, nil
}

// CancelPodBackstops drops every open backstop of issue inside the caller's transaction: a
// parent that moves into awaiting_children has no phase for a backstop to wake any role of it
// into, so the move cancels every backstop a release armed before it (workflow's awaitChildren,
// dispatch://INFRA-3320 R11).
func (p *PodRecords) CancelPodBackstops(ctx context.Context, tx pgx.Tx, issue string) error {
	return CancelPodBackstops(ctx, tx, p.project, issue, "")
}

// ArmPodBackstop arms the backstop of issue's role inside the caller's transaction, to come due
// at due, armed at armed (armPodBackstop): the fire of an owner's backstop that told nothing,
// because the owner was not silent yet, arms it again where that silence would begin (workflow's
// ownerBackstopFired). A role with an open backstop keeps the one it has.
func (p *PodRecords) ArmPodBackstop(ctx context.Context, tx pgx.Tx, issue string, role claim.Role, armed, due time.Time) error {
	return armPodBackstop(ctx, tx, PodWakeBackstop{Project: p.project, Issue: issue, Role: role, ArmedAt: armed, DueAt: due})
}

// OpenPodBackstop is whether issue's role has a backstop armed and not yet fired
// (pod_wake_backstops, `not fired`): the release that suspended the role with its phase open
// armed it, and it wakes the role when it comes due unless a wake takes it first (TakePodWake
// cancels it) or a path that takes the pod over drops it (CancelPodBackstops).
func (p *PodRecords) OpenPodBackstop(ctx context.Context, tx pgx.Tx, issue string, role claim.Role) (bool, error) {
	var open bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from pod_wake_backstops
		where project = $1 and issue = $2 and role = $3 and not fired)`, p.project, issue, string(role)).Scan(&open); err != nil {
		return false, fmt.Errorf("read the open backstop of %s's %s: %w", issue, role, err)
	}
	return open, nil
}

// WaitsForItsSlot is whether issue owes a worker a start that waits for its admission slot while
// no slot of the issue stands (slotWaitingStart): the issue gave its slot back to wait on another,
// or had its work come back, and waits in the admission line. The outbox holds that start back
// until the slot comes, and the start then wakes the worker an idle release suspended. So a
// backstop of such an issue wakes no one (the workflow's podBackstopDue): a wake would put the
// worker to its phase's work while the admission cap says the issue may not run.
//
// Only a start of the issue's current phase and generation counts. An older one stays in the
// outbox until admission finishes it without acting (admit's finishFencedStarts), which a pause
// defers and a dead lane's lease delays, so it brings no worker back; a backstop it silenced
// would leave the released worker with nothing to wake it once that row goes. Phase and
// generation are the whole fence here although finishFencedStarts also finishes a row whose
// issue left the workflow or whose tree lingers, and one a retired claim's stop outlived: the
// backstop's wake refuses the first two itself (the workflow's wakeReleased reads
// InWorkflowNotLingering), and a retired claim is never the released claim the backstop wakes.
func (p *PodRecords) WaitsForItsSlot(ctx context.Context, tx pgx.Tx, issue string) (bool, error) {
	var waits bool
	if err := tx.QueryRow(ctx, `select exists (select 1 from outbox where issue = $1 and `+slotWaitingStart+`
		and exists (select 1 from issues i where i.key = outbox.issue
			and i.phase = outbox.payload->>'phase'
			and i.generation = coalesce((outbox.payload->>'generation')::bigint, 0)))`,
		issue).Scan(&waits); err != nil {
		return false, fmt.Errorf("read whether %s waits for its admission slot: %w", issue, err)
	}
	return waits, nil
}
