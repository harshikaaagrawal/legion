// Package cancel is the merge-group cancel's durable record: the
// merge-group events of the repositories DISPATCH_MERGE_GROUP_CANCELS lists, which the delivery
// intake records before it acknowledges each message (RecordEvent), and the force-cancels the
// cancel worker asks GitHub for (RecordAttempt, RecordAnswer). Its two tables are migration
// 20261206044103's, merge_group_cancel_events and merge_group_cancel_calls, and no other package
// sends a statement to either.
//
// Every function but RecordEvent is one statement on the pool it is given, so a worker holds no
// transaction and no connection across a GitHub request. Every time is an argument from the
// caller's clock and no statement reads the database's now(), so a test's fake clock drives each
// one.
//
// An event is open until a pass decides it (Decide). A pass holds an open event under the owner
// token its claim draws (Claim) until it decides the event or releases it (Release). The claim
// lasts until its expiry unless the holder renews it while the claim still lasts (Renew), and
// every GitHub request the holder makes ends by the claim's request deadline. Another worker takes
// the event over only once both of those times have passed, so a holder whose renewal came late
// has made its last request before anyone else can make one. Each write of a pass names its owner
// token, and once another pass holds the event that write is refused with ErrNotOwner and changes
// nothing.
//
// A pass that defers its event to a later due time keeps it held for its worker (Wait): the claim
// and its request deadline last past that time, so no other worker takes the event while its
// owner is healthy, and the owner's worker takes it back at that time under the same token
// (Claim). A stopping process releases every event its worker left waiting (ReleaseWaiting). A
// force-cancel's attempt is a compare-and-set on the run's row as the pass read it
// (RecordAttempt), so a row another pass changed since is read again before any request.
package cancel

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Channel is the Postgres notification channel the cancel worker wakes on, with the event's
// repository as the payload: RecordEvent notifies it at its commit whenever it records an event or
// opens one again, and Release and ReleaseWaiting whenever they release an event, so a worker of
// another process claims a released event that is due without waiting for the old claim's expiry.
const Channel = "dispatch_merge_group_cancel"

// Retention is how long an event is kept after Dispatch last received it (Purge): the 72 hours
// over which GitHub redelivers a webhook and the event stream drops a repeated delivery.
const Retention = 72 * time.Hour

// QueueRefPrefix begins the head_ref of every merge group GitHub's merge queue makes, the
// gh-readonly-queue branch of the group's commit. The cancel acts on no other ref.
const QueueRefPrefix = "refs/heads/gh-readonly-queue/"

// Entry is one entry of DISPATCH_MERGE_GROUP_CANCELS: a repository, `owner/name` lowercased, and
// the file name of the workflow whose merge-group runs the cancel acts on, as written.
type Entry struct {
	Repo, Workflow string
}

// Action is the merge-group action an event records: one of the two the listener publishes.
type Action string

const (
	ChecksRequested Action = "checks_requested"
	Destroyed       Action = "destroyed"
)

// Outcome is what a pass decided of an event (Decide). A repeated delivery opens an event decided
// OutcomeFailed or OutcomeHandedOff again, and leaves every other decision as it stands
// (RecordEvent).
type Outcome string

const (
	// OutcomeCancelled: every force-cancel the decision asked for was accepted (202 or 409).
	OutcomeCancelled Outcome = "cancelled"
	// OutcomeKept: the decision cancels no run.
	OutcomeKept Outcome = "kept"
	// OutcomeHandedOff: the pass could not decide safely (a run never found by the bound, a read
	// that failed, the event's deadline spent) and left the runs to CI's own act.
	OutcomeHandedOff Outcome = "handed_off"
	// OutcomeFailed: a force-cancel the decision asked for had an answer other than 202 or 409.
	OutcomeFailed Outcome = "failed"
)

func (o Outcome) valid() bool {
	switch o {
	case OutcomeCancelled, OutcomeKept, OutcomeHandedOff, OutcomeFailed:
		return true
	}
	return false
}

// CallState is the state of a force-cancel's row.
type CallState string

const (
	// CallAttempting: recorded before the request, until its answer is.
	CallAttempting CallState = "attempting"
	// CallAnswered: GitHub answered, with Call.Status.
	CallAnswered CallState = "answered"
	// CallUnknown: no answer was read, or a pass took the event over from the pass that was
	// attempting, so whether GitHub took the request is not known.
	CallUnknown CallState = "unknown"
)

// ErrNotOwner is the refusal of a write whose owner token no longer holds the event: another pass
// took it over, or it was released or decided. Renew and RecordAttempt also answer it for a claim
// that has expired, and RecordAttempt for a request deadline that has passed. The write changed
// nothing, and the pass stops.
var ErrNotOwner = errors.New("merge group cancel: the owner token does not hold the event")

// DB is the slice of a connection pool the functions here use: *store.Pool and *pgxpool.Pool both
// satisfy it.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Delivery is one merge-group event of one entry, as the intake hands it to RecordEvent.
type Delivery struct {
	// Key is the envelope's dedupe_key, which a repeated delivery of the same webhook carries
	// again; never its event_id, which each publish generates anew.
	Key string
	// GUID is the envelope's source_event_id, GitHub's delivery GUID.
	GUID string
	// Repo and Workflow are the entry's.
	Repo, Workflow string
	Action         Action
	// HeadRef, HeadSHA, BaseRef and BaseSHA are the merge group's, as the payload names them.
	HeadRef, HeadSHA, BaseRef, BaseSHA string
	// Reason is GitHub's reason for a destroyed group, "" where the payload carries none.
	Reason string
	// IssuedAt is when the listener made the envelope.
	IssuedAt time.Time
}

// Recorded is what RecordEvent did with a delivery.
type Recorded int

const (
	// EventInserted: the delivery's first record.
	EventInserted Recorded = iota + 1
	// EventReopened: a repeated delivery of an event decided OutcomeFailed or OutcomeHandedOff,
	// open again and due at its receipt.
	EventReopened
	// EventUnchanged: a repeated delivery of an event still open, or decided OutcomeCancelled or
	// OutcomeKept, which it leaves as it stands.
	EventUnchanged
)

// String is the word the intake's log line gives r.
func (r Recorded) String() string {
	switch r {
	case EventInserted:
		return "inserted"
	case EventReopened:
		return "reopened"
	case EventUnchanged:
		return "unchanged"
	}
	return "unrecorded"
}

// RefSnapshot is one read of a destroyed group's branch and its base: the branch's commit, "" where
// the branch was gone, and the base's commit, at the time of the read.
type RefSnapshot struct {
	At           time.Time
	Branch, Base string
}

// Event is one row of merge_group_cancel_events.
type Event struct {
	ID          int64
	DeliveryKey string
	GUID        string
	Repo        string
	Workflow    string
	Action      Action
	HeadRef     string
	HeadSHA     string
	BaseRef     string
	BaseSHA     string
	// Reason is "" where the delivery carried none.
	Reason     string
	IssuedAt   time.Time
	ReceivedAt time.Time
	NextDueAt  time.Time
	// First and Second are the persisted reads of the branch and its base, nil until persisted.
	First, Second *RefSnapshot
	// Owner is the token of the pass that holds the event, "" while none does; ClaimExpiresAt and
	// RequestDeadline are zero then.
	Owner           string
	ClaimExpiresAt  time.Time
	RequestDeadline time.Time
	// WaitingWorker is the worker whose pass left the event waiting for NextDueAt under Owner's
	// hold (Wait), which takes it back then (Claim); "" while a pass works the event, and while
	// none holds it.
	WaitingWorker string
	// DecidedAt is zero and Outcome "" while the event is open.
	DecidedAt time.Time
	Outcome   Outcome
}

// Claimed is the event a claim took, held under its Owner, and the token of the pass whose claim
// it took over, "" where no pass held it or where the claim's own worker had left it waiting.
type Claimed struct {
	Event
	PreviousOwner string
}

// Progress is what a pass persists of its reads of an event (Persist, Wait): when the event is
// next due, and the reads of its branch and base. A nil read leaves the event's as it stands, and
// a read the event holds already is kept, so a later pass resumes from the reads an earlier one
// made.
type Progress struct {
	NextDueAt     time.Time
	First, Second *RefSnapshot
}

// Call is one row of merge_group_cancel_calls: the force-cancel of a run.
type Call struct {
	Repo  string
	RunID int64
	// GUID is the delivery GUID of the event whose pass asked last.
	GUID  string
	State CallState
	// Owner is the owner token of the pass that asked last, at AttemptedAt.
	Owner       string
	AttemptedAt time.Time
	// Status is GitHub's answer while State is CallAnswered, and 0 otherwise.
	Status int
	// AnsweredAt is when the answer, or the lack of one, was recorded; zero while none was.
	AnsweredAt time.Time
}

// Accepted reports whether GitHub accepted the force-cancel (acceptedStatus). An accepted call is
// never asked again (RecordAttempt).
func (c Call) Accepted() bool {
	return c.State == CallAnswered && acceptedStatus(c.Status)
}

// acceptedStatus reports whether a force-cancel's answer is GitHub's acceptance: 202, or 409 for a
// run it had already finished or was cancelling.
func acceptedStatus(status int) bool {
	return status == http.StatusAccepted || status == http.StatusConflict
}
