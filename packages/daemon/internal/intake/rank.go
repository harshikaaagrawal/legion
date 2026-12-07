package intake

import (
	"time"

	"github.com/sjawhar/legion/daemon/internal/record"
)

// ProjectUpdated carries the project and sequence from a Dispatch project event. The project's own
// daemon and every daemon whose decision read its setting hear the event, so its processed-event
// id is rankEventID, scoped by the daemon's own project.
type ProjectUpdated struct {
	Project string
	Seq     int64
}

func (ProjectUpdated) namedIssue() (string, bool) { return "", false }

// ForeignIssue is a rank input, not a record of an issue this daemon runs. It names no issue
// for IssueOf, so the mirror and workflow do not treat it as an observation of their own work.
type ForeignIssue struct {
	Key      string
	Seq      int64
	Status   string
	Blockers []string
}

func (ForeignIssue) namedIssue() (string, bool) { return "", false }

// RankAsk is the exact line, holders and issues that wait for a slot sent to Dispatch. ID
// correlates a reply with its ask.
type RankAsk struct {
	ID                 uint64
	Project            string
	Returned, Starting []string
	Holding            []string // Sorted keys of the project's slot holders.
	Waiting            []string // Sorted keys of Returned and Starting that wait for a slot alone.
}

// RankDecisionRead reports one completed read attempt of the line. ApplyFact needs an event ID
// unique to that attempt across restarts, including retries of the same ask. A retry of the
// same fact transaction keeps that ID. An ask ID alone is not a processed-event ID.
type RankDecisionRead struct {
	Ask    RankAsk
	Answer *record.RankDecision
	Unread string
}

func (RankDecisionRead) namedIssue() (string, bool) { return "", false }

// RankExpired reports a hidden-input expiry. ApplyFact needs a new event ID for each expiry
// occurrence, including across restarts, distinct from the IDs of rank reads.
type RankExpired struct{ At time.Time }

func (RankExpired) namedIssue() (string, bool) { return "", false }
