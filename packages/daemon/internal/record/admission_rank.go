package record

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// RankSetting is how Dispatch compares the ranks of issues in a project.
type RankSetting string

const (
	PriorityFirst  RankSetting = "priority_first"
	BoardRankAlone RankSetting = "board_rank_alone"
)

// RankDecision is Dispatch's ordering of the exact line and its comparison of the line's first
// issue that waits for a slot with each holder.
type RankDecision struct {
	Project string      `json:"project"`
	Setting RankSetting `json:"rank_order"`
	Bands   []RankBand  `json:"bands"`
	// First is the first key of Waiting in the decision's line, "" where Waiting is empty.
	First        string       `json:"first"`
	Holders      []RankHolder `json:"holders"`
	ReadSet      RankReadSet  `json:"read_set"`
	HiddenInputs bool         `json:"hidden_inputs"`
	ReadAt       time.Time    `json:"read_at"`
	RequestedAt  time.Time    `json:"requested_at"` // The daemon's clock at the start of the request.
	// Waiting is the keys the request named as waiting for a slot alone, sorted
	// (blockers.SlotWaiters), and Returned the line's returned keys in the order the request sent
	// them, the line's own order, which Dispatch keeps in each band and First depends on. Dispatch's
	// answer repeats neither, so the daemon keeps them.
	Waiting  []string `json:"waiting"`
	Returned []string `json:"returned"`
}

// CoversHolders reports whether the decision lists each of the project's current holders once.
func (d RankDecision) CoversHolders(slots []Slot) bool {
	if len(d.Holders) != len(slots) {
		return false
	}
	remaining := make(map[string]struct{}, len(slots))
	for _, slot := range slots {
		remaining[slot.Issue] = struct{}{}
	}
	for _, holder := range d.Holders {
		if _, found := remaining[holder.Issue]; !found {
			return false
		}
		delete(remaining, holder.Issue)
	}
	return true
}

// CoversWaiting reports whether the decision was read for exactly waiting, the sorted keys of the
// line that wait for a slot alone now.
func (d RankDecision) CoversWaiting(waiting []string) bool {
	return slices.Equal(d.Waiting, waiting)
}

// CoversReturned reports whether the decision was read for line's returned keys in line's own
// order. line is the line before OrderLine places it (Waiting's order).
func (d RankDecision) CoversReturned(line []LineEntry) bool {
	next := 0
	for _, entry := range line {
		if entry.Part != PartReturned {
			continue
		}
		if next == len(d.Returned) || d.Returned[next] != entry.Issue.Key {
			return false
		}
		next++
	}
	return next == len(d.Returned)
}

// Deadline returns the request start time plus HiddenRankTTL for a decision
// with hidden inputs, or zero for a decision without hidden inputs.
func (d RankDecision) Deadline() time.Time {
	if !d.HiddenInputs {
		return time.Time{}
	}
	return d.RequestedAt.Add(HiddenRankTTL)
}

// Expired reports whether the decision has hidden inputs and at is at or past its deadline.
func (d RankDecision) Expired(at time.Time) bool {
	return d.HiddenInputs && !at.Before(d.Deadline())
}

// The band labels outside P0 to P3 (Priority.String) that a decision uses: BandNone is the band
// after P3 under priority first, and BandAll the one band under board rank alone.
const (
	BandAll  = "all"
	BandNone = "none"
)

// RankBand holds the two parts of a band in the decision.
type RankBand struct {
	Band     string   `json:"band"`
	Returned []string `json:"returned"`
	Starting []string `json:"starting"`
}

// RankHolder says whether the decision's First ranks above a holder.
type RankHolder struct {
	Issue      string `json:"issue"`
	BelowFirst bool   `json:"below_first"`
}

// RankReadSet gives the last sequence Dispatch read for each visible input.
type RankReadSet struct {
	Issues   map[string]int64 `json:"issues"`
	Projects map[string]int64 `json:"projects"`
}

// RankState keeps the last decision even when the daemon can no longer use it.
type RankState struct {
	Decision *RankDecision `json:"decision"`
	Unread   *RankUnread   `json:"unread"`
}

// RankUnread says why the line has no current decision and when that wait began.
type RankUnread struct {
	Reason string    `json:"reason"`
	Since  time.Time `json:"since"`
}

// HiddenRankTTL limits how long a decision can stand if the daemon cannot see all its inputs.
const HiddenRankTTL = 60 * time.Second

// The reasons the daemon itself gives a line for having no current decision (RankUnread.Reason,
// LineFacts.RankReason). A refusal of Dispatch's carries words of its own.
const (
	// RankReasonBoot is the unread state the boot writes: no decision read before it stands.
	RankReasonBoot = "The daemon started and has read no decision since."
	// RankReasonExpired is a decision with hidden inputs at or past its deadline (RankDecision.Expired).
	RankReasonExpired = "The delivery rank decision expired because it depends on hidden inputs."
	// RankReasonLineChanged is a stored decision that does not cover the line it is applied to.
	RankReasonLineChanged = "The line changed since Dispatch read its delivery rank decision."
	// RankReasonHoldersChanged is a decision that does not cover the current slot holders.
	RankReasonHoldersChanged = "Dispatch's delivery rank decision does not match the current slot holders."
	// RankReasonWaitingChanged is a decision read for other issues waiting for a slot than wait now.
	RankReasonWaitingChanged = "The issues that wait for a slot changed since Dispatch read its delivery rank decision."
	// RankReasonNoDecision is a line judged with neither a decision nor an unread state stored.
	RankReasonNoDecision = "No delivery rank decision has been read since the daemon started."
	// RankReasonNoRoute is the unread state of a read Dispatch answered with no delivery-rank route
	// (dispatch.ErrNoDeliveryRankRoute): it runs a release before the reader release. It is the one
	// unread state whose line still moves, in the order before that release (LineBeforeRank,
	// blockers.JudgeLine).
	RankReasonNoRoute = "Dispatch has no delivery-rank route: it runs a release before the reader release"
)

// RankState reads the last decision and unread state. An absent row has neither.
func (s *Postgres) RankState(ctx context.Context, tx pgx.Tx, project string) (RankState, error) {
	var state RankState
	err := tx.QueryRow(ctx, `select decision, unread from admission_rank where project = $1`, project).
		Scan(&state.Decision, &state.Unread)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return RankState{}, fmt.Errorf("read the admission rank of %s: %w", project, err)
	}
	return state, nil
}

// PutRankState replaces the rank state of project in the caller's transaction.
func (s *Postgres) PutRankState(ctx context.Context, tx pgx.Tx, project string, state RankState) error {
	tag, err := tx.Exec(ctx, `insert into admission_rank (project, decision, unread) values ($1, $2, $3)
		on conflict (project) do update set decision = excluded.decision, unread = excluded.unread, updated_at = now()`,
		project, state.Decision, state.Unread)
	if err != nil {
		return fmt.Errorf("write the admission rank of %s: %w", project, err)
	}
	noteRowsWritten(ctx, tag)
	return nil
}

// AdmissionRank reports the stored decision and why it cannot be used, if it cannot.
type AdmissionRank struct {
	Setting RankSetting `json:"setting,omitempty"`
	Order   []string    `json:"order"`
	ReadAt  *time.Time  `json:"readAt"`
	Unread  *RankUnread `json:"unread"`
}

// MarshalJSON keeps the order an array and a zero read time null, even for a zero value.
func (r AdmissionRank) MarshalJSON() ([]byte, error) {
	type wire AdmissionRank
	if r.Order == nil {
		r.Order = []string{}
	}
	if r.ReadAt != nil && r.ReadAt.IsZero() {
		r.ReadAt = nil
	}
	return json.Marshal(wire(r))
}

// OrderLine applies a decision only if its bands are valid and cover exactly the line's
// keys in their parts. Returned entries keep the slot rule's order within each band. Starting
// entries take Dispatch's order. It leaves line unchanged.
func OrderLine(line []LineEntry, decision RankDecision) ([]LineEntry, bool) {
	labels := [...]string{P0.String(), P1.String(), P2.String(), P3.String(), BandNone}
	switch decision.Setting {
	case PriorityFirst:
	case BoardRankAlone:
		// Dispatch emits only nonempty bands, so an empty line needs no band.
		if len(decision.Bands) > 1 || len(decision.Bands) == 1 && decision.Bands[0].Band != BandAll {
			return nil, false
		}
	default:
		return nil, false
	}

	remaining := make(map[string]int, len(line))
	for i, entry := range line {
		if _, exists := remaining[entry.Issue.Key]; exists {
			return nil, false
		}
		remaining[entry.Issue.Key] = i
	}
	placed := make([]LineEntry, len(line))
	// Each returned entry is assigned a band. Its final position comes from line, not
	// from the order of the returned keys in the answer.
	returnedBand := make([]int, len(line))
	var cursors [len(labels)]int
	var priorities [len(labels)]Priority
	var offset, nextLabel int
	for b, band := range decision.Bands {
		if decision.Setting == PriorityFirst {
			for nextLabel < len(labels) && labels[nextLabel] != band.Band {
				nextLabel++
			}
			if nextLabel == len(labels) {
				return nil, false
			}
			if band.Band != BandNone {
				priorities[b] = P0 + Priority(nextLabel)
			}
			nextLabel++
		}
		cursors[b] = offset
		for _, key := range band.Returned {
			i, found := remaining[key]
			if !found || line[i].Part != PartReturned {
				return nil, false
			}
			delete(remaining, key)
			returnedBand[i] = b
		}
		offset += len(band.Returned)
		for place, key := range band.Starting {
			i, found := remaining[key]
			if !found || line[i].Part != PartStarting {
				return nil, false
			}
			delete(remaining, key)
			entry := line[i]
			entry.Band, entry.Priority, entry.PartPlace = band.Band, priorities[b], place+1
			placed[offset] = entry
			offset++
		}
	}
	if len(remaining) != 0 {
		return nil, false
	}
	var places [len(labels)]int
	for i, entry := range line {
		if entry.Part == PartReturned {
			b := returnedBand[i]
			places[b]++
			entry.Band, entry.Priority, entry.PartPlace = decision.Bands[b].Band, priorities[b], places[b]
			placed[cursors[b]] = entry
			cursors[b]++
		}
	}
	return placed, true
}
