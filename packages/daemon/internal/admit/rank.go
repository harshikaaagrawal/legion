package admit

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// rankReads exchanges asks and committed decisions with the daemon's reader and consumer.
// The fact lock orders the writes. mu also protects the reader's take and the consumer's watch.
type rankReads struct {
	mu          sync.Mutex
	wake        func()
	next        uint64
	published   uint64 // fences a late commit hook from replacing a newer ask
	pending     intake.RankAsk
	outstanding intake.RankAsk
	journal     []rankInput
	accepted    uint64
	decision    *record.RankDecision
}

// UseRankReads registers the reader's wake before Admission applies any facts.
func (a *Admission) UseRankReads(wake func()) { a.rank.wake = wake }

// TakeRankAsk takes the newest committed ask and starts its journal. Only one read is out at once.
func (a *Admission) TakeRankAsk() (intake.RankAsk, bool) {
	r := &a.rank
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outstanding.ID != 0 || r.pending.ID == 0 {
		return intake.RankAsk{}, false
	}
	r.outstanding, r.pending = r.pending, intake.RankAsk{}
	ask := r.outstanding
	ask.Returned, ask.Starting = slices.Clone(ask.Returned), slices.Clone(ask.Starting)
	ask.Holding, ask.Waiting = slices.Clone(ask.Holding), slices.Clone(ask.Waiting)
	return ask, true
}

// RankDecision gives the last committed decision and its ask ID. Callers must not modify it.
func (a *Admission) RankDecision() (uint64, *record.RankDecision) {
	a.rank.mu.Lock()
	defer a.rank.mu.Unlock()
	return a.rank.accepted, a.rank.decision
}

// RankWatch reports whether the consumer should apply a foreign issue fact.
func (a *Admission) RankWatch(key string, blockers []string) bool {
	r := &a.rank
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.outstanding.ID != 0 {
		return true
	}
	if r.decision == nil {
		return false
	}
	keys := r.decision.ReadSet.Issues
	if _, found := keys[key]; found {
		return true
	}
	for _, blocker := range blockers {
		if _, found := keys[blocker]; found {
			return true
		}
	}
	return false
}

func (r *rankReads) serial() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	return r.next
}

func (a *Admission) askRank(ctx context.Context, ask intake.RankAsk) {
	r := &a.rank
	ask.ID = r.serial()
	afterCommit(ctx, func() {
		r.mu.Lock()
		if ask.ID <= r.published {
			r.mu.Unlock()
			return
		}
		r.published, r.pending = ask.ID, ask
		r.mu.Unlock()
		if r.wake != nil {
			r.wake()
		}
	})
}

// rankAskOf lists j's line by part, the project's slot holders by key, and the issues of the line
// that wait for a slot alone by key (passJudgement.slotWaiters). It carries no ID.
func rankAskOf(project string, j *passJudgement) intake.RankAsk {
	ask := intake.RankAsk{Project: project, Holding: holderKeys(record.OwnSlots(j.issues, j.slots)), Waiting: j.slotWaiters()}
	for _, entry := range j.line {
		if entry.Part == record.PartReturned {
			ask.Returned = append(ask.Returned, entry.Issue.Key)
		} else {
			ask.Starting = append(ask.Starting, entry.Issue.Key)
		}
	}
	return ask
}

func holderKeys(slots []record.Slot) []string {
	keys := make([]string, 0, len(slots))
	for _, slot := range slots {
		keys = append(keys, slot.Issue)
	}
	slices.Sort(keys)
	return keys
}

func (a *Admission) putRankUnread(ctx context.Context, tx pgx.Tx, state record.RankState, reason string) error {
	since := a.now()
	if state.Unread != nil {
		if state.Unread.Reason == reason {
			return nil
		}
		since = state.Unread.Since
	}
	state.Unread = &record.RankUnread{Reason: reason, Since: since}
	return a.putRankState(ctx, tx, state)
}

// putRankState writes the project's rank state. record.Store.JudgedWrites counts the write, since a
// judgement reads the rank (blockers.JudgeLine), but the pass's read does not (passRead). So where
// the pass's last read stood before the write, it is kept at the transaction's new count without
// its judgement, and finalJudgement judges that read again rather than reading the project again.
func (a *Admission) putRankState(ctx context.Context, tx pgx.Tx, state record.RankState) error {
	stood, err := a.lastStands(ctx, tx)
	if err != nil {
		return err
	}
	if err := a.store.PutRankState(ctx, tx, a.project, state); err != nil {
		return err
	}
	if !stood {
		return nil
	}
	read := a.last.passRead
	if read.writes, read.counted, err = a.store.JudgedWrites(ctx, tx); err != nil {
		return err
	}
	a.last = &passJudgement{passRead: read}
	return nil
}

// needRank marks the line of j unread and asks for a read of it. j is the judgement the caller
// holds, which the unread write may no longer keep as the pass's last (putRankState).
func (a *Admission) needRank(ctx context.Context, tx pgx.Tx, j *passJudgement) error {
	if err := a.putRankUnread(ctx, tx, j.judgedFacts.RankState, j.judgedFacts.RankReason); err != nil {
		return err
	}
	a.askRank(ctx, rankAskOf(a.project, j))
	return nil
}

// rankInput is the part of a Dispatch observation that can invalidate a read.
type rankInput struct {
	issue, project, status string
	seq                    int64
	blockers               []string
}

// bootRankInput is the boot's input, which names no issue and no project: no decision read before
// the boot stands after it (record.RankReasonBoot).
var bootRankInput = rankInput{}

func (i rankInput) isBoot() bool { return i.issue == "" && i.project == "" }

func issueRankInput(key string, seq int64, status string, blockers []string) rankInput {
	return rankInput{issue: key, seq: seq, status: status, blockers: blockers}
}

func (i rankInput) change(set record.RankReadSet) string {
	switch {
	case i.isBoot():
		return record.RankReasonBoot
	case i.issue != "":
		if seq, found := set.Issues[i.issue]; found {
			if i.seq == 0 {
				return fmt.Sprintf("The observation of %s has no comparable sequence.", i.issue)
			}
			if i.seq > seq {
				return fmt.Sprintf("A newer Dispatch observation changed %s.", i.issue)
			}
		} else if i.status != record.DoneStatus {
			for _, blocker := range i.blockers {
				if _, found := set.Issues[blocker]; found {
					return fmt.Sprintf("An issue outside the read now waits on %s.", blocker)
				}
			}
		}
	default:
		if seq, found := set.Projects[i.project]; found && (i.seq == 0 || i.seq > seq) {
			return fmt.Sprintf("A Dispatch update may have changed the rank setting of %s.", i.project)
		}
	}
	return ""
}

func (a *Admission) observeRankFact(ctx context.Context, tx pgx.Tx, fact intake.Fact) error {
	switch f := fact.(type) {
	case intake.DispatchIssue:
		return a.observeRank(ctx, tx, issueRankInput(f.Key, f.Seq, f.Status, f.Blockers))
	case intake.ForeignIssue:
		return a.observeRank(ctx, tx, issueRankInput(f.Key, f.Seq, f.Status, f.Blockers))
	case intake.ProjectUpdated:
		return a.observeRank(ctx, tx, rankInput{project: f.Project, seq: f.Seq})
	case intake.ControllerTick:
		if len(f.Observed) != 0 {
			inputs := make([]rankInput, 0, len(f.Observed))
			for _, o := range f.Observed {
				inputs = append(inputs, issueRankInput(o.Key, o.Seq, o.Status, o.Blockers))
			}
			return a.observeRank(ctx, tx, inputs...)
		}
	case intake.RankExpired:
		state, err := a.store.RankState(ctx, tx, a.project)
		if err != nil {
			return err
		}
		if d := state.Decision; state.Unread == nil && d != nil && d.Expired(f.At) {
			return a.putRankUnread(ctx, tx, state, record.RankReasonExpired)
		}
	}
	return nil
}

func (a *Admission) observeRank(ctx context.Context, tx pgx.Tx, inputs ...rankInput) error {
	r := &a.rank
	r.mu.Lock()
	if r.outstanding.ID != 0 {
		// Journal under the fact lock, not in a commit hook: an answer can acquire the
		// fact lock before a prior fact's hook runs. A rolled-back observation can only
		// cause a conservative reread of Dispatch.
		r.journal = append(r.journal, inputs...)
	}
	r.mu.Unlock()
	state, err := a.store.RankState(ctx, tx, a.project)
	if err != nil {
		return err
	}
	for _, input := range inputs {
		if input.isBoot() {
			return a.putRankUnread(ctx, tx, state, record.RankReasonBoot)
		}
		if state.Decision != nil && state.Unread == nil {
			if reason := input.change(state.Decision.ReadSet); reason != "" {
				return a.putRankUnread(ctx, tx, state, reason)
			}
		}
	}
	return nil
}

// applyRankRead validates the answer against the transaction's line and the facts seen
// since the request went out. A false result means this fact no longer owns the read.
func (a *Admission) applyRankRead(ctx context.Context, tx pgx.Tx, fact intake.RankDecisionRead) (bool, error) {
	r := &a.rank
	r.mu.Lock()
	ask, journal := r.outstanding, r.journal
	r.mu.Unlock()
	if ask.ID == 0 || ask.ID != fact.Ask.ID || ask.Project != fact.Ask.Project {
		return false, nil
	}
	state, err := a.store.RankState(ctx, tx, a.project)
	if err != nil {
		return false, err
	}
	answer, reason := fact.Answer, fact.Unread
	switch {
	case reason != "":
	case answer == nil:
		reason = "Dispatch did not return a delivery rank decision."
	case answer.Project != ask.Project:
		reason = "Dispatch returned a delivery rank decision for a different project."
	case answer.Expired(a.now()):
		reason = record.RankReasonExpired
	default:
		judged, err := a.finalJudgement(ctx, tx)
		if err != nil {
			return false, err
		}
		// The decision keeps the issues it was read for, which this check and every later
		// judgement hold it to (blockers.JudgeLine).
		decision := *answer
		decision.Waiting, decision.Returned = ask.Waiting, ask.Returned
		answer = &decision
		slots := record.OwnSlots(judged.issues, judged.slots)
		if _, exact := record.OrderLine(judged.line, *answer); !exact || !askedForLine(ask, judged.line) || !answer.CoversReturned(judged.line) {
			reason = "Dispatch's delivery rank decision does not match the current line and its bands."
		} else if !answer.CoversHolders(slots) || !slices.Equal(ask.Holding, holderKeys(slots)) {
			reason = record.RankReasonHoldersChanged
		} else if !answer.CoversWaiting(judged.slotWaiters()) {
			reason = record.RankReasonWaitingChanged
		} else {
			for _, input := range journal {
				if reason = input.change(answer.ReadSet); reason != "" {
					break
				}
			}
		}
	}
	if reason != "" {
		if err := a.putRankUnread(ctx, tx, state, reason); err != nil {
			return false, err
		}
		answer = nil
	} else if err := a.putRankState(ctx, tx, record.RankState{Decision: answer}); err != nil {
		return false, err
	}
	// A taken decision supersedes pending asks up to this point. Any ask the ensuing pass
	// generates for a changed line has a higher serial and survives this hook.
	serial := r.serial()
	afterCommit(ctx, func() {
		r.mu.Lock()
		if r.outstanding.ID != ask.ID {
			r.mu.Unlock()
			return
		}
		r.outstanding, r.journal = intake.RankAsk{}, nil
		if answer != nil {
			r.accepted, r.decision = ask.ID, answer
			if serial > r.published {
				r.published, r.pending = serial, intake.RankAsk{}
			}
		}
		r.mu.Unlock()
		if r.wake != nil {
			r.wake()
		}
	})
	return true, nil
}

// askedForLine reports whether ask named as many keys as line holds and each of line's starting
// keys as starting. The returned keys in line's own order are the decision's to cover
// (record.RankDecision.CoversReturned).
func askedForLine(ask intake.RankAsk, line []record.LineEntry) bool {
	if len(ask.Returned)+len(ask.Starting) != len(line) {
		return false
	}
	starting := make(map[string]struct{}, len(ask.Starting))
	for _, key := range ask.Starting {
		starting[key] = struct{}{}
	}
	for _, entry := range line {
		if entry.Part == record.PartReturned {
			continue
		}
		if _, asked := starting[entry.Issue.Key]; !asked {
			return false
		}
	}
	return true
}
