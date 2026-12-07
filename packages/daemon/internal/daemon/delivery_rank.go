package daemon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/sjawhar/legion/daemon/internal/backoff"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

const rankRetryBase = time.Second

// readDeliveryRank starts with the ask that boot left, if any. Each Dispatch call finishes
// before the fact transaction starts. If an answer names a new project, the reader subscribes
// to its updates and reads again before applying the answer. A taken decision narrows that
// subscription and sets the expiry.
func (w *workflowRuntime) readDeliveryRank(ctx context.Context) {
	setProjects := w.setRankProjects
	if setProjects == nil && w.consumers != nil {
		setProjects = w.consumers.SetRankProjects
	}
	var decided, expiryID uint64
	var expires, retryFilters, retryRead time.Time
	var projects, subscribed []string
	var failures int
	for ctx.Err() == nil {
		if id, decision := w.admission.RankDecision(); id != decided {
			decided, failures, retryRead = id, 0, time.Time{}
			projects = w.foreignRankProjects(decision.ReadSet.Projects)
			expiryID, expires = id, decision.Deadline()
			if setProjects == nil || slices.Equal(projects, subscribed) {
				retryFilters = time.Time{}
			} else if retryFilters.IsZero() {
				retryFilters = time.Now()
			}
		}
		if !retryFilters.IsZero() && !time.Now().Before(retryFilters) {
			retryFilters = time.Time{}
			if w.updateRankProjects(ctx, setProjects, projects) != nil {
				retryFilters = time.Now().Add(rankRetryBase)
			} else {
				subscribed = projects
			}
		}
		if !expires.IsZero() && !time.Now().Before(expires) {
			id := fmt.Sprintf("delivery-rank-expired:%s:%s:%d", w.dispatchProject, w.bootID, expiryID)
			w.applyRankFact(ctx, id, intake.RankExpired{At: expires})
			expires = time.Time{}
			continue
		}
		if !time.Now().Before(retryRead) {
			retryRead = time.Time{}
			if ask, ok := w.admission.TakeRankAsk(); ok {
				read, heard := w.fetchWatchedDeliveryRank(ctx, ask, setProjects, subscribed)
				subscribed = heard
				id := fmt.Sprintf("delivery-rank:%s:%s:%d", ask.Project, w.bootID, ask.ID)
				w.applyRankFact(ctx, id, read)
				if taken, _ := w.admission.RankDecision(); taken != ask.ID {
					failures++
					retryRead = time.Now().Add(backoff.Wait(rankRetryBase, failures))
				}
				continue
			}
		}
		if !waitForRank(ctx, w.rankWake, expires, retryFilters, retryRead) {
			return
		}
	}
}

func (w *workflowRuntime) foreignRankProjects(projects map[string]int64) []string {
	return slices.DeleteFunc(slices.Sorted(maps.Keys(projects)), func(project string) bool {
		return project == w.dispatchProject // the durable always hears its own project
	})
}

func (w *workflowRuntime) updateRankProjects(ctx context.Context, setProjects func(context.Context, []string) error, projects []string) error {
	attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := setProjects(attempt, projects)
	if err != nil && ctx.Err() == nil {
		w.log.Warn("update the rank project's event subjects", "error", err)
	}
	return err
}

// fetchWatchedDeliveryRank keeps the earlier decision's projects subscribed while it reads.
// Each retry adds subjects, so only a read made with every named subject already covered can stand.
func (w *workflowRuntime) fetchWatchedDeliveryRank(ctx context.Context, ask intake.RankAsk, setProjects func(context.Context, []string) error, subscribed []string) (intake.RankDecisionRead, []string) {
	for {
		read := w.fetchDeliveryRank(ctx, ask)
		if setProjects == nil || read.Answer == nil || ctx.Err() != nil {
			return read, subscribed
		}
		var missing []string
		for project := range read.Answer.ReadSet.Projects {
			if _, heard := slices.BinarySearch(subscribed, project); project != w.dispatchProject && !heard {
				missing = append(missing, project)
			}
		}
		if len(missing) == 0 {
			return read, subscribed
		}
		expanded := slices.Concat(subscribed, missing)
		slices.Sort(expanded)
		if err := w.updateRankProjects(ctx, setProjects, expanded); err != nil {
			slices.Sort(missing)
			return intake.RankDecisionRead{Ask: ask, Unread: fmt.Sprintf("The Dispatch consumer cannot hear rank updates for %v yet.", missing)}, subscribed
		}
		subscribed = expanded
	}
}

// waitForRank waits until a commit wakes the reader or the first outstanding deadline passes.
func waitForRank(ctx context.Context, wake <-chan struct{}, deadlines ...time.Time) bool {
	var next time.Time
	for _, at := range deadlines {
		if !at.IsZero() && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	var fire <-chan time.Time
	if !next.IsZero() {
		timer := time.NewTimer(time.Until(next))
		defer timer.Stop()
		fire = timer.C
	}
	select {
	case <-ctx.Done():
		return false
	case <-wake:
	case <-fire:
	}
	return true
}

// fetchDeliveryRank reads the ask's decision from Dispatch. The client's own request timeout
// bounds the call. A Dispatch with no delivery-rank route is the one unread answer whose line
// still moves, in the order before the reader release (record.RankReasonNoRoute,
// record.LineBeforeRank), and each such read logs that once.
func (w *workflowRuntime) fetchDeliveryRank(ctx context.Context, ask intake.RankAsk) intake.RankDecisionRead {
	requestedAt := time.Now()
	answer, err := w.dispatch.DeliveryRank(ctx, ask.Project, ask.Returned, ask.Starting, ask.Holding, ask.Waiting)
	fact := intake.RankDecisionRead{Ask: ask}
	switch {
	case errors.Is(err, dispatch.ErrNoDeliveryRankRoute):
		fact.Unread = record.RankReasonNoRoute
		w.log.Warn("delivery rank fallback: Dispatch serves no delivery-rank route, so the waiting line takes the order before the reader release",
			"project", ask.Project)
		return fact
	case err != nil:
		fact.Unread = fmt.Sprintf("Dispatch did not answer the read: %v", err)
	case answer.Unread != nil:
		fact.Unread = fmt.Sprintf("Dispatch could not read the decision: %s: %s", answer.Unread.Code, answer.Unread.Reason)
	default:
		fact.Answer = rankDecisionFromDispatch(answer.Decision, requestedAt)
	}
	if fact.Unread != "" {
		w.log.Warn("read delivery rank", "project", ask.Project, "reason", fact.Unread)
	}
	return fact
}

func rankDecisionFromDispatch(d *dispatch.RankDecision, requestedAt time.Time) *record.RankDecision {
	if d == nil {
		return nil
	}
	var bands []record.RankBand
	if d.Bands != nil {
		bands = make([]record.RankBand, len(d.Bands))
		for i, band := range d.Bands {
			bands[i] = record.RankBand(band)
		}
	}
	var holders []record.RankHolder
	if d.Holders != nil {
		holders = make([]record.RankHolder, len(d.Holders))
		for i, holder := range d.Holders {
			holders[i] = record.RankHolder(holder)
		}
	}
	return &record.RankDecision{
		Project: d.Project, Setting: record.RankSetting(d.Setting), Bands: bands, First: d.First, Holders: holders,
		ReadSet:      record.RankReadSet(d.ReadSet),
		HiddenInputs: d.HiddenInputs, ReadAt: d.ReadAt,
		RequestedAt: requestedAt,
	}
}

// applyRankFact retries the fact, not the network call. It keeps the same id if the store
// cannot say whether the transaction committed.
func (w *workflowRuntime) applyRankFact(ctx context.Context, id string, fact intake.Fact) {
	for failures := 1; ctx.Err() == nil; failures++ {
		if _, err := intake.ApplyFact(ctx, w.pool, "delivery-rank", id, fact, w.handlers...); err != nil {
			w.log.Warn("apply delivery rank", "event_id", id, "error", err)
			if backoff.Sleep(ctx, backoff.Wait(rankRetryBase, failures)) != nil {
				return
			}
		} else {
			return
		}
	}
}
