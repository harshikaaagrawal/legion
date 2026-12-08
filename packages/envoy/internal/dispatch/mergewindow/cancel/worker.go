package cancel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The worker's bounds. Every wait is a due time a pass persists (Wait),
// measured from the event's receipt or from the start of the read before it, never a tick.
const (
	// askingEvery is how long after the start of a read that did not list the asking run the next
	// read is due, and askingBound how long after the receipt the last read may start: reads at 0,
	// 15, 30 s and on, at most 13 through the three minutes, then a hand-off to CI's own act.
	askingEvery = 15 * time.Second
	askingBound = 3 * time.Minute
	// refEvery is how long after the start of a read that found the removed branch still at the
	// destroyed head the next read is due, and refBound how long after the receipt the branch may
	// keep naming that head before the runs are kept: GitHub sends destroyed before it deletes the
	// branch.
	refEvery = 5 * time.Second
	refBound = time.Minute
	// snapshotGap is how long after the first snapshot that no longer names the destroyed head the
	// second one is taken, so a branch the queue deletes and makes again within seconds is not read
	// as gone.
	snapshotGap = 10 * time.Second
	// eventBudget is how long after its receipt an event may still make a request: past it the
	// event is handed to CI's own act, whose run started with the group.
	eventBudget = 5 * time.Minute
	// defaultClaimSpan is how long a claim, and the request deadline beside it, lasts from its
	// claim or its last renewal, and from the next due time of an event its pass leaves waiting
	// (Wait), and defaultRenewEvery how often a pass renews it while it works. The span is three
	// renewals long and well past the client's own request timeout (githubapp.RequestTimeout), so
	// a request started just after a renewal has its whole timeout.
	defaultClaimSpan  = time.Minute
	defaultRenewEvery = 20 * time.Second
	// passGap is the least time between the starts of two passes (duty.WokenLoop.MinGap): a burst
	// of recorded events wakes one pass.
	passGap = time.Second
	// storeRetry is how long a pass waits before it looks again at an event after a store statement
	// failed, or while another delivery's pass is force-cancelling one of its runs.
	storeRetry = 5 * time.Second
	// attemptTries is how many times a pass records its attempt of one run's force-cancel
	// (RecordAttempt) before it leaves the event to its next pass: each refusal is a row another
	// pass changed since this one read it, which this one acts on as it stands before it records
	// again.
	attemptTries = 3
	// purgeEvery is the least time between two retention purges of one process (Purge). A purge
	// runs only in a pass, so the tables grow only while events arrive and are purged then.
	purgeEvery = time.Hour
	// recordTimeout bounds each write made past the end of the pass's context: the record of a
	// force-cancel's answer, so an answer GitHub gave is kept, and the pass's last record of its
	// event (finish), so a pass that shutdown ends still releases its event; and the release of
	// the events a stopping worker left waiting (ReleaseWaiting).
	recordTimeout = 10 * time.Second
)

const caller = "merge_group_cancel"

// errStopped ends a pass whose claim on its event has expired as it last confirmed it, or that
// another pass has taken: the pass makes no further request and no further write but its release.
var errStopped = errors.New("the pass no longer holds the event's claim")

// errDeadline is an event whose deadline (eventBudget) passed before the pass could decide it.
var errDeadline = errors.New("the event's deadline passed before the pass could decide it")

// errShutdown ends a pass whose process is stopping (pass.stopping): the pass sends no further
// request, decides nothing on what it read so far, and releases the event due at once for another
// process to resume.
var errShutdown = errors.New("the process is stopping")

// Worker is the merge-group cancel's claiming worker: one pass at start, then one on each wake of
// Channel and at each due time a pass returned (Run). A pass claims the due open events one at a
// time (Claim), each durably before any GitHub request, works each, and returns the earliest time
// it can claim an open event (NextDue).
//
// The durable claim is the one exclusion between processes: the loop takes no lease. Every claim,
// renewal and record is one statement on DB, and no transaction or connection is held across a
// GitHub request or a wait. While a pass works an event, a renewal beside it extends the claim on
// a hold mark of its own (store.ForConcurrentRead). Each request ends by the earlier of the
// claim's request deadline, as last confirmed, and the event's deadline, and the client's own
// request timeout bounds it too; a pass whose claim has expired or been taken starts no further
// request, so a renewal that comes late ends in a hand-over once the old claim and its request
// deadline have passed, never in a second call.
//
// A pass that defers its event to a later due time (a read of the asking run or of the removed
// branch again, the second snapshot, a store statement tried again, a rate limit's end) leaves it
// waiting under its claim for this worker (Wait), the claim and its request deadline lasting the
// claim span past that time, so while this worker is healthy no other worker takes the event, and
// the next pass of this worker takes it back at that time (Claim). Its process stopping, the
// worker releases every event it left waiting (Run); a worker that stops with no release leaves
// each to another worker once its claim and request deadline have passed.
//
// A checks_requested event finds its own merge_group run by its branch and head, lists the
// unfinished merge-group runs and the unfinished replacement dispatches on queue branches, and
// hands them to mergegroupcancel.DecideStarted; a destroyed event reads the removed branch and its
// base twice, ten seconds apart, once the branch no longer names the destroyed head, lists the
// runs of that head, compares each unfinished head with the base, and hands them to
// mergegroupcancel.DecideRemoval. The decision is the shared one, never a rule of the worker's
// own. Each force-cancel the decision gives is recorded attempting before its POST, a
// compare-and-set on the run's row as the pass read it (RecordAttempt), and its answer after it
// (RecordAnswer): a 202 or a 409 is never asked again.
type Worker struct {
	// DB is the shared pool every statement goes to: a *store.Pool in a deployment.
	DB DB
	// GitHub is the cancel App's own client (githubapp.NewCancelClient): every read and every
	// force-cancel goes through it, never through the primary App's client.
	GitHub *githubapp.CancelClient
	// Entries are DISPATCH_MERGE_GROUP_CANCELS's. An event of an entry no longer listed is handed
	// off with no request.
	Entries []Entry
	// Wake is the listener hub's wake on Channel (pglisten.Hub.Wake), which RecordEvent notifies.
	Wake <-chan struct{}
	// Clock is the clock every pass reads and every due time is on; nil is clock.Real.
	Clock clock.Clock
	// Log is where the worker writes its lines; nil is the default logger.
	Log *slog.Logger

	// claimSpan and renewEvery are defaultClaimSpan and defaultRenewEvery unless a test set
	// others (export_test.go).
	claimSpan, renewEvery time.Duration

	mu sync.Mutex
	// id is the worker's own identity, which the events it leaves waiting wait for (Wait), drawn
	// on first use (identity): one for the worker's life, so its passes take back those events and
	// no other worker's.
	id string
	// purgeAt is when this process's next retention purge is due.
	purgeAt time.Time
	// scopes is the expiry of the last token of each repository and permission set whose scope
	// line was written, so a token is described once however many events use it.
	scopes map[string]time.Time
}

// Run runs the worker until ctx ends: a pass at once, then on each wake and at each due time a
// pass returned, never two passes closer than passGap (duty.RunWoken, with no lease). Once ctx
// has ended and the last pass has returned, it releases the events the worker left waiting
// (ReleaseWaiting), past the end of ctx and bounded by recordTimeout, so a worker of another
// process takes each at its due time.
func (w *Worker) Run(ctx context.Context) {
	tracked := store.WithTransactionTracking(ctx)
	duty.RunWoken(tracked, duty.WokenLoop{
		Wake: w.Wake, MinGap: passGap, Clock: w.Clock, Pass: w.Pass,
	})
	releasing, cancel := context.WithTimeout(context.WithoutCancel(tracked), recordTimeout)
	defer cancel()
	released, err := ReleaseWaiting(releasing, w.DB, w.identity())
	switch {
	case err != nil:
		w.log().Error("dispatch: merge group cancel: release the events this worker left waiting", "error", err)
	case released > 0:
		w.log().Info("dispatch: merge group cancel: the process is stopping; the events this worker left waiting are released for another process to take at their due times",
			"events", released)
	}
}

// Pass claims and works every due open event, one at a time, and answers the earliest time the
// worker can claim an open event next, or the zero time when none is open. A store statement that
// fails asks for the next pass storeRetry on.
func (w *Worker) Pass(ctx context.Context) time.Time {
	c := w.clock()
	w.purgeRetained(ctx, c.Now())
	worked := map[int64]bool{}
	for ctx.Err() == nil {
		now := c.Now()
		span := w.span()
		claimed, ok, err := Claim(ctx, w.DB, w.identity(), now, now.Add(span), now.Add(span))
		if err != nil {
			if ctx.Err() != nil {
				return time.Time{}
			}
			w.log().Error("dispatch: merge group cancel: claim a due event", "error", err)
			return now.Add(storeRetry)
		}
		if !ok {
			break
		}
		if worked[claimed.ID] && claimed.PreviousOwner == "" {
			// Due again within this pass, at a due time its work set that has come already:
			// leave it waiting for the next pass, still held for this worker, rather than spin on
			// it. An event this pass took over from an expired claim is worked, whatever came
			// before: its takeover marks the force-cancels left attempting unknown.
			next := now.Add(storeRetry)
			if err := Wait(ctx, w.DB, claimed.ID, claimed.Owner, w.identity(), Progress{NextDueAt: next}, next.Add(span)); err != nil {
				w.log().Error("dispatch: merge group cancel: leave an event due again waiting", "event_id", claimed.ID, "error", err)
			}
			return next
		}
		worked[claimed.ID] = true
		w.work(ctx, claimed)
	}
	next, ok, err := NextDue(ctx, w.DB, w.identity())
	if err != nil {
		if ctx.Err() != nil {
			return time.Time{}
		}
		w.log().Error("dispatch: merge group cancel: read when the next event falls due", "error", err)
		return c.Now().Add(storeRetry)
	}
	if !ok {
		return time.Time{}
	}
	return next
}

func (w *Worker) clock() clock.Clock {
	if w.Clock == nil {
		return clock.Real()
	}
	return w.Clock
}

func (w *Worker) log() *slog.Logger {
	if w.Log == nil {
		return slog.Default()
	}
	return w.Log
}

func (w *Worker) span() time.Duration {
	if w.claimSpan > 0 {
		return w.claimSpan
	}
	return defaultClaimSpan
}

func (w *Worker) renewal() time.Duration {
	if w.renewEvery > 0 {
		return w.renewEvery
	}
	return defaultRenewEvery
}

func (w *Worker) identity() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.id == "" {
		w.id = uuid.NewString()
	}
	return w.id
}

func (w *Worker) listed(e Event) bool {
	return slices.Contains(w.Entries, Entry{Repo: e.Repo, Workflow: e.Workflow})
}

// purgeRetained deletes the events and calls past Retention (Purge), at most once per purgeEvery
// in this process.
func (w *Worker) purgeRetained(ctx context.Context, now time.Time) {
	w.mu.Lock()
	due := !now.Before(w.purgeAt)
	if due {
		w.purgeAt = now.Add(purgeEvery)
	}
	w.mu.Unlock()
	if !due {
		return
	}
	events, calls, err := Purge(ctx, w.DB, now)
	switch {
	case err != nil && ctx.Err() == nil:
		w.log().Error("dispatch: merge group cancel: purge the events and calls past their retention", "retention", Retention, "error", err)
	case events > 0 || calls > 0:
		w.log().Info("dispatch: merge group cancel: purged the events and calls past their retention", "retention", Retention, "events", events, "calls", calls)
	}
}

// logScope writes the safe line naming a token's repository, permissions and expiry, never the
// token, once for each token: a token whose expiry this process described already is not
// described again.
func (w *Worker) logScope(log *slog.Logger, repo, permissions string, expires time.Time) {
	key := repo + " " + permissions
	w.mu.Lock()
	if w.scopes == nil {
		w.scopes = map[string]time.Time{}
	}
	described := w.scopes[key].Equal(expires)
	w.scopes[key] = expires
	w.mu.Unlock()
	if !described {
		log.Info("dispatch: merge group cancel token scope", "token_repository", repo, "permissions", permissions, "expires_at", expires)
	}
}

// pass is the work of one claimed event.
type pass struct {
	w           *Worker
	ev          Event
	token       string
	owner, name string
	clock       clock.Clock
	log         *slog.Logger
	hold        *hold
	// process is the context Worker.work was given, which ends as the process stops. The hold's
	// ends then too, and also once the claim is lost, so only process tells a shutdown apart.
	process context.Context
	// deadline is the event's: eventBudget after its receipt.
	deadline time.Time
}

func (p *pass) stopping() bool {
	return p.process.Err() != nil
}

// disposition is how finish records a pass's work of its event: every result has exactly one.
type disposition int

const (
	// dispositionWait leaves the event waiting for its next due time (result.next) under the
	// pass's claim, which lasts the claim span past that time, for the pass's worker (Wait).
	dispositionWait disposition = iota
	// dispositionDecide decides the event (result.outcome).
	dispositionDecide
	// dispositionLost is a pass whose claim expired as it last confirmed it, or that another pass
	// took: it makes no further request, and finish releases the claim only where no other pass
	// holds it.
	dispositionLost
	// dispositionRelease is a pass whose process is stopping (shutdown): it releases the event at
	// result.next, due at once, rather than leave it waiting for its worker.
	dispositionRelease
	// dispositionLapse is a pass that could not settle a force-cancel row left attempting, its own
	// or a taken-over pass's (lapse), even while its process stops: it neither releases nor
	// decides the event, either of which would forget its owner token, nor leaves it waiting,
	// which would let its own worker take it back as no takeover; so the next claim, once the
	// claim's expiry and request deadline have passed, is a takeover whose MarkUnknown marks that
	// row unknown.
	dispositionLapse
)

// result is what a pass's work of an event came to: its disposition, which alone chooses how
// finish records it, and the progress the pass made, which finish persists or names whatever the
// disposition.
type result struct {
	disposition disposition
	// outcome is the decision of a pass that decides (dispositionDecide), and why the reason
	// finish's line gives.
	outcome Outcome
	why     string
	// next is the time the event is next due, where the pass leaves it waiting or releases it.
	next time.Time
	// first and second are the event's snapshots, persisted where the event does not hold them
	// yet; last is a read of the branch alone that is no snapshot, kept for the outcome line.
	first, second, last *RefSnapshot
	asking              *runSeen
	answers             []string
}

// runSeen is the asking run as the outcome line names it.
type runSeen struct {
	ID        int64
	CreatedAt time.Time
}

// work works one claimed event and records what came of it.
func (w *Worker) work(ctx context.Context, claimed Claimed) {
	ev := claimed.Event
	reason := ev.Reason
	if reason == "" {
		reason = "absent"
	}
	p := &pass{
		w: w, ev: ev, token: ev.Owner, clock: w.clock(), process: ctx, deadline: ev.ReceivedAt.Add(eventBudget),
		log: w.log().With("event_id", ev.ID, "delivery_guid", ev.GUID, "action", string(ev.Action), "repo", ev.Repo,
			"workflow", ev.Workflow, "head_ref", ev.HeadRef, "head_sha", ev.HeadSHA, "reason", reason, "received_at", ev.ReceivedAt),
	}
	p.owner, p.name, _ = strings.Cut(ev.Repo, "/")
	tagged := githubrate.WithCaller(ctx, caller)
	p.hold = p.startHold(tagged)
	if claimed.PreviousOwner != "" {
		if r, ended := p.takeOver(ctx, claimed.PreviousOwner); ended {
			p.finish(ctx, r)
			return
		}
	}
	p.finish(ctx, p.run(p.hold.ctx))
}

// takeOver marks unknown each force-cancel the pass whose claim this one took over left
// attempting (MarkUnknown): whether GitHub took it is not known, so the decision's call of that
// run reads the run before it asks again (act). It answers true, with the result finish records,
// where the pass ends there: its claim lost, or the mark failed, where the pass leaves its claim
// to lapse (lapse), so the next claim takes the event over again and marks those rows. It answers
// false where the pass goes on to work the event (run).
func (p *pass) takeOver(ctx context.Context, previous string) (result, bool) {
	calls, err := MarkUnknown(ctx, p.w.DB, p.ev.ID, p.token)
	switch {
	case errors.Is(err, ErrNotOwner):
		return result{disposition: dispositionLost}, true
	case err != nil:
		p.log.Error("dispatch: merge group cancel: mark the force-cancels a taken-over pass left attempting unknown", "error", err)
		return p.lapse(result{}, "the force-cancels the taken-over pass left attempting could not be marked unknown"), true
	}
	p.log.Info("dispatch: merge group cancel: took the event over from a pass whose claim and request deadline had passed",
		"previous_owner", previous, "unknown_attempts", len(calls))
	for _, call := range calls {
		p.log.Warn("dispatch: merge group cancel: the earlier force-cancel's result is unknown; the run is read before it is asked again",
			"run_id", call.RunID, "attempted_at", call.AttemptedAt, "attempt_owner", call.Owner)
	}
	return result{}, false
}

func (p *pass) run(ctx context.Context) result {
	switch {
	case !p.w.listed(p.ev):
		return result{disposition: dispositionDecide, outcome: OutcomeHandedOff, why: "no DISPATCH_MERGE_GROUP_CANCELS entry names the event's repository and workflow"}
	case p.owner == "" || p.name == "":
		return result{disposition: dispositionDecide, outcome: OutcomeHandedOff, why: "the event's repository is no owner/name"}
	case p.ev.Action == ChecksRequested:
		return p.started(ctx)
	case p.ev.Action == Destroyed:
		return p.removed(ctx)
	}
	return result{disposition: dispositionDecide, outcome: OutcomeHandedOff, why: fmt.Sprintf("the cancel acts on no %q event", p.ev.Action)}
}

// finish records r by its disposition: the decision; or the progress and the event left waiting
// for its next due time under the pass's claim, which lasts the claim span past that time, for
// the pass's worker (Wait); or, where the process is stopping, the progress and the release of
// the claim; or, where the claim was lost, its release, which a pass that took the event refuses.
// It writes the event's outcome line or its progress line. Its writes outlast the pass's context,
// bounded by recordTimeout, so a pass its process's shutdown ends still releases its event at
// once. A pass that leaves its claim to lapse persists the snapshots it took, which keeps its
// owner token, and neither releases, decides nor leaves waiting the event.
func (p *pass) finish(ctx context.Context, r result) {
	p.hold.stop()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := p.clock.Now()
	progress := func(next time.Time) Progress { return Progress{NextDueAt: next, First: r.first, Second: r.second} }
	persist := func(next time.Time) error {
		return Persist(ctx, p.w.DB, p.ev.ID, p.token, progress(next))
	}
	waits := func() {
		p.log.Info("dispatch: merge group cancel waits", "next_due_at", r.next, "why", r.why,
			"first_snapshot", snapshotAttr(r.first), "second_snapshot", snapshotAttr(r.second), "last_read", snapshotAttr(r.last))
	}
	var err error
	switch r.disposition {
	case dispositionLapse:
		if r.first != nil || r.second != nil {
			if err := persist(now); err != nil {
				p.log.Error("dispatch: merge group cancel: persist the snapshots of an event whose claim is left to lapse", "error", err)
			}
		}
		p.log.Warn("dispatch: merge group cancel: the claim is left to lapse, with the event neither released nor decided, so the pass that takes it over once the claim and its request deadline have passed marks the force-cancels left attempting unknown",
			"why", r.why, "claim_expires_at", p.hold.expiry(), "answers", r.answers)
		return
	case dispositionLost:
		if err := Release(ctx, p.w.DB, p.ev.ID, p.token); err != nil && !errors.Is(err, ErrNotOwner) {
			p.log.Error("dispatch: merge group cancel: release an event whose claim was lost", "error", err)
		}
		p.outcomeLine(r, "stopped", "the pass's claim expired or another pass took the event, so it makes no further request")
		return
	case dispositionDecide:
		if r.first != nil || r.second != nil {
			err = persist(now)
		}
		if err == nil {
			err = Decide(ctx, p.w.DB, p.ev.ID, p.token, now, r.outcome)
		}
		if err == nil {
			p.outcomeLine(r, string(r.outcome), r.why)
			return
		}
	case dispositionRelease:
		if err = persist(r.next); err == nil {
			err = Release(ctx, p.w.DB, p.ev.ID, p.token)
		}
		if err == nil {
			waits()
			return
		}
	case dispositionWait:
		if err = Wait(ctx, p.w.DB, p.ev.ID, p.token, p.w.identity(), progress(r.next), r.next.Add(p.w.span())); err == nil {
			waits()
			return
		}
	}
	if errors.Is(err, ErrNotOwner) {
		p.outcomeLine(r, "stopped", "another pass took the event before this one recorded its work")
		return
	}
	p.log.Error("dispatch: merge group cancel: record the work of an event", "outcome", r.outcome, "next_due_at", r.next, "error", err)
}

func (p *pass) outcomeLine(r result, outcome, why string) {
	attrs := []any{"outcome", outcome, "why", why, "answers", r.answers,
		"first_snapshot", snapshotAttr(r.first), "second_snapshot", snapshotAttr(r.second), "last_read", snapshotAttr(r.last)}
	if r.asking != nil {
		attrs = append(attrs, "asking_run_id", r.asking.ID, "asking_run_created_at", r.asking.CreatedAt)
	}
	p.log.Info("dispatch: merge group cancel outcome", attrs...)
}

// snapshotAttr is s as a log value: its time, the branch's commit ("gone" where the branch was
// gone) and the base's ("unknown" where its read listed none), or "none".
func snapshotAttr(s *RefSnapshot) slog.Value {
	if s == nil {
		return slog.StringValue("none")
	}
	branch, base := s.Branch, s.Base
	if branch == "" {
		branch = "gone"
	}
	if base == "" {
		base = "unknown"
	}
	return slog.GroupValue(slog.Time("at", s.At), slog.String("branch", branch), slog.String("base", base))
}

// hold is a pass's claim on its event as the pass last confirmed it, renewed beside the pass's
// work. ctx ends once the claim is lost and once the pass stops the hold, which ends any request
// in flight.
type hold struct {
	ctx    context.Context
	cancel context.CancelFunc
	quit   chan struct{}
	done   sync.WaitGroup

	mu sync.Mutex
	// until and ends are the claim's expiry and its request deadline as the claim or the last
	// renewal that succeeded wrote them, and lost is a renewal another pass refused.
	until, ends time.Time
	lost        bool
}

// startHold holds the pass's claim and starts its renewal, every renewal interval, each one
// statement on a hold mark of its own (store.ForConcurrentRead), taken here while the pass holds
// no connection, so a renewal and a statement of the pass never share a mark.
func (p *pass) startHold(ctx context.Context) *hold {
	h := &hold{until: p.ev.ClaimExpiresAt, ends: p.ev.RequestDeadline, quit: make(chan struct{})}
	h.ctx, h.cancel = context.WithCancel(ctx)
	renewing, err := store.ForConcurrentRead(ctx)
	if err != nil {
		p.log.Error("dispatch: merge group cancel: the claim cannot be renewed beside the pass; it lasts its span", "claim_expires_at", h.until, "error", err)
		return h
	}
	h.done.Go(func() { p.renew(renewing, h) })
	return h
}

// renew renews the claim every renewal interval until the hold stops. A renewal another pass
// refused, or one that came after the claim expired, loses the hold and ends its requests; a
// renewal that failed otherwise leaves the claim as last confirmed, so the pass stops at its
// expiry.
func (p *pass) renew(ctx context.Context, h *hold) {
	timer := p.clock.NewTimer(p.w.renewal())
	defer timer.Stop()
	for {
		select {
		case <-h.quit:
			return
		case <-timer.C():
		}
		now := p.clock.Now()
		until := now.Add(p.w.span())
		err := Renew(ctx, p.w.DB, p.ev.ID, p.token, now, until, until)
		h.mu.Lock()
		switch {
		case err == nil:
			h.until, h.ends = later(h.until, until), later(h.ends, until)
		case errors.Is(err, ErrNotOwner):
			h.lost = true
		}
		h.mu.Unlock()
		switch {
		case errors.Is(err, ErrNotOwner):
			p.log.Warn("dispatch: merge group cancel: the claim was lost; the pass makes no further request", "error", err)
			h.cancel()
			return
		case err != nil:
			p.log.Warn("dispatch: merge group cancel: renew the claim", "claim_expires_at", h.expiry(), "error", err)
		}
		timer.Reset(p.w.renewal())
	}
}

// stop ends the renewal and the hold's requests.
func (h *hold) stop() {
	select {
	case <-h.quit:
	default:
		close(h.quit)
	}
	h.done.Wait()
	h.cancel()
}

func (h *hold) expiry() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.until
}

// live answers the request deadline a request starting at now ends by, and false where none may
// start: the claim lost, or past its expiry or its request deadline as last confirmed.
func (h *hold) live(now time.Time) (time.Time, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lost || !now.Before(h.until) || !now.Before(h.ends) {
		return time.Time{}, false
	}
	return h.ends, true
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
