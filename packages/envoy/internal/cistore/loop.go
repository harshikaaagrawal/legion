package cistore

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/metrics"
)

// Publisher publishes a rendered summary envelope. *bus.Client satisfies this.
type Publisher interface {
	Publish(contracts.Envelope) error
}

// SummaryObserver receives scheduling decisions and completion on the summary-loop goroutine.
// SummaryScheduled names the record each decision was made on by its revision, the record the
// store's copy held a row of (cachedRecord), and precedes any resulting publication; only
// SummaryPassEnded witnesses that the whole pass, including verification and publication,
// finished, and with it the loop's work after the pass: the held gauge is set and the loop's
// timer armed for its next pass, if it has one. So a test that moves the loop's clock once
// SummaryPassEnded has come moves it past a timer already armed, never beside a loop still
// arming it. Callbacks must not block. WithSummaryObserver opts a store in.
type SummaryObserver interface {
	SummaryScheduled(key string, revision uint64, reason string)
	SummaryPassEnded()
}

// StartSummaryLoop runs the summary loop in a background goroutine until ctx is
// cancelled. Each pass emits one `pr.<n>.checks` envelope, carrying its SHA, for
// each commit of a pull request that has been quiet, none of whose recorded
// suites holds it (settlementReady) and all of whose check runs are terminal - the pull
// request's current head or not: a head whose push carried GitHub's skip-checks
// trailer runs no CI, so the settlement that stands for it is the earlier
// head's, which can settle after the new head arrives. Consumers decide which
// SHA a settlement stands for. A record a head-gated listener left terminal and
// unsettled settles only within the handover grace (due, legacyBacklog). held is
// set at each pass to how many such records the pass held back (backlogHeld).
// A record the loop does not settle - one not ready, or a head-gated
// listener's leftover it holds back - is named in one log line once it has had
// no event for heldAfter, and again only when its snapshot or its hold changes
// (oweHeldLocked, logOwed); each settlement published is logged too (settle).
// The store's CAS makes the loop idempotent across replicas.
//
// Passes run only at the instants start + k*tick, where start is when the loop
// started. The first runs at k = 1 and looks at every cached record; each later
// one runs only at an instant by which a cached record changed (the store's
// change feed) or a record the loop waits on fell due (its debounce ran out, its
// claim went stale, its handover grace ended, or it was held for heldAfter).
// With nothing changed and nothing due the loop arms no timer. A record is
// attempted at the first instant at or after it falls due, and looked at again
// at the next instant after each attempt, so an attempt that did not settle it
// is retried there. A store feeds one loop at a time (attachSummary): the loop
// detaches from it once its context ends and its pass in flight returns, and
// then closes the channel StartSummaryLoop returns; a loop started on the store
// after that starts afresh.
func StartSummaryLoop(ctx context.Context, store *Store, pub Publisher, debounce, tick time.Duration, held *metrics.Gauge, logger *logging.Logger) <-chan struct{} {
	if tick <= 0 {
		// A non-positive tick has no grid; it panics in the caller, as time.NewTicker does.
		panic("cistore: non-positive tick for StartSummaryLoop")
	}
	wake := store.attachSummary()
	go store.keepExpiry(ctx)
	clk := store.clock
	start := clk.Now()
	z := newSummarizer(store, debounce)
	z.observer = store.summaryObserver
	backlog := &backlogHeld{gauge: held}
	done := make(chan struct{})
	go func() {
		defer close(done)
		// armed is the k of the instant start + k*tick the timer is set for, 0 while it is stopped.
		armed := int64(1)
		timer := clk.NewTimer(tick)
		arm := func(k int64) {
			armed = k
			timer.ResetAt(start.Add(time.Duration(k) * tick))
		}
		for {
			select {
			case <-ctx.Done():
				timer.Stop()
				store.detachSummary()
				return
			case <-wake:
				if k := int64(clk.Now().Sub(start)/tick) + 1; armed == 0 || k < armed {
					arm(k)
				}
			case <-timer.C():
				// passed is the k of the instant the pass stands at: the one the timer was set
				// for, or the last one the clock has reached when the timer fired past it, as an
				// arm for an instant the clock had already reached fires, so the instant the pass
				// arms next is after the one it ran at.
				now := clk.Now()
				passed := max(armed, int64(now.Sub(start)/tick))
				armed = 0
				count, next, ok := z.pass(pub, logger, now.UnixMilli())
				backlog.observe(count, logger)
				if ok {
					arm(max(passed+1, gridIndexAtOrAfter(clk.Now(), start, tick, next)))
				}
				if z.observer != nil {
					z.observer.SummaryPassEnded()
				}
			}
		}
	}()
	return done
}

// expiryRetry is how long the expiry sweep waits before it asks the bucket's MaxAge again after a
// read that did not answer, and expirySweep how long it waits between two sweeps once it has one:
// MaxAge is days, so an hour holds a row no longer than that past its record's expiry.
const (
	expiryRetry = 30 * time.Second
	expirySweep = time.Hour
)

// keepExpiry is the store's expiry sweep, which the summary loop starts and its context ends. It
// reads the bucket's MaxAge (learnMaxAge) off the listener's start path, asking again each
// expiryRetry until a read answers, and drops no row for its age until one has (Store.expired);
// then each expirySweep it reads MaxAge again and drops every expired row (sweepExpired). A read
// that fails is logged at WARN, and a MaxAge already read stays in force.
func (s *Store) keepExpiry(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if err := s.learnMaxAge(); err != nil {
			if s.maxAge.Load() == 0 {
				s.logger.Warn("cistore did not read the CI bucket's MaxAge; it drops no expired row until a read answers",
					slog.String("error", err.Error()))
			} else {
				s.logger.Warn("cistore did not read the CI bucket's MaxAge again; it keeps the MaxAge it read before",
					slog.Int64("max_age_ms", s.maxAge.Load()), slog.String("error", err.Error()))
			}
		}
		if s.maxAge.Load() == 0 {
			timer.Reset(expiryRetry)
			continue
		}
		s.sweepExpired()
		timer.Reset(expirySweep)
	}
}

// gridIndexAtOrAfter returns the least k for which start + k*tick is at or after the clock
// millisecond at, which it places on the monotonic clock by its distance from now.
func gridIndexAtOrAfter(now, start time.Time, tick time.Duration, at int64) int64 {
	since := now.Add(time.Duration(at-now.UnixMilli()) * time.Millisecond).Sub(start)
	k := int64(since / tick)
	if time.Duration(k)*tick < since {
		k++
	}
	return k
}

// backlogHeld reports the records a head-gated listener left that the summary loop holds back
// (verdictHeld): its gauge is set to each pass's count, and the first pass that holds any logs the
// count once, at INFO. The loop does not wait for the CI cache to load (cmd/listener starts it
// before the cache is ready), so that first count is a floor, and the line says "at least".
type backlogHeld struct {
	gauge  *metrics.Gauge
	logged bool
}

func (b *backlogHeld) observe(held int, logger *logging.Logger) {
	b.gauge.Set(int64(held))
	if held > 0 && !b.logged {
		b.logged = true
		logger.Info("checks held back a head-gated listener's unsettled records, at least", slog.Int("records", held))
	}
}

// claimFresh reports whether r carries a claim of its own generation made within its window of
// now (claimWindow: 2*debounce, longer for a claim waiting for a GitHub read), which no pass
// reclaims. A claim of an older generation is never fresh.
func claimFresh(r cachedRecord, now int64, debounce time.Duration) bool {
	return r.Claim != nil &&
		r.Claim.Generation == r.Generation &&
		r.Claim.ClaimedAt >= now-claimWindow(r.Claim, debounce).Milliseconds()
}

// heldAfter is how long after its last event a record the loop does not settle waits before the
// loop names what holds it (oweHeldLocked): a record that is not ready (verdictStuck), and a
// head-gated listener's leftover the loop holds back (verdictHeld). Ten minutes is the default idle
// release of an issue pod (the daemon's runtime.kubernetes.idle_release), so a head the listener
// holds is named before its worker's pod goes.
const heldAfter = 10 * time.Minute

// heldLineAt is the millisecond from which the loop names what holds r: heldAfter past its last
// event.
func heldLineAt(r cachedRecord) int64 {
	return r.LastEventAt + heldAfter.Milliseconds()
}

// verdict is what a pass does with a record (schedule).
type verdict int

const (
	// verdictIdle: the record is settled, and only a change makes it otherwise.
	verdictIdle verdict = iota
	// verdictWait: the record's verdict changes at a later millisecond.
	verdictWait
	// verdictHeld: the record is unsettled, ready and a head-gated listener's leftover
	// (legacyBacklog), which only a change makes otherwise.
	verdictHeld
	// verdictStuck: the record is unsettled, not ready (settlementReady) and has been quiet for
	// heldAfter, which only a change makes otherwise: the pass names what holds it and files it
	// idle.
	verdictStuck
	// verdictAttempt: the pass tries to settle the record now.
	verdictAttempt
)

// scheduleReason is why a record is idle, waiting, held, stuck or attempted. Its verdict is
// derived in one place so the observer cannot report a reason inconsistent with the action.
type scheduleReason uint8

const (
	reasonIdle scheduleReason = iota
	reasonRetry
	reasonNotReady
	reasonDebounce
	reasonHeld
	reasonStuck
	reasonClaim
	reasonVerify
	reasonAttempt
)

func (r scheduleReason) verdict() verdict {
	switch r {
	case reasonIdle:
		return verdictIdle
	case reasonRetry, reasonNotReady, reasonDebounce, reasonClaim, reasonVerify:
		return verdictWait
	case reasonHeld:
		return verdictHeld
	case reasonStuck:
		return verdictStuck
	case reasonAttempt:
		return verdictAttempt
	default:
		panic("cistore: unknown scheduling reason")
	}
}

func (r scheduleReason) String() string {
	switch r {
	case reasonIdle:
		return "idle"
	case reasonRetry:
		return "retry"
	case reasonNotReady:
		return "not-ready"
	case reasonDebounce:
		return "debounce"
	case reasonHeld:
		return "held"
	case reasonStuck:
		return "stuck"
	case reasonClaim:
		return "claim"
	case reasonVerify:
		return "verify"
	case reasonAttempt:
		return "attempt"
	}
	return "unknown"
}

// schedule returns the reason for st's scheduling decision at now, in wall-clock milliseconds,
// and, for a reason whose verdict is verdictWait, the first millisecond the decision changes.
// A record is attempted exactly when it is due and carries no fresh claim, held exactly when
// unsettled, ready and legacyBacklog holds it, and stuck when unsettled, not ready and quiet
// for heldAfter (heldLineAt); an
// unsettled record that is not ready waits until then, and so does one given up (verifyStopped)
// until its backoff runs out.
func schedule(st cachedRecord, now int64, debounce time.Duration) (scheduleReason, int64) {
	if st.SettledEmitted {
		return reasonIdle, 0
	}
	if verifyStopped(st, now) {
		// The settlement episode was given up unanswered (giveUp): the next starts once its
		// backoff runs out, and after a give-up for good only a change of the record starts one.
		if st.VerifyRetryAt == 0 {
			return reasonIdle, 0
		}
		return reasonRetry, st.VerifyRetryAt
	}
	if !st.ready {
		if at := heldLineAt(st); now < at {
			return reasonNotReady, at
		}
		return reasonStuck, 0
	}
	if d := st.LastEventAt + debounce.Milliseconds(); now < d {
		return reasonDebounce, d
	}
	if legacyBacklog(st, now, debounce) {
		return reasonHeld, 0
	}
	if claimFresh(st, now, debounce) {
		at := st.Claim.ClaimedAt + claimWindow(st.Claim, debounce).Milliseconds() + 1
		if g := st.LastEventAt + (debounce + handoverGrace).Milliseconds(); st.Schema == 0 && g < at {
			at = g
		}
		if st.Claim.Verify {
			return reasonVerify, at
		}
		return reasonClaim, at
	}
	return reasonAttempt, 0
}

// queueEntry is a record's entry in the summarizer's queue: the pass at or after at (wall-clock
// milliseconds) looks at key again.
type queueEntry struct {
	at  int64
	key string
}

// deadlineQueue is a min-heap of queue entries ordered by (at, key), with one entry per key;
// index holds each queued key's position. It implements heap.Interface.
type deadlineQueue struct {
	entries []queueEntry
	index   map[string]int
}

func (q *deadlineQueue) Len() int { return len(q.entries) }

func (q *deadlineQueue) Less(i, j int) bool {
	a, b := q.entries[i], q.entries[j]
	return a.at < b.at || a.at == b.at && a.key < b.key
}

func (q *deadlineQueue) Swap(i, j int) {
	q.entries[i], q.entries[j] = q.entries[j], q.entries[i]
	q.index[q.entries[i].key] = i
	q.index[q.entries[j].key] = j
}

func (q *deadlineQueue) Push(x any) {
	entry := x.(queueEntry)
	q.index[entry.key] = len(q.entries)
	q.entries = append(q.entries, entry)
}

func (q *deadlineQueue) Pop() any {
	last := len(q.entries) - 1
	entry := q.entries[last]
	q.entries[last] = queueEntry{}
	q.entries = q.entries[:last]
	delete(q.index, entry.key)
	return entry
}

// set queues key at at, in place of its entry if it has one.
func (q *deadlineQueue) set(key string, at int64) {
	if i, ok := q.index[key]; ok {
		q.entries[i].at = at
		heap.Fix(q, i)
		return
	}
	heap.Push(q, queueEntry{at: at, key: key})
}

// remove drops key's entry, if it has one.
func (q *deadlineQueue) remove(key string) {
	if i, ok := q.index[key]; ok {
		heap.Remove(q, i)
	}
}

// summarizer is the summary loop's view of one store: the records waiting on time, queued by the
// millisecond their verdict changes, the records it holds back, and what it last named of each
// record it holds. Every other cached record is idle until the store's change feed names it. A
// store feeds one summarizer at a time (attachSummary).
type summarizer struct {
	store    *Store
	debounce time.Duration
	// Nil leaves the production scheduling path unobserved.
	observer SummaryObserver

	// mu guards the fields below. No pass holds it, or the store's lock, while it settles a record
	// or reads one from the bucket.
	mu    sync.Mutex
	queue deadlineQueue
	held  map[string]struct{}
	// heldLogged holds, for each key whose held line was owed (oweHeldLocked), the record's
	// snapshot and the hold the line named, so the line is logged once for each. A key's entry is
	// dropped when its record settles or leaves the cache, and every entry when the cache is
	// emptied for a recreated bucket (takeChanges).
	heldLogged map[string]heldMark
	// owed holds the held lines filing owed (oweHeldLocked) and the pass has not logged yet: the
	// pass logs them once it has let mu go (logOwed), since each reads its record from the bucket.
	owed []owedLine
	// verifying holds the settlements this loop has claimed and asked Dispatch to verify, by key
	// (verify.go): each holds its claim while the record's VerifiedRev has not reached the claim's
	// one request. A wait is looked at when its record changes and when it falls due
	// (verifyWait.due), and is dropped once it publishes, its claim is gone or its episode is
	// given up (giveUp). Every wait goes when the cache is emptied for a recreated bucket, whose
	// records hold none of the claims.
	verifying map[string]verifyWait
	// reads holds, for each held record this loop asked Dispatch to read (oweReadLocked), the
	// snapshot it asked for, how often, and when it asks again (read_requests.go). A key's entry
	// is dropped when its record settles, leaves the cache or stops waiting on an end, and every
	// entry when the cache is emptied for a recreated bucket.
	reads map[string]readAsk
	// owedReads holds the read requests filing owed (oweReadLocked) and the pass has not written
	// yet: the pass writes them once it has let mu go (askOwedReads).
	owedReads []owedRead
}

// heldMark is what a held line was owed for (oweHeldLocked): the record's snapshot (State.Hash)
// and each hold the snapshot does not take. Whether a check has a run id is not one: the snapshot
// takes each check's run id.
type heldMark struct {
	snapshot                    [sha256.Size]byte
	overflowed, legacy, claimed bool
}

// owedLine is one held line owed: the key, the row it was filed by and the mark it was owed for.
type owedLine struct {
	key  string
	row  cachedRecord
	mark heldMark
}

func newSummarizer(store *Store, debounce time.Duration) *summarizer {
	return &summarizer{
		store:      store,
		debounce:   debounce,
		queue:      deadlineQueue{index: map[string]int{}},
		held:       map[string]struct{}{},
		heldLogged: map[string]heldMark{},
		verifying:  map[string]verifyWait{},
		reads:      map[string]readAsk{},
	}
}

// pass runs one pass at now (wall-clock milliseconds). It looks at each verify wait whose record
// changed or that is due (checkVerify), files each record the change feed names by its verdict,
// takes every queued record due by now, and attempts the due ones in key order, queueing each
// attempted record at now so the next pass looks at it again. A row whose record the bucket's MaxAge
// has expired reads as no row (Store.cached). Filing a record it holds past heldAfter logs what
// holds it, once (oweHeldLocked), after the pass's verify waits and settlements (logOwed), since
// each line reads its record from the bucket. It returns how many records it holds
// back (verdictHeld) and, when the queue or a verify wait is not empty, the earliest millisecond it
// has to run again.
func (z *summarizer) pass(pub Publisher, logger *logging.Logger, now int64) (held int, next int64, ok bool) {
	z.mu.Lock()
	keys, reset := z.store.takeChanges()
	if reset {
		z.queue = deadlineQueue{index: map[string]int{}}
		z.held = map[string]struct{}{}
		z.heldLogged = map[string]heldMark{}
		z.verifying = map[string]verifyWait{}
		z.reads = map[string]readAsk{}
	}
	var waits []string
	for key, wait := range z.verifying {
		if _, changed := keys[key]; changed || wait.due(now) {
			waits = append(waits, key)
		}
	}
	var batch []string
	for key := range keys {
		if _, attempt := z.fileLocked(key, now); attempt {
			batch = append(batch, key)
		}
	}
	for z.queue.Len() > 0 && z.queue.entries[0].at <= now {
		batch = append(batch, heap.Pop(&z.queue).(queueEntry).key)
	}
	z.mu.Unlock()

	sort.Strings(waits)
	for _, key := range waits {
		z.mu.Lock()
		wait, waiting := z.verifying[key]
		z.mu.Unlock()
		if waiting {
			z.checkVerify(pub, logger, key, wait, now)
		}
	}

	sort.Strings(batch)
	for _, key := range batch {
		z.mu.Lock()
		st, attempt := z.fileLocked(key, now)
		z.mu.Unlock()
		if !attempt {
			continue
		}
		z.settle(pub, logger, key, st, now)
		z.mu.Lock()
		delete(z.held, key)
		z.queue.set(key, now)
		z.mu.Unlock()
	}

	z.logOwed(logger)
	z.askOwedReads(logger, now)
	z.mu.Lock()
	defer z.mu.Unlock()
	if z.queue.Len() > 0 {
		next, ok = z.queue.entries[0].at, true
	}
	for _, wait := range z.verifying {
		if at := wait.dueAt(); !ok || at < next {
			next, ok = at, true
		}
	}
	return len(z.held), next, ok
}

// fileLocked reads key's cached row and files it by its verdict at now: a wait in the queue at the
// millisecond the verdict changes, a held record in held, an idle, stuck or uncached one in
// neither. A stuck record has its held line owed (oweHeldLocked) as it is filed. A held record is
// also queued at heldLineAt while that is ahead of now, a queue entry of its own since a held
// record waits on nothing else, and has its held line owed once it is not: so it stays in held,
// counted by backlogHeld, and is never attempted. For an attempt it returns the row and true, and
// files the key in neither.
func (z *summarizer) fileLocked(key string, now int64) (cachedRecord, bool) {
	z.queue.remove(key)
	delete(z.held, key)
	st, cached := z.store.cached(key)
	if !cached {
		delete(z.heldLogged, key)
		delete(z.reads, key)
		return cachedRecord{}, false
	}
	reason, at := schedule(st, now, z.debounce)
	if z.observer != nil {
		z.observer.SummaryScheduled(key, st.Revision, reason.String())
	}
	switch reason.verdict() {
	case verdictIdle:
		delete(z.heldLogged, key)
		delete(z.reads, key)
	case verdictWait:
		z.queue.set(key, at)
	case verdictStuck:
		z.oweHeldLocked(key, st)
		z.oweReadLocked(key, st, now)
	case verdictHeld:
		z.held[key] = struct{}{}
		if at := heldLineAt(st); now < at {
			z.queue.set(key, at)
		} else {
			z.oweHeldLocked(key, st)
		}
	case verdictAttempt:
		return st, true
	}
	return cachedRecord{}, false
}

// heldRunningNamed is how many of a held record's checks that are not terminal its held line
// names; running_count gives how many there are.
const heldRunningNamed = 20

// oweHeldLocked owes the held line of r, the row cached under key, once for each snapshot and hold
// (heldLogged): a record filed again with the snapshot and hold it was owed for owes nothing, so no
// tick or pass logs it twice, and a change of the hold alone owes it once more. The pass logs what
// is owed once it has let z.mu go (logOwed). Callers hold z.mu.
func (z *summarizer) oweHeldLocked(key string, r cachedRecord) {
	mark := heldMark{snapshot: r.snapshot, overflowed: r.Overflowed, legacy: r.Schema == 0, claimed: r.Claim != nil}
	if z.heldLogged[key] == mark {
		return
	}
	z.heldLogged[key] = mark
	z.owed = append(z.owed, owedLine{key: key, row: r, mark: mark})
}

// logOwed logs each held line owed (oweHeldLocked), from the record its row was made from, read
// whole from the stream's leader at the row's revision (storedAt), since the row keeps none of the
// runs and suites the line names (logHeld). A read that finds no record at that revision logs
// nothing: the leader holds every write, so the bucket has moved on from that revision, and the
// change that moved it files the key again; the mark the line was owed for is forgotten, so that
// filing owes the line afresh if the record still holds the head. A read that fails logs the line
// from the row alone, at WARN, naming the error.
func (z *summarizer) logOwed(logger *logging.Logger) {
	z.mu.Lock()
	owed := z.owed
	z.owed = nil
	z.mu.Unlock()
	for _, line := range owed {
		st, err := z.store.storedAt(line.key, line.row.Revision)
		if err == nil {
			logHeld(logger, line, st)
			continue
		}
		if errors.Is(err, nats.ErrKeyNotFound) {
			z.mu.Lock()
			if z.heldLogged[line.key] == line.mark {
				delete(z.heldLogged, line.key)
			}
			z.mu.Unlock()
			continue
		}
		logger.Warn("checks held a head", append(line.headFields(), slog.String("record_unread", err.Error()))...)
	}
}

// headFields are the fields of `checks held a head` that name the head and its holds, from the row
// the line was owed for and its mark: every such line carries them, whether it read the record
// whole (logHeld) or not (logOwed's record_unread). The record read at the row's revision is the
// one the row was made from, so its head, generation and overflow are the row's.
func (line owedLine) headFields() []slog.Attr {
	return []slog.Attr{
		slog.String("owner", line.row.Owner),
		slog.String("repo", line.row.Repo),
		slog.String("number", line.row.Number),
		slog.String("sha", line.row.SHA),
		slog.Uint64("generation", line.row.Generation),
		slog.Bool("overflowed", line.row.Overflowed),
		slog.Bool("legacy", line.mark.legacy),
		slog.Bool("claimed", line.mark.claimed),
	}
}

// logHeld logs `checks held a head`, the line that names what holds a head, owed as line, from st,
// the record line's row was made from: the head and its holds (headFields: overflowed, no schema --
// a head-gated listener's leftover, legacy -- and a claim held, the holds Hash does not take); the
// check count; each check that is not terminal as name:status (sorted, the first heldRunningNamed,
// and running_count); each suite that holds it (suiteHolds), sorted by id, as `<id> app=<app id>
// status=<status>`, with ` conclusion=<conclusion>` after every one that has a conclusion, whatever
// its status, so a workflow run waiting for approval reads `status=waiting
// conclusion=action_required` (approvalWaitStatus); and whether no check has a run id (no_run_id).
// It is WARN where the record holds a check and every one is terminal (every_check_finished, as
// terminal reads it), and INFO otherwise, which a long job and a lost completion both give.
func logHeld(logger *logging.Logger, line owedLine, st State) {
	running := make([]string, 0)
	for name, check := range st.Checks {
		switch classify(check) {
		case catRunning, catQueued:
			if check.Name != "" {
				name = check.Name
			}
			running = append(running, name+":"+check.Status)
		}
	}
	sort.Strings(running)
	runningCount := len(running)
	if runningCount > heldRunningNamed {
		running = running[:heldRunningNamed]
	}
	suiteIDs := make([]string, 0, len(st.Suites))
	for id, suite := range st.Suites {
		if suiteHolds(suite) {
			suiteIDs = append(suiteIDs, id)
		}
	}
	sort.Strings(suiteIDs)
	suites := make([]string, len(suiteIDs))
	for i, id := range suiteIDs {
		suite := st.Suites[id]
		suites[i] = fmt.Sprintf("%s app=%s status=%s", id, suite.AppID, suite.Status)
		if suite.Conclusion != "" {
			suites[i] += " conclusion=" + suite.Conclusion
		}
	}
	everyCheckFinished := len(st.Checks) > 0 && runningCount == 0
	level := slog.LevelInfo
	if everyCheckFinished {
		level = slog.LevelWarn
	}
	logger.LogEvent(level, "checks held a head", append(line.headFields(),
		slog.Int("checks", len(st.Checks)),
		slog.Bool("every_check_finished", everyCheckFinished),
		slog.Any("running", running),
		slog.Int("running_count", runningCount),
		slog.Any("suites", suites),
		slog.Bool("no_run_id", !hasCheckRunID(st)),
	)...)
}

// settle tries to settle the record cached under key at now, whose row is cached: it reclaims a
// stale claim, claims the record, and publishes and marks its settlement (publish). With verify on
// it publishes nothing yet: it writes the claim's verify request and leaves the claim waiting for
// Dispatch's answer (ask, checkVerify), which publishes it.
func (z *summarizer) settle(pub Publisher, logger *logging.Logger, key string, cached cachedRecord, now int64) {
	store, debounce := z.store, z.debounce
	if cached.Claim != nil {
		staleBefore := now - claimWindow(cached.Claim, debounce).Milliseconds()
		claimGeneration := cached.Claim.Generation
		reclaimed, err := store.ReclaimSettlement(key, claimGeneration, staleBefore)
		if err != nil {
			logger.Warn("checks reclaim failed", slog.String("error", err.Error()), slog.String("sha", cached.SHA))
			return
		}
		if !reclaimed {
			return
		}
	}

	state, claimed, err := store.ClaimSettlement(key, cached.Hash(), cached.Generation, now, debounce)
	if err != nil {
		logger.Warn("checks claim failed", slog.String("error", err.Error()), slog.String("sha", cached.SHA))
		return
	}
	if !claimed {
		return
	}
	if store.verify {
		z.ask(logger, key, state.head(), now, verifyWait{generation: state.Generation, hash: state.Hash(), since: now})
		return
	}
	z.publish(pub, logger, key, state.SHA, state.Generation, state.Hash(), 0, now)
}

// publishOutcome is how a publication ended (publish): it ended for good -- published, or refused
// or failed in a way that lets the claim go or never settles the head (publishEnded); the
// authorization point could not read the record, and the claim is still held (publishUnread); or
// the authorization point refused it on a fresh read of the record (publishRefused).
type publishOutcome int

const (
	publishEnded publishOutcome = iota
	publishUnread
	publishRefused
)

// publish publishes the settlement of key's record under the claim this loop holds, of generation
// and the snapshot hash, and marks it, releasing the claim when the publication fails, and answers
// how it ended. requested is the revision of the claim's one verify request
// (verifyWait.requested), which an answer must reach however late it comes, and zero where verify
// is off. The settlement is built from the record the authorization point (ClaimStillHeld) read
// fresh from the stream's leader and authorized, which refuses unless that record still holds the
// claim and, for a request, an answer at or past it; sha names the head in the line a failed read
// logs. A publication that succeeded logs `checks settlement published`, one INFO line naming the
// head, the generation and snapshot it settled, whether it superseded an earlier settlement of the
// record, and requested as `verify_request`, the revision of the claim's verify request,
// so a settlement that never became a role message is shown to have left the listener; a
// publication refused or failed logs no such line. A mark that did not apply (MarkSettled, whose
// decline the stream leader's read confirmed) logs `checks settlement not marked` at WARN: the
// claim it marks is gone, so another pass may publish the head again.
func (z *summarizer) publish(pub Publisher, logger *logging.Logger, key, sha string, generation uint64, snapshot string, requested uint64, now int64) publishOutcome {
	store := z.store
	state, held, err := store.ClaimStillHeld(key, generation, snapshot, requested, now, z.debounce)
	if err != nil {
		logger.Warn("checks claim verification failed", slog.String("error", err.Error()), slog.String("sha", sha))
		return publishUnread
	}
	if !held {
		return publishRefused
	}
	env, err := settlementEnvelope(state, contracts.NowMillis())
	if err != nil {
		logger.Error("checks payload failed", slog.String("error", err.Error()))
		return publishEnded
	}
	if err := env.Validate(); err != nil {
		logger.Error("checks invalid envelope", slog.String("error", err.Error()))
		if _, releaseErr := store.ReleaseClaim(key, state.Generation); releaseErr != nil {
			logger.Warn("checks release failed", slog.String("error", releaseErr.Error()), slog.String("sha", state.SHA))
		}
		return publishEnded
	}
	if err := pub.Publish(env); err != nil {
		if errors.Is(err, bus.ErrRefused) {
			// NATS refuses this settlement at every attempt, so the commit never settles from here: its
			// record is marked overflowed, as one past its bounds is, and the refusal logged once.
			logger.Error("checks settlement refused",
				slog.String("error", err.Error()),
				slog.String("topic", env.Topic),
				slog.String("sha", state.SHA),
			)
			if err := store.markOverflowed(key); err != nil {
				logger.Warn("checks overflow not recorded", slog.String("error", err.Error()), slog.String("sha", state.SHA))
			}
			return publishEnded
		}
		logger.Warn("checks publish failed",
			slog.String("error", err.Error()),
			slog.String("topic", env.Topic),
			slog.String("sha", state.SHA),
		)
		if _, releaseErr := store.ReleaseClaim(key, state.Generation); releaseErr != nil {
			logger.Warn("checks release failed", slog.String("error", releaseErr.Error()), slog.String("sha", state.SHA))
		}
		return publishEnded
	}
	logger.Info("checks settlement published",
		slog.String("owner", state.Owner),
		slog.String("repo", state.Repo),
		slog.String("number", state.Number),
		slog.String("sha", state.SHA),
		slog.Uint64("generation", state.Generation),
		slog.String("snapshot", snapshot),
		slog.Bool("superseded", state.EmittedCount > 0),
		slog.Uint64("verify_request", requested),
	)
	marked, err := store.MarkSettled(key, state.Generation)
	if err != nil {
		logger.Warn("checks mark-settled failed", slog.String("error", err.Error()), slog.String("sha", state.SHA))
		return publishEnded
	}
	if !marked {
		logger.Warn("checks settlement not marked",
			slog.String("owner", state.Owner),
			slog.String("repo", state.Repo),
			slog.String("number", state.Number),
			slog.String("sha", state.SHA),
			slog.Uint64("generation", state.Generation),
		)
	}
	return publishEnded
}

// settlementEnvelope is the checks envelope that settles state, issued at issuedAt.
func settlementEnvelope(state State, issuedAt int64) (contracts.Envelope, error) {
	sum := SummaryOf(state)
	payload, err := json.Marshal(sum)
	if err != nil {
		return contracts.Envelope{}, err
	}
	return contracts.Envelope{
		EventID:       id.New(),
		Source:        "github",
		SourceEventID: id.New(),
		Topic:         contracts.GithubSubject(state.Owner, state.Repo, "pr."+state.Number+".checks"),
		DedupeKey: fmt.Sprintf(
			"github.checks.%s/%s.pr.%s.%s.g%d",
			state.Owner,
			state.Repo,
			state.Number,
			state.SHA,
			state.Generation,
		),
		IssuedAt:       issuedAt,
		PayloadSummary: settledPayloadSummary(sum),
		Payload:        string(payload),
		TraceID:        id.New(),
	}, nil
}

// settledPayloadSummary is the settlement's one line. A settlement that names a commit status adds
// how many statuses passed and failed, and the contexts of the failed ones, after the failing
// check runs; one that names none reads as before the record held statuses.
func settledPayloadSummary(sum Summary) string {
	summary := fmt.Sprintf(
		"checks settled on %s#%s @ %s: %d passed, %d failed, %d cancelled, %d skipped",
		sum.Repo, sum.Number, sha7(sum.SHA), sum.Passed.Count, sum.Failed.Count,
		sum.Cancelled.Count, sum.Skipped.Count,
	)
	if sum.Failed.Count > 0 {
		summary += "; failing: " + strings.Join(sum.Failed.Checks, ", ")
	}
	if len(sum.Statuses) > 0 {
		var failing []string
		for _, status := range sum.Statuses {
			if statusFailed(status.State) {
				failing = append(failing, status.Context)
			}
		}
		summary += fmt.Sprintf("; statuses: %d passed, %d failed", len(sum.Statuses)-len(failing), len(failing))
		if len(failing) > 0 {
			summary += "; failing statuses: " + strings.Join(failing, ", ")
		}
	}
	if sum.SupersededSettlement == "true" {
		summary += " (re-settled)"
	}
	return contracts.OneLineSummary(summary)
}

func sha7(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}
