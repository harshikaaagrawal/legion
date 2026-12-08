package wakepace

import (
	"slices"
	"strconv"
	"sync"
	"time"
)

// Queue is which of a Pacer's two queues a wake waits in.
type Queue int

const (
	// Second is the queue of every paced wake nothing marks: a rule resume, a catch-up, a
	// displaced relaunch. It is the zero value, so a wake goes ahead only when its caller says it
	// must.
	Second Queue = iota
	// First is the queue of the wakes that must not wait behind a backlog: the merger's start
	// after the owner's sign-off, a wake for a role with an Envoy message waiting, which Envoy
	// drops once its keep window ends, and the relaunch after a death charged to the role's own
	// process.
	First
)

// firstRun is how many First let-outs in a row the share lets run while Second holds a place. The
// turn after them is Second's, so First takes three turns in four while both queues wait, and
// Second, which holds the restart's backlog, still drains.
const firstRun = 3

// String is the queue's name in a log line: "message" for First and "other" for Second. "message"
// is the first queue's name in the log, whichever wake waits there — the merger's start after the
// owner's sign-off and the relaunch after a charged death as well as a message wake — and the
// line a first-queue wake writes names that wake's reason beside it (supervise's WakeRanFields).
func (q Queue) String() string {
	switch q {
	case First:
		return "message"
	case Second:
		return "other"
	}
	return "Queue(" + strconv.Itoa(int(q)) + ")"
}

// Pacer is two FIFO queues in front of one Limiter. The limiter's token bucket gives the turns and
// so keeps the rate; the pacer decides only which waiting wake takes each turn. A turn goes to the
// head of First, except that while both queues hold places the turn after three First let-outs in
// a row goes to the head of Second. A First place with k First places ahead of it is so let out
// within k+2+floor(k/3) turns of its Join, whatever Second holds.
//
// The pacer reserves one turn at a time, the pending turn, and only while a place waits, so a
// waiting place has drawn no token: a message wake that passes it, or a Leave that drops it, moves
// no moment anyone was handed.
//
// A Pacer is safe for use from several goroutines. It holds no clock: now is the caller's, and at
// arms the caller's timer, so the daemon paces on its own clock and a test decides every turn.
type Pacer struct {
	limiter *Limiter
	now     func() time.Time
	at      func(time.Time, func())

	mu sync.Mutex
	// queues holds each queue's waiting places, head first, indexed by Queue.
	queues [2][]*Place
	// run is how many First let-outs came in a row since the last Second let-out. It goes on
	// counting while Second is empty, but buys Second no more than its next turn: a share that
	// built credit would give a Second that fills after a long First run a row of turns, and hold
	// back the message wakes the pacer exists to let ahead.
	run int
	// turns is how many turns have come, which is how a place counts the turns it waited.
	turns int
	// pending is the moment of the one turn reserved and not yet come, while held says one is. A
	// pending turn outlives a Leave that empties the queues: its token is drawn, so it comes and
	// lets out whoever waits then, or nobody.
	pending time.Time
	held    bool
}

// NewPacer builds a pacer over l. now is the caller's clock, and at arms a timer on it that calls f
// once the clock reaches the moment, at once when it already has, so a caller hands in the clock
// it already keeps. A limiter whose Interval is zero is the pacing off, and every place is then
// let out at its Join.
//
// The pacer never stops a timer it armed, so at answers nothing: a pending turn has drawn its
// token, and stopping it would give back nothing.
func NewPacer(l *Limiter, now func() time.Time, at func(time.Time, func())) *Pacer {
	return &Pacer{limiter: l, now: now, at: at}
}

// Place is one wake's place in a Pacer's queues, from its Join until it is let out or leaves.
type Place struct {
	pacer *Pacer

	// Every field below is the pacer's, read and written under its mu.
	queue Queue
	state placeState
	// joined is the pacer's turns at the Join, from which Let.Turns counts.
	joined int
	// passed is how many wakes went ahead of this one after it joined, and left how many waiting
	// ahead of it gave their place up. They are the two things that move a waiting place's
	// estimate while the place itself does nothing, so the daemon names them in the line the wake
	// writes when it runs: a reader of one line then knows whether the wait was the queue it
	// joined or the queue that formed over it.
	passed int
	left   int
	// joinPassed is how many waiting places this one went ahead of as it took its place (Passes).
	joinPassed int
	// join is how the place stood as it joined (Joined), taken under mu in the Join itself.
	join Joined
	// wasAhead is Mark's note, inside one call and false outside it, that the share rule let this
	// place out before the place being marked, as the queues stood before the move.
	wasAhead bool
	let      Let
	release  func(Let)
}

// placeState is where a place is in its life: waiting in a queue, let out, or gone by a Leave.
type placeState int

const (
	stateWaiting placeState = iota
	stateLetOut
	stateGone
)

// Let is how a place was let out.
type Let struct {
	// At is the caller's now at the let-out, stripped of its monotonic reading as every moment the
	// limiter hands out is, so that it compares with what Estimate said.
	At time.Time
	// Queue is the queue the place was let out of: First for a place Mark moved there.
	Queue Queue
	// Turns is how many turns came from the place's Join to its let-out, the turn that let it out
	// among them: 0 for a place let out at its Join, 1 for one let out at the turn pending then.
	Turns int
	// Late is how long after the moment the limiter reserved for this turn the turn really came:
	// the clock's timer firing late, a goroutine that waited for a processor, or a release ahead
	// of it that held the turn's goroutine. It is zero for a turn that came on time and for a
	// place let out at its Join, which reserves no turn to be late for. The daemon names it in
	// the line the wake writes when a turn is more than one interval late, which is a delay no
	// queue and no estimate accounts for.
	Late time.Duration
}

// Join takes a place at the back of q. On a pacer with both queues empty and no turn pending it
// reserves a turn, and when that turn is now — a fresh limiter, a burst still open, a bucket that
// refilled while nothing waited, the pacing off — the place is let out at once, which Bind and Let
// then report. Otherwise the place waits: the turn it reserved becomes the pending turn, or the
// turn already pending stands.
func (p *Pacer) Join(q Queue) *Place {
	pl := &Place{pacer: p, queue: q}
	now := p.now().Round(0)

	p.mu.Lock()
	if p.held || len(p.queues[First])+len(p.queues[Second]) > 0 {
		p.wait(pl)
		p.mu.Unlock()
		return pl
	}
	turn := p.limiter.Reserve(now)
	if !turn.After(now) {
		p.letOut(pl, now, 0, 0)
		p.mu.Unlock()
		return pl
	}
	p.pending, p.held = turn, true
	p.wait(pl)
	p.mu.Unlock()

	// The timer is armed outside the lock: an at whose moment has passed may call the turn on this
	// goroutine, and the turn takes the lock.
	p.at(turn, p.turn)
	return pl
}

// wait puts pl at the back of its queue, counting the waiting places it goes ahead of (pass), and
// takes how it stands there as its join (Joined): the turns ahead of it and the estimate they make
// from the pending turn, which the caller has reserved or found reserved. The caller holds mu.
func (p *Pacer) wait(pl *Place) {
	pl.joined = p.turns
	p.queues[pl.queue] = append(p.queues[pl.queue], pl)
	pl.joinPassed = p.pass(pl)
	ahead, _ := p.ahead(pl)
	pl.join = Joined{Waited: true, Ahead: ahead, Due: p.dueAfter(ahead)}
}

// dueAfter is the moment the pacer estimates for the place with turns turns ahead of it: the
// pending turn plus one turn of the limiter's pace for each (Limiter.Pace). It is the one
// statement of the estimate, which a place's join takes (wait) and every later read recomputes
// (Estimate), so the due time a join logs and the one a state read shows cannot drift apart. The
// caller holds mu.
func (p *Pacer) dueAfter(turns int) time.Time {
	return p.pending.Add(time.Duration(turns) * p.limiter.Pace())
}

// letOut lets pl out at now, turns turns after its Join and late after the moment the limiter
// reserved for that turn, and counts it in the share's run. The caller holds mu, and pl is in no
// queue.
func (p *Pacer) letOut(pl *Place, now time.Time, turns int, late time.Duration) {
	pl.state = stateLetOut
	pl.let = Let{At: now, Queue: pl.queue, Turns: turns, Late: max(late, 0)}
	if pl.queue == First {
		p.run++
	} else {
		p.run = 0
	}
}

// turn is the pending turn come, called on the goroutine of its timer. It lets out the head the
// share gives the turn to and, while a place still waits, reserves the next turn and arms its
// timer. A next turn that is already due — a burst still open, or a timer that fired late enough
// for the bucket to refill — is armed all the same, for a moment that has come, so it is a turn of
// its own on a timer of its own: each let-out's release then runs on its own goroutine under a
// clock that gives every timer one, and no wake waits for the launch of the wake let out a turn
// before it, which a machine's release holds its goroutine for. The next timer and the release
// are called once the lock is let go, so that a release may Join or Leave.
func (p *Pacer) turn() {
	now := p.now().Round(0)
	var (
		release func(Let)
		let     Let
		next    time.Time
		arm     bool
	)

	p.mu.Lock()
	p.held = false
	p.turns++
	if pl := p.head(); pl != nil {
		p.letOut(pl, now, p.turns-pl.joined, now.Sub(p.pending))
		release, let, pl.release = pl.release, pl.let, nil
	}
	if len(p.queues[First])+len(p.queues[Second]) > 0 {
		next = p.limiter.Reserve(now)
		p.pending, p.held, arm = next, true, true
	}
	p.mu.Unlock()

	if arm {
		p.at(next, p.turn)
	}
	if release != nil {
		release(let)
	}
}

// share is the queue the share rule gives the coming turn to, given how many places First and
// Second hold and how many First let-outs ran in a row before it, and false when both are empty.
// It is the one statement of the rule: head lets out by it and ahead plays it forward.
func share(first, second, run int) (Queue, bool) {
	switch {
	case first > 0 && (second == 0 || run < firstRun):
		return First, true
	case second > 0:
		return Second, true
	}
	return Second, false
}

// head takes the place this turn goes to off its queue, or returns nil when both are empty. The
// caller holds mu.
func (p *Pacer) head() *Place {
	q, ok := share(len(p.queues[First]), len(p.queues[Second]), p.run)
	if !ok {
		return nil
	}
	pl := p.queues[q][0]
	p.queues[q][0] = nil
	p.queues[q] = p.queues[q][1:]
	return pl
}

// ahead is how many turns the share rule, played forward over the queues as they stand, lets out
// before the waiting place pl, and false when pl is not waiting. The caller holds mu.
func (p *Pacer) ahead(pl *Place) (int, bool) {
	i := slices.Index(p.queues[pl.queue], pl)
	if i < 0 {
		return 0, false
	}
	first, second, run := len(p.queues[First]), len(p.queues[Second]), p.run
	for n := 0; ; n++ {
		q, _ := share(first, second, run)
		if q == pl.queue {
			if i == 0 {
				return n, true
			}
			i--
		}
		if q == First {
			first, run = first-1, run+1
		} else {
			second, run = second-1, 0
		}
	}
}

// remove takes the waiting place pl off its queue, and is false when pl is not waiting. The caller
// holds mu.
func (p *Pacer) remove(pl *Place) bool {
	q := p.queues[pl.queue]
	i := slices.Index(q, pl)
	if i < 0 {
		return false
	}
	p.queues[pl.queue] = slices.Delete(q, i, i+1)
	return true
}

// Bind hands a waiting place the release to call when it is let out. Join and Bind are two calls so
// that a caller holds its place before its release can run.
//
// A place let out already — at its Join, or at a turn before this Bind — returns its Let and true,
// and release is never called: the caller goes on with the wake itself. A waiting place returns
// false, and release is called exactly once, when the place is let out, on the goroutine of the
// timer whose turn let it out and outside the pacer's lock, so that a release may Join or Leave.
// One turn lets out one place, so a release that takes long holds back no other place's.
// Bind may be called again while the place waits, as a machine does when it detaches a waiting
// wake and takes it up again later at the same place: the newer release replaces the earlier one,
// which is then never called. A place that left returns false, and release is never called.
func (pl *Place) Bind(release func(Let)) (Let, bool) {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	switch pl.state {
	case stateLetOut:
		return pl.let, true
	case stateWaiting:
		pl.release = release
	}
	return Let{}, false
}

// Leave gives up a waiting place. Nothing is charged for it, since a waiting place has drawn no
// token, and the turn it would have taken goes to the next head; its release is never called. A
// Leave of a place let out already, or gone, does nothing: a release already on its way still
// runs, and Let says which came first.
//
// Every place still waiting that the share rule would have let out after it counts the leave, in
// either queue, since each of them had it ahead (Place.left): a wake that runs earlier than its
// join was told reads that count for the reason.
func (pl *Place) Leave() {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	if !slices.Contains(p.queues[pl.queue], pl) {
		return
	}
	p.countLeave(pl)
	p.remove(pl)
	pl.state, pl.release = stateGone, nil
}

// countLeave counts the leave of pl for every waiting place the share rule, played forward over the
// queues as they stand, lets out after pl, in either queue (Place.left). The caller holds mu, and
// pl waits.
func (p *Pacer) countLeave(pl *Place) {
	found := false
	p.walk(func(next *Place) {
		switch {
		case found:
			next.left++
		case next == pl:
			found = true
		}
	})
}

// walk calls f for every waiting place in the order the share rule, played forward over the
// queues as they stand, lets them out: the order ahead counts in and Estimate reads. It is the one
// statement of that order for the counts a place keeps of what moved it (countLeave, pass,
// Mark), and allocates nothing. The caller holds mu.
func (p *Pacer) walk(f func(*Place)) {
	var taken [2]int
	run := p.run
	for {
		q, ok := share(len(p.queues[First])-taken[First], len(p.queues[Second])-taken[Second], run)
		if !ok {
			return
		}
		next := p.queues[q][taken[q]]
		taken[q]++
		if q == First {
			run++
		} else {
			run = 0
		}
		f(next)
	}
}

// pass counts pl ahead of every waiting place the share rule now lets out after it (Place.passed),
// and answers how many. pl has just taken the back of its queue, so every place behind it in that
// order is a place of the other queue that it went ahead of: a first-queue join passes the
// second-queue places the share rule now serves after it, and a second-queue join passes the
// first-queue places its turn in four now comes before. A Mark counts its own way (Mark). The
// caller holds mu, and pl waits.
func (p *Pacer) pass(pl *Place) int {
	passed, found := 0, false
	p.walk(func(next *Place) {
		switch {
		case found:
			next.passed++
			passed++
		case next == pl:
			found = true
		}
	})
	return passed
}

// Mark moves a place waiting in Second to the back of First, and reports whether it moved: false
// for a place in First already, let out, or gone. It is how a wake a later report marks — the
// listener's message for a claim already waiting — goes ahead without starting its wait again:
// its turns still count from its Join.
//
// The places it goes ahead of count the pass, as they do for a join (pass): each place the share
// rule let out before it as the queues stood, and lets out after it once it has moved. A place
// that was behind it already is not passed. Its Passes grows by that count.
func (pl *Place) Mark() bool {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	if pl.queue != Second || !slices.Contains(p.queues[Second], pl) {
		return false
	}
	found := false
	p.walk(func(next *Place) {
		if next == pl {
			found = true
		}
		next.wasAhead = !found
	})
	p.remove(pl)
	pl.queue = First
	p.queues[First] = append(p.queues[First], pl)
	found = false
	p.walk(func(next *Place) {
		if found && next.wasAhead {
			next.passed++
			pl.joinPassed++
		}
		if next == pl {
			found = true
		}
		next.wasAhead = false
	})
	return true
}

// Passes is how many waiting places this one went ahead of as it took its place: the places of
// the other queue that the share rule lets out after it once it has joined (pass). A Mark adds
// the places it passed on its way to the first queue.
func (pl *Place) Passes() int {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	return pl.joinPassed
}

// Waited is what happened to this place's line after it joined: how many wakes went ahead of it
// (passed) and how many waiting ahead of it gave their place up (left). The two are what move a
// due time while the place itself does nothing, and the line a wake writes when it runs names
// them beside the due time its join was given (supervise's wakeRan).
func (pl *Place) Waited() (passed, left int) {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	return pl.passed, pl.left
}

// Joined is how a place stood as it joined its queue, taken under the pacer's lock inside Join,
// before anything can let the place out: whether it waited, and for a place that did, the turns
// the share rule gave ahead of it and the moment those turns made its estimate. It is the due time
// a caller logs for the join and against which its run is later measured (supervise's wakeQueued
// and wakeRan, the daemon's catch-up let-out). A read after Join cannot stand in for it: the
// pending turn's timer may run before Join returns, on the joining goroutine or on another, and a
// place let out then estimates its let-out moment, which is not the moment its join was given,
// and reads as one the burst let out at once though it waited a turn.
//
// A place let out at its Join — a fresh limiter, a burst still open, a bucket that refilled, the
// pacing off — did not wait, and is the zero Joined.
type Joined struct {
	Waited bool
	Ahead  int
	Due    time.Time
}

// Joined is how this place stood as it joined its queue (Joined, the type).
func (pl *Place) Joined() Joined {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	return pl.join
}

// Estimate is the moment the place is let out: its let-out moment once it is, and while it waits,
// the pending turn plus what one turn of the limiter costs for each turn the share rule, played
// over the queues as they stand, gives ahead of it. A turn costs the limiter's pace, the interval
// and the mean of its jitter (Limiter.Pace), because the estimate is read by an operator as the
// moment a role starts.
//
// It holds while the queues stand; a Join, a Mark or a Leave moves it, and so does a turn whose
// timer comes late. The daemon logs each where it can see it: a join's own line (supervise's
// wakeQueued), a mark's (markMessage), and the passes, leaves and lateness a wake's line names
// when it runs (wakeRan). A place that left estimates the zero time.
func (pl *Place) Estimate() time.Time {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	if pl.state == stateLetOut {
		return pl.let.At
	}
	n, ok := p.ahead(pl)
	if !ok {
		return time.Time{}
	}
	return p.dueAfter(n)
}

// Lengths is how many places each queue holds now, First then Second. The daemon writes both in
// the line of a wake that begins to wait (supervise's wakeQueued), so a reader of that line sees how
// long each queue stood beside the turns ahead of the wake.
func (p *Pacer) Lengths() (first, second int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.queues[First]), len(p.queues[Second])
}

// Before reports whether this waiting place would be let out before other under the share rule
// over the queues as they stand. It is false unless both wait in the same pacer.
func (pl *Place) Before(other *Place) bool {
	p := pl.pacer
	if other.pacer != p {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	mine, ok := p.ahead(pl)
	if !ok {
		return false
	}
	theirs, ok := p.ahead(other)
	return ok && mine < theirs
}

// Queue is the queue the place waits in, was let out of, or left.
func (pl *Place) Queue() Queue {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	return pl.queue
}

// Let is how the place was let out, and false while it waits or once it left.
func (pl *Place) Let() (Let, bool) {
	p := pl.pacer
	p.mu.Lock()
	defer p.mu.Unlock()
	return pl.let, pl.state == stateLetOut
}
