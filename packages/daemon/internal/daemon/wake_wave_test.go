package daemon

// The wave the wake pacing exists for, driven through the daemon itself and read from what a
// consumer of it sees: the moments its launches reach the runtime, the schedule its state serves
// (api.State.WakesWaiting), the `next_at` of the rows a lane holds, the one line each wake writes
// (supervise's wakeRan) and the claims the operator's own routes answer with. Every wait here is
// the harness clock moving (waveClock): nothing sleeps for a wake's turn.
//
// The pace is the shipped one, eight wakes a minute in bursts of one (testWakeRate,
// testWakeBurst in wake_catch_up_test.go), so one interval is 7.5 s and a minute holds at most
// nine paced wakes. The wave is forty claims, the size of the roll of 2026-11-04 cut to what a
// test can read: forty wakes at that pace span five minutes of the test clock.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sjawhar/legion/daemon/internal/admit"
	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testwait"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

// waveSize is how many claims each wave wakes at once.
const waveSize = 40

// waveClock is the machines' time, held still until a test moves it, with each timer due at a
// moment: a test that advances to a paced wake's turn fires that timer and no other. heldClock
// (supervision_test.go) fires by the exact wait a timer was armed for, and no wave can name its
// waits, since the daemon jitters every paced release: the forty turns of one wave are forty
// different moments.
type waveClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []*waveTimer
}

// waveTimer is one armed timer: the moment it is due and what runs then.
type waveTimer struct {
	clock *waveClock
	due   time.Time
	f     func()
	done  bool
}

// newWaveClock starts at the wall clock, as heldClock does, so nothing the daemon compares
// against the database's own now reads as years out.
func newWaveClock() *waveClock {
	return &waveClock{now: time.Now().UTC()}
}

func (c *waveClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// Sleep returns at once, as the daemon tests' clocks do: a launch backoff is not what these tests
// measure, and a sleep on a clock a test drives would never return.
func (c *waveClock) Sleep(ctx context.Context, _ time.Duration) error { return ctx.Err() }

func (c *waveClock) AfterFunc(d time.Duration, f func()) supervise.Cancel {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.armLocked(c.now.Add(d), f)
}

func (c *waveClock) At(at time.Time, f func()) supervise.Cancel {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.armLocked(at, f)
}

// armLocked arms f for due. The caller holds mu.
func (c *waveClock) armLocked(due time.Time, f func()) supervise.Cancel {
	timer := &waveTimer{clock: c, due: due, f: f}
	c.timers = append(c.timers, timer)
	return timer
}

func (t *waveTimer) Stop() bool {
	t.clock.mu.Lock()
	defer t.clock.mu.Unlock()
	if t.done {
		return false
	}
	t.done = true
	return true
}

// advanceTo moves the clock to at and runs every timer due by then, earliest first, until none is
// left: a wake's turn arms the next thing the claim waits for, and a test that advanced past that
// moment has to see it fire too.
func (c *waveClock) advanceTo(at time.Time) {
	c.mu.Lock()
	if at.After(c.now) {
		c.now = at
	}
	c.mu.Unlock()
	for {
		c.mu.Lock()
		var next *waveTimer
		for _, timer := range c.timers {
			if timer.done || timer.due.After(c.now) {
				continue
			}
			if next == nil || timer.due.Before(next.due) {
				next = timer
			}
		}
		if next != nil {
			next.done = true
		}
		c.mu.Unlock()
		if next == nil {
			return
		}
		next.f()
	}
}

// advance moves the clock on by d.
func (c *waveClock) advance(d time.Duration) { c.advanceTo(c.Now().Add(d)) }

// advanceUntil moves the clock on to each next timer until done holds or no timer is left
// (fireNext), as a clock that moves on its own reaches each event in turn. It never moves the
// clock to a moment the state named for a wake (api.WakeWaiting.DueAt): that moment is the pacer's
// estimate, which counts each turn ahead at the limiter's mean pace (wakepace.Limiter.Pace), so
// the jitter of the turns ahead can make the turn come before it as often as after it, and a
// clock moved straight there would run the next wake's turn in the same instant (turnSpread).
func (c *waveClock) advanceUntil(done func() bool) {
	for !done() && c.fireNext() {
	}
}

// fireNext moves the clock to the earliest timer still armed, when that is later than now, and
// runs what falls due there (advanceTo), as a clock that moves on its own reaches its next event.
// It reports false when no timer is armed.
func (c *waveClock) fireNext() bool {
	c.mu.Lock()
	var next *waveTimer
	for _, timer := range c.timers {
		if !timer.done && (next == nil || timer.due.Before(next.due)) {
			next = timer
		}
	}
	c.mu.Unlock()
	if next == nil {
		return false
	}
	c.advanceTo(next.due)
	return true
}

// advanceToLaunch moves the clock on from timer to timer until the runtime has made want
// launches (advanceUntil), so each launch runs at a turn of the pacer's own.
func advanceToLaunch(t *testing.T, clock *waveClock, rt *waveRuntime, want int) {
	t.Helper()
	clock.advanceUntil(func() bool { return len(rt.launches()) >= want })
	testwait.Eventually(t, fmt.Sprintf("launch %d", want), func() bool {
		return len(rt.launches()) >= want
	})
}

// turnSpread is how much earlier than the moment the state named for a wake its launch may run,
// given head, the moment the same read named for the head of the queue, whose turn is the one the
// pacer has reserved. The state counts each turn between the head's and the wake's at the
// limiter's mean pace, an interval and a half (wakepace.Limiter.Pace), and each such turn really
// costs an interval and the jitter it draws, from nothing to an interval: a wake k turns behind
// the head runs no earlier than k half intervals before its moment, which is a third of the time
// the state named between the head's turn and its own. A wake passed by a later one runs later,
// so the bound holds on that side alone.
func turnSpread(due, head time.Time) time.Duration { return due.Sub(head) / 3 }

// waveRuntime is the fake runtime with the moment of every launch on the test's clock: what the
// wave's consumer sees is when each process started, and the fake records the call alone.
type waveRuntime struct {
	runtime.Runtime
	clock *waveClock
	mu    sync.Mutex
	runs  []waveLaunch
	// held, while it is open, is what every launch waits for before it reaches the runtime
	// (holdLaunches); nil lets every launch straight through.
	held chan struct{}
	// sweeps, while it is set, holds every orphan sweep at its reconciliation until the test lets
	// it through (gateSweeps); nil lets every sweep through.
	sweeps *sweepGate
}

// waveLaunch is one launch the runtime was asked for: whose claim, when on the test clock, and
// whether it resumed a recorded session rather than spawning a new one.
type waveLaunch struct {
	claim   claim.Token
	at      time.Time
	resumed bool
}

func newWaveRuntime(clock *waveClock) *waveRuntime {
	return &waveRuntime{Runtime: fake.NewRuntime(), clock: clock}
}

// fake is the runtime underneath, for the calls and the observations a test drives through it.
func (r *waveRuntime) fake() *fake.Runtime { return r.Runtime.(*fake.Runtime) }

// Spawn and Resume record the launch before they await the hold (record, then await), so a held
// launch is counted the moment the runtime is asked for it, while the hold still waits. The check
// that no claim in a turn was relaunched (TestAStaleClaimInATurnIs…'s launchesOf loop) reads
// after release(), and with the reverse order (await, then record) the record would race that
// check after release().
func (r *waveRuntime) Spawn(ctx context.Context, spec runtime.SpawnSpec) (runtime.Locator, error) {
	r.record(spec.Claim, false)
	r.await(ctx)
	return r.Runtime.Spawn(ctx, spec)
}

func (r *waveRuntime) Resume(ctx context.Context, prev *runtime.Locator, spec runtime.SpawnSpec) (runtime.Locator, error) {
	r.record(spec.Claim, true)
	r.await(ctx)
	return r.Runtime.Resume(ctx, prev, spec)
}

// ReconcileOrphans holds the sweep's reconciliation on the same hold as launches when grace is
// above zero: reconcileOrphans passes orphanGrace, and reconcileBootOrphans passes 0. The sweep
// goes from ReconcileOrphans to refreshStalePlugins, which calls the same refreshGate.Correct
// and Admit as the boot pass. Without this hold, a sweep that runs while launches are held
// changes the shared gate, and the boot pass's count is wrong. The sweep's reconciliation waits at
// the sweep gate too while a test has one set (gateSweeps).
func (r *waveRuntime) ReconcileOrphans(ctx context.Context, known []runtime.Known, grace time.Duration) error {
	if grace > 0 {
		r.await(ctx)
		r.mu.Lock()
		gate := r.sweeps
		r.mu.Unlock()
		gate.hold(ctx)
	}
	return r.Runtime.ReconcileOrphans(ctx, known, grace)
}

// sweepGate holds the orphan sweep at its reconciliation, which the sweep makes after it has read
// the claims and before its refresh pass (reconcileOrphans): a test that lets one sweep through
// at a time runs exactly one pass for each it lets through, on the wall clock's sweep but no
// longer at its pace. That is what a test needs that counts passes: the sweep's own ticker runs
// whatever the test does, so a count of sweeps between two readings of the state counts the
// machine's load as much as the passes.
type sweepGate struct {
	// waiting carries each sweep that reaches the gate, one send for each.
	waiting chan *sweepHold
	// opened, closed, lets every sweep through from then on.
	opened chan struct{}
	once   sync.Once
	// held is the sweep awaitSweep read last, which letOne lets through; nil once it has. Only
	// the test's own goroutine reads or writes it, as only that goroutine calls those two.
	held *sweepHold
}

// sweepHold is one sweep's wait at the gate: the test closes through to let that sweep go on, and
// the sweep closes gone if it leaves the gate without being let through — its daemon's context
// ended, or the gate opened. Closing is what lets the test hand a sweep through: a send would
// block for ever where the sweep has left, and the row would then hold to the test binary's
// deadline rather than failing by name (letOne).
type sweepHold struct {
	through chan struct{}
	gone    chan struct{}
}

// gateSweeps sets the sweep gate: from now on every sweep waits at its reconciliation until the
// test lets it through (letOne) or opens the gate (open). A sweep already past its reconciliation
// runs on; the next one waits.
func (r *waveRuntime) gateSweeps() *sweepGate {
	gate := &sweepGate{waiting: make(chan *sweepHold), opened: make(chan struct{})}
	r.mu.Lock()
	r.sweeps = gate
	r.mu.Unlock()
	return gate
}

// hold is the sweep's wait at the gate: it says it waits, then waits to be let through. A nil gate,
// an open one and an ended context hold nothing; a sweep that leaves without being let through
// says so, so the test fails by name rather than waiting on a sweep that is gone.
func (g *sweepGate) hold(ctx context.Context) {
	if g == nil {
		return
	}
	held := &sweepHold{through: make(chan struct{}), gone: make(chan struct{})}
	select {
	case g.waiting <- held:
	case <-g.opened:
		return
	case <-ctx.Done():
		return
	}
	select {
	case <-held.through:
	case <-g.opened:
		close(held.gone)
	case <-ctx.Done():
		close(held.gone)
	}
}

// awaitSweep waits for the next sweep to reach the gate, which it reaches having read the claims
// its refresh pass will walk. The sweep it read is the one letOne lets through.
func (g *sweepGate) awaitSweep(t *testing.T, what string) {
	t.Helper()
	g.held = testwait.Receive(t, what, g.waiting)
}

// letOne lets through the sweep that awaitSweep read: it runs its reconciliation, its refresh pass
// and the rest of its tick, and the sweep after it waits at the gate. It waits on nothing — the
// sweep is let through by a close — and fails the test by name where there is no sweep to let
// through, or where the one read has left the gate since, which is a run that would otherwise
// wait at the next awaitSweep for a pass that never ran.
func (g *sweepGate) letOne(t *testing.T) {
	t.Helper()
	held := g.held
	g.held = nil
	if held == nil {
		t.Fatal("no sweep waits at the gate: awaitSweep reads the sweep that letOne lets through")
	}
	close(held.through)
	select {
	case <-held.gone:
		t.Fatal("the sweep that waited at the gate left it before the test let it through, so no refresh pass ran for it: its daemon's context ended, or the gate was opened")
	default:
	}
}

// open lets every sweep through from now on, the one waiting included.
func (g *sweepGate) open() { g.once.Do(func() { close(g.opened) }) }

// holdLaunches makes every launch the runtime is asked for from now on wait until release is
// called, or until the launch's own context ends. A launch the burst lets out runs inside the
// decision that raised it, so the hold also holds that decision's end, which is where the
// decision gives its refresh credit back (supervise's endRefreshLane). release may be called more
// than once.
func (r *waveRuntime) holdLaunches() (release func()) {
	held := make(chan struct{})
	r.mu.Lock()
	r.held = held
	r.mu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { close(held) }) }
}

// await is the wait holdLaunches set up, or nothing.
func (r *waveRuntime) await(ctx context.Context) {
	r.mu.Lock()
	held := r.held
	r.mu.Unlock()
	if held == nil {
		return
	}
	select {
	case <-held:
	case <-ctx.Done():
	}
}

func (r *waveRuntime) record(token claim.Token, resumed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.runs = append(r.runs, waveLaunch{claim: token, at: r.clock.Now(), resumed: resumed})
}

// launches is every launch so far, in the order the runtime was asked for them.
func (r *waveRuntime) launches() []waveLaunch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.runs)
}

// launchesOf is how many launches of token the runtime was asked for.
func (r *waveRuntime) launchesOf(token claim.Token) int {
	count := 0
	for _, launch := range r.launches() {
		if launch.claim == token {
			count++
		}
	}
	return count
}

// waveConfig is a daemon at the shipped pace whose every other timer is put out past the wave's
// own span: forty wakes at eight a minute span five minutes of the test clock, and a boot timeout
// or a probe firing inside that span would launch something the pacing never reserved.
func waveConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.WorkerWakesPerMinute, cfg.WorkerWakeBurst = testWakeRate, testWakeBurst
	cfg.WorkerBootTimeout = time.Hour
	cfg.ProbeInterval = time.Hour
	return cfg
}

// waveClaims stores claims of cfg's project on role, one per issue of its own, as the previous
// daemon left them: build fills in what the wave is made of, and the token, project, tree, issue
// and role are the store's to keep consistent. Each claim's role prompt is written, so every
// launch of the wave has one to read. One store session admits them all; putClaim's own migration
// per claim would be forty migrations.
func waveClaims(t *testing.T, cfg config.Config, role claim.Role, build func(i int, token claim.Token) supervise.Claim) []claim.Token {
	t.Helper()
	return waveClaimsOf(t, cfg, role, waveSize, build)
}

// waveClaimsOf is waveClaims over a wave of count claims rather than the file's own size: the
// stale-plugin lane is bounded by a gate of its own (supervise.RefreshGate), so a test of that
// bound seeds more claims than the rate it is held to, and a test that reads one wave end to end
// seeds exactly what the gate admits at once.
func waveClaimsOf(t *testing.T, cfg config.Config, role claim.Role, count int, build func(i int, token claim.Token) supervise.Claim) []claim.Token {
	t.Helper()
	return waveClaimsFrom(t, cfg, role, 1, count, build)
}

// waveClaimsFrom is waveClaimsOf over the count issues counted from first rather than from one,
// so that a test which seeds more than one wave gives each of them a range of issues of its own
// and no tree holds a claim of two: the fleet on an earlier plugin contract and the roots whose
// first architect launch the same boot raises are two such waves, and a root sharing a tree with
// a stale claim would be no root of its own (dispatch://INFRA-2712 c-bound). i is the issue's own
// number, which build reads, so a claim built from it is the same claim wherever the range starts.
func waveClaimsFrom(t *testing.T, cfg config.Config, role claim.Role, first, count int, build func(i int, token claim.Token) supervise.Claim) []claim.Token {
	t.Helper()
	ctx := context.Background()
	project, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		t.Fatalf("open the store: %v", err)
	}
	defer st.Close()
	if _, err := st.Migrate(ctx); err != nil {
		t.Fatalf("migrate the store: %v", err)
	}
	tokens := make([]claim.Token, 0, count)
	for i := first; i < first+count; i++ {
		issue := fmt.Sprintf("%s-%d", cfg.Project, i)
		token, err := claim.NewToken(project, issue, role)
		if err != nil {
			t.Fatal(err)
		}
		c := build(i, token)
		c.Token, c.Project, c.Tree, c.Issue, c.Role = token, project, issue, issue, role
		if _, err := st.OpenTreeLifecycle(ctx, project, issue, treelifecycle.AuthorityOperator); err != nil {
			t.Fatalf("admit the tree of %s: %v", token, err)
		}
		if _, err := st.AdmitClaim(ctx, c); err != nil {
			t.Fatalf("put %s: %v", token, err)
		}
		writePrompt(t, cfg, token)
		tokens = append(tokens, token)
	}
	return tokens
}

// waveWorkers stores count further unfinished launches on the first trees of the wave, each an
// implementer rather than its tree's root: the claims an operator's stop ends, where a root's own
// end is its tree's close. They join the wave boot raises, since boot relaunches every unfinished
// launch it finds.
func waveWorkers(t *testing.T, cfg config.Config, count int) []claim.Token {
	t.Helper()
	project, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	tokens := make([]claim.Token, 0, count)
	for i := 1; i <= count; i++ {
		issue := waveIssue(cfg, i)
		token, err := claim.NewToken(project, issue, claim.RoleImplementer)
		if err != nil {
			t.Fatal(err)
		}
		c := unfinishedLaunch(t, waveSize+i)
		c.Token, c.Project, c.Tree, c.Issue, c.Role = token, project, issue, issue, claim.RoleImplementer
		putClaim(t, cfg, c)
		writePrompt(t, cfg, token)
		tokens = append(tokens, token)
	}
	return tokens
}

// unfinishedLaunch is a claim as a daemon that was stopped mid-launch left it: launching, at its
// generation, with no process recorded. Boot relaunches every one of them (launchUnfinished),
// which is the wave a restart causes.
func unfinishedLaunch(t *testing.T, i int) supervise.Claim {
	t.Helper()
	return supervise.Claim{
		Generation: 1, State: supervise.StateLaunching,
		BootTokenHash: supervise.HashBootToken(fmt.Sprintf("unfinished-%d-%s", i, randomSuffix(t))),
	}
}

// liveClaim is a claim whose process the daemon re-adopts at boot: working, on a tmux pane of its
// own, with the session a relaunch resumes and the plugin contract given — this daemon's, unless a
// test is driving the stale-plugin lane.
func liveClaim(i int, token claim.Token, contract int) supervise.Claim {
	return supervise.Claim{
		Generation: 1, State: supervise.StateWorking, Session: "ses_" + string(token),
		SessionFile: "/sessions/" + string(token) + ".jsonl", PluginContract: contract,
		Locator: &runtime.Locator{
			Runtime: runtime.RuntimeTmux, Claim: token, Incarnation: fmt.Sprintf("42%02d:1", i),
			Tmux: &runtime.TmuxLocator{Window: fmt.Sprintf("@%d", i), Pane: fmt.Sprintf("%%%d", i)},
		},
	}
}

// startWaveDaemon runs a daemon over rt whose machines keep clock's time and whose log is
// written as JSON to logged, with its orphan sweep an hour out unless tune moves it: a sweep on
// the wall clock while a test holds the machines' own would reap and re-post on a cadence of its
// own.
func startWaveDaemon(t *testing.T, cfg config.Config, clock *waveClock, rt *waveRuntime, logged *syncBuffer, tune func(*overrides)) *daemon {
	t.Helper()
	o := fakeRuntime(rt, &built{})
	o.clock = clock
	o.orphanSweep = time.Hour
	if tune != nil {
		tune(&o)
	}
	return startDaemonLogging(t, cfg, o, slog.New(slog.NewJSONHandler(logged, nil)))
}

// waitingWakes is the wakes the daemon's state says the pacing holds, earliest first: the queue as
// the operator reads it.
func waitingWakes(t *testing.T, d *daemon) []api.WakeWaiting {
	t.Helper()
	waiting := d.state().WakesWaiting
	slices.SortStableFunc(waiting, func(a, b api.WakeWaiting) int { return a.DueAt.Compare(b.DueAt) })
	return waiting
}

// claimIndex is one read of the daemon's own claim list, by token and by tree: what a row needs
// to tell a claim whose tree holds nothing else from one whose tree a close would retire a
// second claim of.
type claimIndex struct {
	byToken map[claim.Token]api.OperatorClaim
	byTree  map[string][]claim.Token
}

// indexClaims reads the whole claim list once and indexes it.
func indexClaims(t *testing.T, d *daemon) claimIndex {
	t.Helper()
	index := claimIndex{byToken: map[claim.Token]api.OperatorClaim{}, byTree: map[string][]claim.Token{}}
	for _, c := range d.claims() {
		index.byToken[c.Token] = c
		index.byTree[c.Tree] = append(index.byTree[c.Tree], c.Token)
	}
	return index
}

// isRoot is whether the claim is its own tree's root: the claim an operator's close is sent to,
// and the one its stop is refused for.
func (i claimIndex) isRoot(token claim.Token) bool {
	c, listed := i.byToken[token]
	return listed && claim.IsTreeArchitect(c.Role, c.Issue, c.Tree)
}

// alone is whether the claim's tree holds no other claim, so that a close of that tree retires it
// and nothing else.
func (i claimIndex) alone(token claim.Token) bool {
	c, listed := i.byToken[token]
	return listed && len(i.byTree[c.Tree]) == 1
}

// root is the root claim of the claim's own tree, and whether the list holds one.
func (i claimIndex) root(token claim.Token) (claim.Token, bool) {
	c, listed := i.byToken[token]
	if !listed {
		return "", false
	}
	for _, other := range i.byTree[c.Tree] {
		if i.isRoot(other) {
			return other, true
		}
	}
	return "", false
}

// wakeChanges names every wake of before that after no longer holds and every wake after holds
// that before did not, each with the state and tree of its claim, from one read of the claim
// list: what a row that counted the queue wrong says about which wakes moved. A token the daemon
// lists no claim for is named as that rather than failing the read, since this runs inside the
// failure it explains; a list request the daemon refuses still ends the test, and that refusal is
// then the failure to read first.
func wakeChanges(t *testing.T, d *daemon, before, after []api.WakeWaiting) string {
	t.Helper()
	listed := indexClaims(t, d)
	holds := func(wakes []api.WakeWaiting, token claim.Token) bool {
		return slices.ContainsFunc(wakes, func(w api.WakeWaiting) bool { return w.Claim == token })
	}
	name := func(token claim.Token) string {
		c, known := listed.byToken[token]
		if !known {
			return fmt.Sprintf("%s(the daemon lists no such claim)", token)
		}
		return fmt.Sprintf("%s(state=%s,tree=%s)", token, c.State, c.Tree)
	}
	gone, joined := make([]string, 0, len(before)), make([]string, 0, len(after))
	for _, wake := range before {
		if !holds(after, wake.Claim) {
			gone = append(gone, name(wake.Claim))
		}
	}
	for _, wake := range after {
		if !holds(before, wake.Claim) {
			joined = append(joined, name(wake.Claim))
		}
	}
	return fmt.Sprintf("the wakes that left are [%s] and the wakes that joined are [%s]",
		strings.Join(gone, " "), strings.Join(joined, " "))
}

// assertQueueLeft reads the queue the decisions left and checks four things of it: one wake gone
// for each decided claim and no other, no decided claim's wake still waiting, no wake waiting
// that was not waiting in before, and every wake left due no later than the moment before named
// for it. A decision that takes a wake gives its place up, so the wakes behind that place may move
// up to the turns it would have taken (wakepace.Place.Leave), and none of them moves back; before
// the place-based pacing a dropped wake left its moment spent, and this read every wake left due
// at the very moment it held. The order the wakes run in is the caller's to read at their turns:
// a machine publishes its wake's estimate at its own decisions, so the moments read here are of
// different instants and say nothing of order. It reads the queue itself, since the only queue it
// may judge is the one standing when it runs. why names the decisions, for each failure.
func assertQueueLeft(t *testing.T, d *daemon, why string, before []api.WakeWaiting, decided ...claim.Token) {
	t.Helper()
	after := waitingWakes(t, d)
	if want := len(before) - len(decided); len(after) != want {
		t.Fatalf("%d wakes wait after %s, want %d: each decision took its own claim's wake and no other; %s",
			len(after), why, want, wakeChanges(t, d, before, after))
	}
	promised := make(map[claim.Token]time.Time, len(before))
	for _, wake := range before {
		promised[wake.Claim] = wake.DueAt
	}
	for _, wake := range after {
		if slices.Contains(decided, wake.Claim) {
			t.Fatalf("the wake of %s, a claim %s decided, still waits, want it gone with the decision", wake.Claim, why)
		}
		was, waited := promised[wake.Claim]
		if !waited {
			t.Fatalf("a wake of %s waits after %s and no wake of it waited before, so the count above hid a wake that left; %s",
				wake.Claim, why, wakeChanges(t, d, before, after))
		}
		if wake.DueAt.After(was) {
			t.Fatalf("the wake of %s is due at %s, want no later than the turn it already held, %s: %s moved nobody else's turn back",
				wake.Claim, wake.DueAt, was, why)
		}
	}
}

// awaitWave waits until the whole wave, the claims wave names, has reserved its turn: one wake out
// at once, which the burst lets through, and the rest waiting in the state; and until rt, the
// runtime the daemon launches on, has been asked for the launch the burst let out. It returns the
// queue, earliest first.
//
// The queue must be read twice alike before it is believed. A wave's sites fan out over one
// goroutine per claim (the boot's launchUnfinished, the sweep's posts, the outbox's lanes), so
// the count can reach the wave's size while a straggler is still between its reserve and the
// write the state reads it from, and a queue read in that moment names one claim the turns do
// not. Two equal reads in a row say the fan-out is over, and every caller then advances the
// clock to the moments this returned.
//
// The burst's launch is waited for as well, because every caller counts it as made: the turns
// that follow each wait for one launch more than the runtime holds (advanceToLaunch, runWave's
// before), and a restart counts what the first daemon launched. That launch runs inside the
// decision that raised the wave, on that decision's goroutine, while a turn's launch runs on the
// goroutine of the test's clock, inside advanceTo (wakepace.Pacer.turn, supervise.Machine.fire).
// So the queue can hold the rest of the wave before the runtime has been asked for the burst's
// launch, and a launch that lands after that read is counted for a turn: the turn's wait for one
// more launch is met by the burst's, and the turn reads another claim's launch as its own. The
// burst's claim is the one claim of wave the pacing does not hold.
func awaitWave(t *testing.T, d *daemon, rt *waveRuntime, wave []claim.Token) []api.WakeWaiting {
	t.Helper()
	var waiting, settled []api.WakeWaiting
	testwait.Eventually(t, fmt.Sprintf("the pacing to hold %d of the wave's %d wakes", len(wave)-1, len(wave)), func() bool {
		waiting, settled = waitingWakes(t, d), waiting
		return len(waiting) == len(wave)-1 && slices.Equal(waiting, settled)
	})
	var out []claim.Token
	for _, token := range wave {
		if !slices.ContainsFunc(waiting, func(wake api.WakeWaiting) bool { return wake.Claim == token }) {
			out = append(out, token)
		}
	}
	if len(out) != 1 {
		t.Fatalf("the pacing holds %d wakes, and %d of the wave's %d claims are not among them (%v), want the one the burst let out",
			len(waiting), len(out), len(wave), out)
	}
	testwait.Eventually(t, fmt.Sprintf("the runtime to be asked for the launch the burst let out, of %s", out[0]), func() bool {
		return rt.launchesOf(out[0]) > 0
	})
	return waiting
}

// wakeClaims is the claim of each of wakes, in their order.
func wakeClaims(wakes []api.WakeWaiting) []claim.Token {
	claims := make([]claim.Token, 0, len(wakes))
	for _, wake := range wakes {
		claims = append(claims, wake.Claim)
	}
	return claims
}

// assertSpread is the whole of what c-spread asks of a wave's schedule: the first wake goes at
// once, every gap is at least one interval and less than two — one interval plus the part of one
// the daemon jitters each release by — the gaps are not all equal, because that part is drawn
// afresh for every wake, and no minute of the test clock holds more than the rate plus the burst.
func assertSpread(t *testing.T, what string, moments []time.Time, origin time.Time) {
	t.Helper()
	if len(moments) < 3 {
		t.Fatalf("%s: %d wakes, want a wave of at least three to read a spread from", what, len(moments))
	}
	if !moments[0].Equal(origin) {
		t.Fatalf("%s: the first wake is at %s, want %s: the burst lets it straight out", what, moments[0], origin)
	}
	equal := true
	for i := 1; i < len(moments); i++ {
		gap := moments[i].Sub(moments[i-1])
		if gap < testWakeInterval || gap >= 2*testWakeInterval {
			t.Fatalf("%s: wakes %d and %d are %s apart, want at least %s and less than %s",
				what, i-1, i, gap, testWakeInterval, 2*testWakeInterval)
		}
		if i > 1 && gap != moments[i-1].Sub(moments[i-2]) {
			equal = false
		}
	}
	if equal {
		t.Fatalf("%s: every gap is %s, want gaps that differ: each release waits a random part of an interval after its turn",
			what, moments[1].Sub(moments[0]))
	}
	for i, moment := range moments {
		inMinute := 0
		for _, other := range moments[i:] {
			if other.Sub(moment) < time.Minute {
				inMinute++
			}
		}
		if inMinute > testWakeRate+testWakeBurst {
			t.Fatalf("%s: the minute from %s holds %d wakes, want at most %d, the rate plus the burst",
				what, moment, inMinute, testWakeRate+testWakeBurst)
		}
	}
}

// wakeLines is every line a wake wrote as it ran (supervise's wakeRan), in order: of a machine's
// own gate, and of the outbox where a paced catch-up publishes (the outbox's wakeRan).
func wakeLines(t *testing.T, logged string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(logged) {
		entry := map[string]any{}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		if entry["msg"] == "supervise: wake ran" {
			lines = append(lines, entry)
		}
	}
	return lines
}

// wakeLineOf is the line the named claim's wake wrote, and whether it wrote one at all.
func wakeLineOf(t *testing.T, logged *syncBuffer, token claim.Token) (map[string]any, bool) {
	t.Helper()
	for _, line := range wakeLines(t, logged.String()) {
		if line["claim"] == string(token) {
			return line, true
		}
	}
	return nil, false
}

// assertWakeLines is the one line each wake of a paced wave writes where it runs: the kind of wake
// it was, whether it waited and for how long, that the pacing could have held it, and the rate and
// burst the operator set. The wake the burst let out says it waited for nothing; every other says
// how long it was held.
func assertWakeLines(t *testing.T, logged *syncBuffer, kind string, moments []time.Time) {
	t.Helper()
	lines := wakeLines(t, logged.String())
	if len(lines) != len(moments) {
		t.Fatalf("wake lines = %d, want one for each of the wave's %d wakes", len(lines), len(moments))
	}
	waited := 0
	for _, line := range lines {
		if line["kind"] != kind {
			t.Fatalf("a wake line says kind %v, want %q: %v", line["kind"], kind, line)
		}
		if line["paced"] != true || line["rate"] != float64(testWakeRate) || line["burst"] != float64(testWakeBurst) {
			t.Fatalf("a wake line says paced %v at rate %v burst %v, want true at %d and %d: %v",
				line["paced"], line["rate"], line["burst"], testWakeRate, testWakeBurst, line)
		}
		if line["waited"] == true {
			waited++
			held, ok := line["waitedFor"].(float64)
			if !ok || time.Duration(held) < testWakeInterval {
				t.Fatalf("a wake that waited says it waited %v, want at least one interval, %s: %v",
					line["waitedFor"], testWakeInterval, line)
			}
			continue
		}
		if _, says := line["waitedFor"]; says {
			t.Fatalf("a wake that did not wait says waitedFor %v, want the field left out: %v", line["waitedFor"], line)
		}
	}
	if waited != len(moments)-1 {
		t.Fatalf("%d of %d wake lines say they waited, want every one but the burst's", waited, len(lines))
	}
}

// runWave moves the clock on from timer to timer through each waiting wake's turn, in the order
// the state names them, and requires that turn to run that wake's launch and no other: the queue
// the state named is the order the wakes run in, and nothing goes earlier than the pace allows
// from the head's turn. The moment the state named is the pacer's estimate for the wake's place,
// which counts each turn ahead at the limiter's mean pace, so the jitter of the turns ahead puts
// the launch on either side of it, and no earlier than turnSpread before it. before is how many
// launches the wave had already made when the queue was read.
func runWave(t *testing.T, clock *waveClock, rt *waveRuntime, waiting []api.WakeWaiting, before int) []waveLaunch {
	t.Helper()
	for i, wake := range waiting {
		want := before + i + 1
		advanceToLaunch(t, clock, rt, want)
		launches := rt.launches()
		if len(launches) != want {
			t.Fatalf("%d launches by %s, want %d: one wake's turn runs one wake", len(launches), clock.Now(), want)
		}
		earliest := wake.DueAt.Add(-turnSpread(wake.DueAt, waiting[0].DueAt))
		if got := launches[want-1]; got.claim != wake.Claim || got.at.Before(earliest) {
			t.Fatalf("the launch at %s is %s, want %s at its own turn, no earlier than %s, the pace's fastest from the head's turn to its estimate %s",
				got.at, got.claim, wake.Claim, earliest, wake.DueAt)
		}
	}
	return rt.launches()
}

// launchMoments is the moment each of launches ran at, in order.
func launchMoments(launches []waveLaunch) []time.Time {
	moments := make([]time.Time, 0, len(launches))
	for _, launch := range launches {
		moments = append(moments, launch.at)
	}
	return moments
}

// Forty launches a restart raises in one instant — every claim of the roll, launching with no
// process recorded, relaunched by boot (launchUnfinished) — go out at the operator's pace: the
// burst lets the first out at once, the state names every other with the moment the pacer
// estimates for its place, no minute of the test clock holds more than the rate plus the burst,
// the gaps differ because each release waits a random part of an interval after its turn, and
// each claim's process starts at its own turn and not before. Each wake writes the one line an
// operator counts a minute's wakes from. The spread is read off the launches as they ran, since
// the state's estimates draw no jitter for the places behind the head.
//
// The negative control is the pacing reverted for this case, the rate set to 0
// (TestWithNoPacingTheBootWaveGoesOutInOneTick): all forty launches then go out inside one tick of
// the test clock, which is the restart of 2026-11-04.
func TestABootWaveOfLaunchesGoesOutAtTheOperatorsPace(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)

	waiting := awaitWave(t, d, rt, tokens)
	for _, wake := range waiting {
		if wake.Kind != "launch" || !slices.Contains(tokens, wake.Claim) {
			t.Fatalf("the state names a waiting wake %+v, want a launch of one of the wave's claims", wake)
		}
		if wake.Issue != waveIssue(cfg, slices.Index(tokens, wake.Claim)+1) || wake.Role != claim.RoleImplementer {
			t.Fatalf("the waiting wake %+v does not name its claim's issue and role", wake)
		}
	}
	first := rt.launches()
	if len(first) != 1 {
		t.Fatalf("%d launches while the pacing holds the wave, want the one the burst let out", len(first))
	}
	if !first[0].at.Equal(origin) {
		t.Fatalf("the burst's launch is at %s, want the instant the wave was raised, %s", first[0].at, origin)
	}

	launches := runWave(t, clock, rt, waiting, 1)
	moments := launchMoments(launches)
	assertSpread(t, "the boot wave's launches", moments, origin)
	launched := map[claim.Token]int{}
	for _, launch := range launches {
		launched[launch.claim]++
	}
	for _, token := range tokens {
		if launched[token] != 1 {
			t.Fatalf("%s launched %d times, want once: every claim of the wave is woken exactly once", token, launched[token])
		}
	}
	if left := waitingWakes(t, d); len(left) != 0 {
		t.Fatalf("wakesWaiting once the wave has gone = %+v, want none", left)
	}
	assertWakeLines(t, logged, "launch", moments)
}

// waveIssue is the issue of the wave's ith claim, counted from one as waveClaims counts them.
func waveIssue(cfg config.Config, i int) string {
	return fmt.Sprintf("%s-%d", cfg.Project, i)
}

// Forty re-admissions whose architects are all still running write forty catch-ups in place of
// forty launches, entered one at a time as the outbox runs one start row after another, and the
// rows they write hold the whole wave's schedule: the first is due at once, the gaps are at
// least one interval and less than two and they differ, no minute of the test clock holds more
// than the rate plus the burst, and the wakes come in the order they became ready — row by row,
// since this lane enters them one at a time and the row ids are that entry order. The workflow
// wake of a single issue written in the middle of the wave takes no token at all: it is due at
// once, unpaced, and the wave behind it keeps its own unbroken spacing.
//
// The negative control is the pacing reverted for this lane, the engine given no Reserve at all
// (TestWithNoPacingTheCatchUpWaveIsWrittenDueAtOnce): all forty rows are then due in the same
// instant, which is forty architects reading their whole context in one minute.
func TestAWaveOfCatchUpsIsWrittenOnTheLimitersScheduleInTheOrderItBecameReady(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	clock := &waveClock{now: wakeOrigin}
	now := clock.Now
	engine := wakeEngine(records, testCatchUpPacing(t, pool, pacedWakes(), clock), now)
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup,
		trees: outboxTreeStore(t, pool), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		handlers: []intake.Handler{engine, admit.New(records, engine, 2, "legion", quietLogger())}, now: now}

	// The wave: each re-admission's start row finds its architect already running and writes the
	// catch-up that wakes it in place of a launch.
	for i := 1; i <= waveSize; i++ {
		key := fmt.Sprintf("LEGION-%d", i)
		runningArchitect(t, pool, records, sup, key)
		if err := runner.execute(ctx, startRow(t, key, wakeOrigin)); err != nil {
			t.Fatalf("start the running architect of %s: %v", key, err)
		}
		// Half way through the wave, one issue's own ready: the workflow wake of a single issue,
		// which is not the wave the pacing exists for and takes nothing from the rate.
		if i == waveSize/2 {
			single := fmt.Sprintf("LEGION-%d", waveSize+i)
			runningArchitect(t, pool, records, sup, single)
			if _, err := intake.ApplyFact(ctx, pool, "test", "ready:"+single,
				intake.ClaimReady{Issue: single, Role: claim.RoleArchitect, Launch: 1}, engine); err != nil {
				t.Fatalf("apply the ready of %s: %v", single, err)
			}
		}
	}
	letOutCatchUps(t, clock, waveSize-1)

	rows := noticeRows(t, pool)
	if len(rows) != waveSize+1 {
		t.Fatalf("notice rows = %d, want the wave's %d catch-ups and the single issue's own wake", len(rows), waveSize)
	}
	var paced []noticeRow
	var single []noticeRow
	for _, row := range rows {
		if row.paced() {
			paced = append(paced, row)
			continue
		}
		single = append(single, row)
	}
	if len(single) != 1 || !single[0].nextAt.Equal(wakeOrigin) {
		t.Fatalf("the unpaced rows are %+v, want the single issue's own wake alone, due at once at %s: a workflow notice of one issue takes no token",
			single, wakeOrigin)
	}

	// The rows are read in id order, which is the order the lane entered them at the limiter, so
	// a schedule that rises row by row is the wave going out in the order it became ready.
	moments := make([]time.Time, 0, len(paced))
	for _, row := range paced {
		moments = append(moments, row.nextAt)
	}
	assertSpread(t, "the catch-up wave's rows", moments, wakeOrigin)
}

// The negative control of the catch-up case: the engine with no hold hook, which is the daemon's
// wiring when the rate is 0 (openWorkflow). Every catch-up of the wave is then written due at
// once, and the architects it wakes all read their context in the same minute.
func TestWithNoPacingTheCatchUpWaveIsWrittenDueAtOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	now := func() time.Time { return wakeOrigin }
	engine := wakeEngine(records, nil, now)
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup,
		trees: outboxTreeStore(t, pool), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		handlers: []intake.Handler{engine, admit.New(records, engine, 2, "legion", quietLogger())}, now: now}

	for i := 1; i <= waveSize; i++ {
		key := fmt.Sprintf("LEGION-%d", i)
		runningArchitect(t, pool, records, sup, key)
		if err := runner.execute(ctx, startRow(t, key, wakeOrigin)); err != nil {
			t.Fatalf("start the running architect of %s: %v", key, err)
		}
	}

	rows := noticeRows(t, pool)
	if len(rows) != waveSize {
		t.Fatalf("notice rows = %d, want one catch-up each", len(rows))
	}
	for _, row := range rows {
		if row.paced() || !row.nextAt.Equal(wakeOrigin) {
			t.Fatalf("row %d reserved %s and is due at %s, want no reservation and due at once at %s", row.id, row.pacedAt, row.nextAt, wakeOrigin)
		}
	}
}

// The negative control of every c-spread launch case: the pacing reverted, the rate set to 0, so
// the limiter releases every wake at its own now. The whole wave then launches inside one tick of
// the test clock — the restart of 2026-11-04 — which is what the paced cases must not do, and
// this test holds the daemon to it so that a pacing silently turned off is not read as a pacing
// that works.
func TestWithNoPacingTheBootWaveGoesOutInOneTick(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	cfg.WorkerWakesPerMinute = 0
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)

	testwait.Eventually(t, "every launch of the unpaced wave", func() bool { return len(rt.launches()) == len(tokens) })
	for _, launch := range rt.launches() {
		if !launch.at.Equal(origin) {
			t.Fatalf("an unpaced launch is at %s, want the one instant %s: with the pacing off nothing waits", launch.at, origin)
		}
	}
	if waiting := waitingWakes(t, d); len(waiting) != 0 {
		t.Fatalf("wakesWaiting with the pacing off = %+v, want none", waiting)
	}
	for _, line := range wakeLines(t, logged.String()) {
		if line["paced"] != false || line["waited"] != false {
			t.Fatalf("a wake line of an unpaced daemon says paced %v waited %v, want both false: %v",
				line["paced"], line["waited"], line)
		}
	}
}

// A pod roll displaces forty processes at once — the Sandbox runtime replacing the pods their
// panes ran in, which reaches the launch through displaced and replaceProcess rather than through
// any request — and that wave is paced like the restart's: the first relaunch goes at once, the
// rest wait their turns, no minute holds more than the rate plus the burst, and each claim's
// recorded session is resumed at its own turn. A displacement is not a death, so none of these
// claims is charged, and the wave is raised with no operator asking for anything.
//
// The negative control is this same wave with the rate at 0
// (TestWithNoPacingTheDisplacedWaveGoesOutInOneTick): all forty resume inside one tick.
func TestADisplacedWaveOfLaunchesGoesOutAtTheOperatorsPace(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, token claim.Token) supervise.Claim {
		return liveClaim(i, token, api.DaemonAPIVersion())
	})
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)
	testwait.Eventually(t, "every re-adopted claim to be supervised", func() bool {
		return len(d.state().Issues) == waveSize
	})
	if launched := rt.launches(); len(launched) != 0 {
		t.Fatalf("%d launches on a boot that re-adopts every claim, want none", len(launched))
	}

	origin := clock.Now()
	for _, token := range tokens {
		c := d.claim(token)
		rt.fake().Emit(runtime.Observation{Locator: *c.Locator, Kind: runtime.Gone, At: origin, Displaced: true})
	}

	waiting := awaitWave(t, d, rt, tokens)
	launches := runWave(t, clock, rt, waiting, 1)
	moments := launchMoments(launches)
	assertSpread(t, "the displaced wave's launches", moments, origin)
	for _, launch := range launches {
		if !launch.resumed {
			t.Fatalf("%s was spawned rather than resumed; a displaced claim comes back on its recorded session", launch.claim)
		}
	}
	for _, token := range tokens {
		if c := d.claim(token); c.Budgets.LaunchFailures != 0 {
			t.Fatalf("%s is charged %d launch failures, want none: a pod the daemon replaced is no death",
				token, c.Budgets.LaunchFailures)
		}
	}
	assertWakeLines(t, logged, "launch", moments)
}

// The negative control of the displaced case: the pacing reverted, the rate at 0, and the whole
// roll's forty relaunches go out inside one tick of the test clock.
func TestWithNoPacingTheDisplacedWaveGoesOutInOneTick(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	cfg.WorkerWakesPerMinute = 0
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, token claim.Token) supervise.Claim {
		return liveClaim(i, token, api.DaemonAPIVersion())
	})
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)
	testwait.Eventually(t, "every re-adopted claim to be supervised", func() bool {
		return len(d.state().Issues) == waveSize
	})

	origin := clock.Now()
	for _, token := range tokens {
		c := d.claim(token)
		rt.fake().Emit(runtime.Observation{Locator: *c.Locator, Kind: runtime.Gone, At: origin, Displaced: true})
	}

	testwait.Eventually(t, "every relaunch of the unpaced roll", func() bool { return len(rt.launches()) == len(tokens) })
	for _, launch := range rt.launches() {
		if !launch.at.Equal(origin) {
			t.Fatalf("an unpaced relaunch is at %s, want the one instant %s", launch.at, origin)
		}
	}
	if waiting := waitingWakes(t, d); len(waiting) != 0 {
		t.Fatalf("wakesWaiting with the pacing off = %+v, want none", waiting)
	}
}

// An operator's resume through the daemon's API and the project controller's own keeper ask for a
// wake while forty wait: both start at once, neither takes anything from the rate — every waiting
// wake keeps the turn it already held, and the wave's own releases stay unbroken from the instant
// it was raised — and each writes a line that says the pacing could not have held it.
//
// The negative control is the two exemptions reverted, which no configuration reaches: with the
// rate at 0 the whole wave goes out in one tick (TestWithNoPacingTheBootWaveGoesOutInOneTick), and
// a non-exempt operator resume would leave the resumed claim parked launching with the state
// naming its wake, which this test's own assertions would then read.
func TestAnOperatorsResumeAndTheControllersOwnWakeNeverWait(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	cfg.ControllerLaunch = config.ControllerLaunchDaemon
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	project, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	// A claim of this project the operator suspended, and the controller's own claim, retired by
	// a daemon that could not keep it: the keeper retries it on a wait of its own, which falls
	// while the wave is still waiting.
	suspended, err := claim.NewToken(project, cfg.Project+"-901", claim.RoleArchitect)
	if err != nil {
		t.Fatal(err)
	}
	putClaim(t, cfg, supervise.Claim{
		Token: suspended, Project: project, Tree: cfg.Project + "-901", Issue: cfg.Project + "-901",
		Role: claim.RoleArchitect, Generation: 1, State: supervise.StateSuspended, SuspendedBy: supervise.SuspendedByOperator,
		Session: "ses_suspended", SessionFile: "/sessions/suspended.jsonl", PluginContract: api.DaemonAPIVersion(),
	})
	writePrompt(t, cfg, suspended)
	controller := claim.ControllerToken(project)
	putClaim(t, cfg, supervise.Claim{
		Token: controller, Project: project, Role: claim.RoleController, Generation: 1, State: supervise.StateRetired,
	})
	writePrompt(t, cfg, controller)

	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()
	d := startWaveDaemon(t, cfg, clock, rt, logged, func(o *overrides) {
		o.orphanSweep = 100 * time.Millisecond
		o.controllerRetry = 200 * time.Millisecond
	})

	waiting := awaitWave(t, d, rt, tokens)
	promised := map[claim.Token]time.Time{}
	for _, wake := range waiting {
		promised[wake.Claim] = wake.DueAt
	}

	// The operator's resume: answered with the claim written launching, 202, once its start is
	// under way (dispatch://INFRA-5649 R4), its process started without waiting its turn, with the
	// whole wave still waiting and the clock where it was. The clock does not move here, so a
	// resume the pacing held would never launch, and the wait below would fail.
	status, body := d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(suspended)+"/resume", nil, true)
	if status != http.StatusAccepted {
		t.Fatalf("the operator's resume = %d, want 202; body %s", status, body)
	}
	testwait.Eventually(t, "the operator's resume to start its process with the clock where it was", func() bool {
		return rt.launchesOf(suspended) == 1
	})
	if got := rt.launchesOf(suspended); got != 1 {
		t.Fatalf("the operator's resume started %d processes, want one: an operator's wake never waits", got)
	}
	if c := d.claim(suspended); c.State == string(supervise.StateSuspended) {
		t.Fatalf("the resumed claim is still %s, want its launch made at once", c.State)
	}

	// The controller's keeper: its retry comes while the wave waits, and the controller's own
	// claim is the one wake the pacing never holds whoever asks for it.
	testwait.Eventually(t, "the controller's keeper to launch the project's controller", func() bool {
		return rt.launchesOf(controller) == 1
	})
	for _, launch := range rt.launches() {
		if (launch.claim == controller || launch.claim == suspended) && !launch.at.Equal(origin) {
			t.Fatalf("the exempt launch of %s is at %s, want the instant it was asked for, %s: it waited for a turn",
				launch.claim, launch.at, origin)
		}
	}
	for _, token := range []claim.Token{controller, suspended} {
		line, wrote := wakeLineOf(t, logged, token)
		if !wrote {
			t.Fatalf("%s wrote no wake line, want the one every wake writes where it runs", token)
		}
		if line["paced"] != false || line["waited"] != false {
			t.Fatalf("the wake line of %s says paced %v waited %v, want both false: no pacing could have held it: %v",
				token, line["paced"], line["waited"], line)
		}
	}

	// Neither took anything from the rate: every wake that was waiting is still due at the moment
	// it already held, and the wave's own releases are unbroken — an exempt wake that had taken a
	// token would leave a gap of two intervals or more where its turn fell.
	after := waitingWakes(t, d)
	if len(after) != len(waiting) {
		t.Fatalf("%d wakes wait after the two exempt ones, want the %d that waited before", len(after), len(waiting))
	}
	for _, wake := range after {
		if was, waited := promised[wake.Claim]; !waited || !wake.DueAt.Equal(was) {
			t.Fatalf("the wake of %s is due at %s, want the turn it already held, %s", wake.Claim, wake.DueAt, was)
		}
	}
	launches := runWave(t, clock, rt, after, rt.launchesOf(controller)+rt.launchesOf(suspended)+1)
	var wave []waveLaunch
	for _, launch := range launches {
		if slices.Contains(tokens, launch.claim) {
			wave = append(wave, launch)
		}
	}
	assertSpread(t, "the wave the exempt wakes went around", launchMoments(wave), origin)
	for _, token := range tokens {
		if got := rt.launchesOf(token); got != 1 {
			t.Fatalf("%s launched %d times, want once: the wave kept its own spacing after the exempt wakes", token, got)
		}
	}
}

// Every event that reaches a claim the pacing holds is decided while the wave still waits, with
// the clock where the wave left it: a suspend suspends its claim where it arrives, a stop and a
// tree close retire theirs, each of the three taking that claim's wake with it, and a task
// delivered to a claim whose turn has not come is queued as it is for any launch in flight. None
// of them waits for a turn, and none of them moves anyone else's: every wake still waiting is due
// at the moment it already held. Then the turns come: the three claims whose wakes went launch
// nothing at theirs, and the drops cost the queue nothing — every wake behind them runs at the
// turn it already had. The suspend and the close reach roots whose tree holds nothing else, and
// the stop a claim that is no tree's root, so each of the three takes one wake and no more; the
// selection below says why.
//
// The suspend is the one that waited until this issue's tester found it. A claim the gate parked
// launching with no process holds no process for a suspension to protect, and over a wave its turn
// is tens of minutes out, so a drain answered 202 and applied only at that turn leaves the
// operator waiting that long — and a restart inside it forgets the hold, which lives in memory
// alone, and relaunches the claim the operator told it to drain
// (supervise's holdSuspendUntilReady, and the restart's own proof below).
//
// The negative control is that wait put back, the suspension held for the claim's turn: the route
// then answers 202 with the claim still launching, which this test reads at the suspend itself,
// and the claim is suspended only when its turn comes.
func TestEveryEventOnAWaitingClaimIsDecidedWhileTheWakesStillWait(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	architects := waveClaims(t, cfg, claim.RoleArchitect, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	// Two claims of the wave that are not their trees' roots, so one of them is always waiting when
	// the burst has let one wake out: an operator's stop is refused for a root, whose tree's close
	// is what ends it, and the close is refused for anything else.
	workers := waveWorkers(t, cfg, 2)
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)

	waiting := awaitWave(t, d, rt, append(slices.Clone(architects), workers...))
	// What the three events may reach, read from the daemon's own list of claims. An operator's
	// close ends the whole tree, so it takes one wake only where the tree holds nothing else to
	// retire (the row below this one pins that), and the roots this row decides on are the ones
	// standing alone in theirs. Reading it from the list rather than from waveWorkers' tokens is
	// what keeps that true: a wave tree that ever gains a second claim drops out of the selection
	// by itself, where a fixture-shaped exclusion would go on naming the trees it was written for.
	listed := indexClaims(t, d)
	roots := make([]claim.Token, 0, waveSize)
	var stopped claim.Token
	for _, wake := range waiting {
		if !listed.isRoot(wake.Claim) {
			if stopped == "" {
				stopped = wake.Claim
			}
			continue
		}
		if !listed.alone(wake.Claim) {
			continue
		}
		roots = append(roots, wake.Claim)
	}
	if stopped == "" || len(roots) < 3 {
		t.Fatalf("the queue holds %d roots and the stoppable claim %q, want three roots and one claim that is not a root", len(roots), stopped)
	}
	drained, closed, delivered := roots[0], roots[1], roots[2]

	// The suspend: decided where it arrives, because the claim it reaches records no process for
	// the suspension to protect. The claim is suspended by the operator at once, in the store as
	// well as in memory, and its wake goes with it, as a stop's and a close's do.
	status, body := d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(drained)+"/suspend", nil, true)
	if status != http.StatusOK {
		t.Fatalf("the suspend of a waiting claim = %d; body %s, want 200 with the claim suspended", status, body)
	}
	if c := d.claim(drained); c.State != string(supervise.StateSuspended) || c.SuspendedBy != string(supervise.SuspendedByOperator) || c.SuspensionHeld {
		t.Fatalf("the suspended waiting claim is %s suspended by %q with suspensionHeld %v, want suspended by the operator with nothing held",
			c.State, c.SuspendedBy, c.SuspensionHeld)
	}
	if stored := storedClaim(t, cfg, drained); stored.State != supervise.StateSuspended || stored.SuspendedBy != supervise.SuspendedByOperator {
		t.Fatalf("the stored claim is %s suspended by %q, want suspended by the operator: a restart must relaunch no drained claim",
			stored.State, stored.SuspendedBy)
	}

	// The stop and the tree close: each retires its claim at once, and the retirement takes the
	// wake with it (letGo).
	for _, each := range []struct {
		token claim.Token
		route string
	}{{stopped, "stop"}, {closed, "close"}} {
		status, body := d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(each.token)+"/"+each.route, nil, true)
		if status != http.StatusOK {
			t.Fatalf("the %s of a waiting claim = %d; body %s", each.route, status, body)
		}
		if c := d.claim(each.token); c.State != string(supervise.StateRetired) {
			t.Fatalf("the %s left the waiting claim %s, want retired", each.route, c.State)
		}
	}

	// What a decision that asks whether the claim runs something sees: a claim parked with no
	// process is written launching with no locator, which is a launch in flight, so the task is
	// queued for the ready that follows rather than ignored or launched a second time.
	status, body = d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(delivered)+"/deliver",
		api.DeliverRequest{Task: "read the plan"}, true)
	if status != http.StatusOK {
		t.Fatalf("the deliver to a waiting claim = %d; body %s", status, body)
	}
	parked := d.claim(delivered)
	if parked.State != string(supervise.StateLaunching) || parked.Locator != nil || parked.Generation != 1 {
		t.Fatalf("the waiting claim is %+v, want launching at its generation with no process: what a launch in flight looks like", parked)
	}
	if parked.Pending == nil || parked.Pending.DeliveredAt != nil {
		t.Fatalf("the task delivered to a waiting claim is %+v, want it queued for the ready that follows", parked.Pending)
	}

	// Nothing waited for a turn: the clock is where the wave left it, and every wake still in the
	// queue is due no later than the moment it already held (assertQueueLeft).
	if now := clock.Now(); !now.Equal(origin) {
		t.Fatalf("the test clock is at %s, want %s: every event was decided without a wake's turn coming", now, origin)
	}
	assertQueueLeft(t, d,
		fmt.Sprintf("the suspend of %s, the stop of %s and the close of %s", drained, stopped, closed),
		waiting, drained, stopped, closed)

	// Each turn in order: the three claims whose wakes went launch nothing, and every wake behind
	// them runs in the order the queue held, one launch to a turn. The places the three wakes held
	// were given up with them, so the turns they would have taken go to the wakes behind: a waiting
	// place had drawn no token. Before the place-based pacing a dropped wake left its moment spent,
	// and this read every wake behind it run at the moment it already held.
	launched := 1
	for _, wake := range waiting {
		switch wake.Claim {
		case drained, stopped, closed:
			continue
		}
		launched++
		advanceToLaunch(t, clock, rt, launched)
		launches := rt.launches()
		if got := launches[len(launches)-1]; len(launches) != launched || got.claim != wake.Claim {
			t.Fatalf("launch %d is of %s, %d launches in all, want %s's, the next wake the queue held: the three events moved nobody out of the queue's order",
				launched, got.claim, len(launches), wake.Claim)
		}
	}
	for _, token := range []claim.Token{drained, stopped, closed} {
		if got := rt.launchesOf(token); got != 0 {
			t.Fatalf("the claim %s, whose wake went with the event that decided it, launched %d times, want none", token, got)
		}
	}
	if got := len(rt.launches()); got != launched {
		t.Fatalf("%d launches once every turn has come, want %d: the wave less the suspended and the two retired claims", got, launched)
	}
	if c := d.claim(drained); c.State != string(supervise.StateSuspended) {
		t.Fatalf("the claim suspended while its wake waited is %s once every turn has come, want it left %s",
			c.State, supervise.StateSuspended)
	}
	if left := waitingWakes(t, d); len(left) != 0 {
		t.Fatalf("wakesWaiting once every turn has come = %+v, want none", left)
	}
}

// An operator's close of a tree that holds a waiting worker retires both claims of that tree and
// takes both of their waiting wakes, and moves no other wake: the route closes the root and then
// stops every other claim of the tree it has not already retired (api's closeTree, over what
// treeOthers names), and each retirement drops the wake the pacing held for that claim
// (supervise's letGo). Both go while the rest of the wave still waits, and every wake left in the
// queue is due at the moment it already held.
//
// This is the daemon behaviour an operator meets through a tree close, and it is what the row
// above rests on: TestEveryEventOnAWaitingClaimIsDecidedWhileTheWakesStillWait closes only a
// root whose tree the daemon lists nothing else under, because a close anywhere else would take
// a second claim's wake with the root's, and nothing else in the suite asserts that a closed
// tree's other claims lose their paced wakes.
func TestAnOperatorsCloseOfATreeTakesTheWakesOfItsRootAndItsWorker(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	architects := waveClaims(t, cfg, claim.RoleArchitect, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	// Two claims of the wave that are not their trees' roots: the close below ends one of them
	// without naming it, since an operator's close ends a whole tree.
	workers := waveWorkers(t, cfg, 2)
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)

	waiting := awaitWave(t, d, rt, append(slices.Clone(architects), workers...))
	listed := indexClaims(t, d)
	inQueue := make(map[claim.Token]bool, len(waiting))
	for _, wake := range waiting {
		inQueue[wake.Claim] = true
	}
	// The first claim of the queue that is no tree's root and whose tree's root is waiting too.
	// The burst lets exactly one claim of the wave out, so it can break at most one of the two
	// pairs waveWorkers made and one of them always waits whole: this takes that pair rather
	// than skipping the case.
	var worker, architect claim.Token
	for _, wake := range waiting {
		if listed.isRoot(wake.Claim) {
			continue
		}
		root, hasRoot := listed.root(wake.Claim)
		if !hasRoot {
			continue
		}
		if inQueue[root] {
			worker, architect = wake.Claim, root
			break
		}
	}
	if worker == "" {
		t.Fatalf("no tree holds both a waiting worker and a waiting root: the queue holds %d wakes of the daemon's %d claims, and the burst lets one wake out, so it can break at most one of the %d pairs waveWorkers made",
			len(waiting), len(listed.byToken), len(workers))
	}

	status, body := d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(architect)+"/close", nil, true)
	if status != http.StatusOK {
		t.Fatalf("the close of the tree of %s, whose worker %s waits its turn, = %d; body %s, want 200", architect, worker, status, body)
	}
	if c := d.claim(architect); c.State != string(supervise.StateRetired) {
		t.Fatalf("the closed root %s is %s, want retired", architect, c.State)
	}
	if c := d.claim(worker); c.State != string(supervise.StateRetired) {
		t.Fatalf("the worker %s of the closed tree is %s, want retired: the close stops every other claim of the tree, though no request named this one",
			worker, c.State)
	}

	assertQueueLeft(t, d,
		fmt.Sprintf("the close of the tree of %s, which holds the waiting worker %s", architect, worker),
		waiting, architect, worker)
	if now := clock.Now(); !now.Equal(origin) {
		t.Fatalf("the test clock is at %s, want %s: the close was decided without a wake's turn coming", now, origin)
	}
}

// A relaunch of a claim whose process still runs lets that process go no earlier than it does
// today: the gate leaves such a claim exactly as it stands — idle, with its process recorded — so
// the process runs until the wake's turn, when the relaunch stops it and starts the next one. No
// sweep takes it for an orphan meanwhile: the claim still records it, so every reconciliation the
// sweep runs knows it. The wave here is the stale-plugin lane's own: one relaunch for each stale
// claim, raised by no request at all, and each of them waits under the kind that lane alone
// parks (supervise.WakePluginRefresh), which is how a reader of the state body tells a fleet's
// refresh from the launches that start a tree's work.
//
// The wave is one gate's worth of claims rather than the file's forty, because the lane may hold
// no more than that in the pacing at once (supervise.RefreshGate): what this test reads end to
// end is one admitted wave, and the gate's own bound over a fleet larger than it — the rate
// admitted at this sweep and the next rate's worth at the one after — is the test below
// (TestTheRefreshGateAdmitsTheRateAtEachSweepAndPostsTheControllerWhateverItHolds).
//
// The negative control is the pacing reverted, the rate at 0: every one of the processes is
// then stopped and replaced inside one tick of the test clock
// (TestWithNoPacingTheStaleRelaunchWaveReplacesEveryProcessInOneTick).
func TestARelaunchKeepsTheRunningProcessUntilItsTurnAndNoSweepReapsIt(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaimsOf(t, cfg, claim.RoleImplementer, testWakeRate, func(i int, token claim.Token) supervise.Claim {
		c := liveClaim(i, token, supervise.PodUpdateContract-1)
		// Idle rather than working: a worker in a turn has its relaunch held for that turn's end
		// (holdStaleRelaunch), which is a wait of its own and not the pacing's.
		c.State = supervise.StateIdle
		return c
	})
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	d := startWaveDaemon(t, cfg, clock, rt, logged, func(o *overrides) { o.orphanSweep = 100 * time.Millisecond })

	waiting := awaitWave(t, d, rt, tokens)
	running := map[claim.Token]runtime.Locator{}
	for _, wake := range waiting {
		c := d.claim(wake.Claim)
		if c.State != string(supervise.StateIdle) || c.Locator == nil {
			t.Fatalf("the claim %s whose relaunch waits is %s with locator %+v, want it left idle on the process it still runs",
				wake.Claim, c.State, c.Locator)
		}
		running[wake.Claim] = *c.Locator
	}
	// Nothing of a waiting claim's process has been touched: the relaunch hands the process it
	// replaces to the runtime as the previous incarnation of its own launch (Resume's previous),
	// and that call is the first and only thing that ends it.
	for _, call := range rt.fake().Calls() {
		if _, waiting := running[call.Spec.Claim]; waiting && call.Method != "ReconcileOrphans" {
			t.Fatalf("the runtime was asked to %s %s while its relaunch waits, want nothing: the process runs until its turn",
				call.Method, call.Spec.Claim)
		}
	}

	// The sweep knows every waiting claim's process, so nothing reaps it: a reconciliation that
	// did not know it would end it as an orphan of no claim.
	testwait.Eventually(t, "a sweep's reconciliation after the wave was raised", func() bool {
		return len(rt.fake().CallsOf("ReconcileOrphans")) > 1
	})
	calls := rt.fake().CallsOf("ReconcileOrphans")
	known := map[claim.Token]runtime.Locator{}
	for _, each := range calls[len(calls)-1].Known {
		if each.Locator != nil {
			known[each.Claim] = *each.Locator
		}
	}
	for token, locator := range running {
		if got, told := known[token]; !told || got.Incarnation != locator.Incarnation {
			t.Fatalf("the sweep was told %+v of %s, want the process it still runs, %s: an unknown process is reaped as an orphan",
				got, token, locator.Incarnation)
		}
	}

	for _, wake := range waiting {
		advanceToLaunch(t, clock, rt, len(rt.launches())+1)
		launches := rt.launches()
		earliest := wake.DueAt.Add(-turnSpread(wake.DueAt, waiting[0].DueAt))
		if got := launches[len(launches)-1]; got.claim != wake.Claim || got.at.Before(earliest) {
			t.Fatalf("the relaunch at %s is of %s, want %s at its own turn, no earlier than %s (turnSpread before its estimate %s)",
				got.at, got.claim, wake.Claim, earliest, wake.DueAt)
		}
		was := running[wake.Claim]
		if previous := resumedPrevious(t, rt, wake.Claim); previous.Incarnation != was.Incarnation {
			t.Fatalf("the relaunch of %s replaced the process at %s, want the one it still ran, %s: the process is let go at its turn and no earlier",
				wake.Claim, previous.Incarnation, was.Incarnation)
		}
	}
	for _, token := range tokens {
		if got := rt.launchesOf(token); got != 1 {
			t.Fatalf("%s was relaunched %d times, want once", token, got)
		}
	}
	// The spread is read off the relaunches as they ran: the state's estimates draw no jitter for
	// the places behind the head (advanceToLaunch).
	moments := launchMoments(rt.launches())
	assertSpread(t, "the stale-plugin relaunch wave", moments, origin)
	assertWakeLines(t, logged, "plugin-refresh", moments)
}

// resumedPrevious is the incarnation the claim's latest resume replaced: the process the relaunch
// let go as it started the next one.
func resumedPrevious(t *testing.T, rt *waveRuntime, token claim.Token) runtime.Locator {
	t.Helper()
	calls := rt.fake().CallsOf("Resume")
	for i := len(calls) - 1; i >= 0; i-- {
		if calls[i].Spec.Claim != token {
			continue
		}
		if calls[i].Previous == nil {
			t.Fatalf("the resume of %s recorded no previous incarnation, want the process it replaced", token)
		}
		return *calls[i].Previous
	}
	t.Fatalf("the runtime was asked for no resume of %s", token)
	return runtime.Locator{}
}

// The negative control of the stale-plugin relaunch case: the pacing reverted, the rate at 0, and
// every one of the forty running processes is stopped and replaced inside one tick of the test
// clock.
func TestWithNoPacingTheStaleRelaunchWaveReplacesEveryProcessInOneTick(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	cfg.WorkerWakesPerMinute = 0
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, token claim.Token) supervise.Claim {
		c := liveClaim(i, token, supervise.PodUpdateContract-1)
		c.State = supervise.StateIdle
		return c
	})
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	origin := clock.Now()

	startWaveDaemon(t, cfg, clock, rt, logged, nil)

	testwait.Eventually(t, "every relaunch of the unpaced stale-plugin wave", func() bool {
		return len(rt.launches()) == len(tokens)
	})
	for _, launch := range rt.launches() {
		if !launch.at.Equal(origin) {
			t.Fatalf("an unpaced relaunch is at %s, want the one instant %s", launch.at, origin)
		}
	}
}

// staleController stores the project controller's own claim as a daemon of the release before
// this one left it: live, idle, on a plugin contract this daemon does not speak, and on no tree
// and no issue, which is what makes it the controller (claim.IsController, ControllerToken). It
// is seeded beside a wave so that the stale-plugin pass meets it with the gate already full.
func staleController(t *testing.T, cfg config.Config) claim.Token {
	t.Helper()
	project, err := claim.ProjectToken(cfg.Project)
	if err != nil {
		t.Fatal(err)
	}
	token := claim.ControllerToken(project)
	c := liveClaim(0, token, supervise.PodUpdateContract-1)
	c.State, c.Token, c.Project, c.Role = supervise.StateIdle, token, project, claim.RoleController
	putClaim(t, cfg, c)
	return token
}

// refreshWakesWaiting is the wakes of the stale-plugin lane the pacing holds, by the kind that
// lane alone parks: what the gate bounds, read where the operator reads it
// (supervise.WakePluginRefresh, api.State.WakesWaiting).
func refreshWakesWaiting(t *testing.T, d *daemon) []api.WakeWaiting {
	t.Helper()
	var refreshes []api.WakeWaiting
	for _, wake := range waitingWakes(t, d) {
		if wake.Kind == supervise.WakePluginRefresh {
			refreshes = append(refreshes, wake)
		}
	}
	return refreshes
}

// awaitGate waits until the lane holds exactly count refreshes in the pacing and the reading
// settles, and returns them. It is awaitWave's discipline — two reads alike in a row, since a
// wave's posts fan out over one goroutine per claim — over the gate's own K rather than over a
// whole wave, which no gated lane ever holds at once.
func awaitGate(t *testing.T, d *daemon, count int) []api.WakeWaiting {
	t.Helper()
	var waiting, settled []api.WakeWaiting
	testwait.Eventually(t, fmt.Sprintf("the gate to hold %d refreshes in the pacing", count), func() bool {
		waiting, settled = refreshWakesWaiting(t, d), waiting
		return len(waiting) == count && slices.Equal(waiting, settled)
	})
	return waiting
}

// gateFullLines is every line a stale-plugin pass wrote for the claims it left to a later sweep:
// one line per pass, naming the pass and how many claims it refused, rather than one per claim —
// a boot over a fleet of hundreds refuses hundreds at every tick (refreshStalePlugins).
func gateFullLines(t *testing.T, logged *syncBuffer) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(logged.String()) {
		entry := map[string]any{}
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		if entry["msg"] == "supervise: the stale-plugin refresh gate is full; these claims are left to a later sweep" {
			lines = append(lines, entry)
		}
	}
	return lines
}

// bootRefusal is the boot pass's own "gate is full" line, the one whose trigger is "boot", or nil
// when it has not been written yet. It reads by trigger rather than by position: a sweep that runs
// while the boot pass stalls can write its own line first, and reading refusals[0] would then
// read the sweep's count.
func bootRefusal(t *testing.T, logged *syncBuffer) map[string]any {
	t.Helper()
	for _, line := range gateFullLines(t, logged) {
		if line["trigger"] == "boot" {
			return line
		}
	}
	return nil
}

// claimsOfWakes is the claims a reading of the queue names, as a set.
func claimsOfWakes(waiting []api.WakeWaiting) map[claim.Token]bool {
	claims := map[claim.Token]bool{}
	for _, wake := range waiting {
		claims[wake.Claim] = true
	}
	return claims
}

// A boot over more stale claims than the rate refreshes the rate and no more: the gate grants one
// minute of the pacing and the pass posts nothing for the rest, so the wakes that start a newly
// admitted tree's work queue behind one minute of refreshes rather than behind the fleet
// (supervise.RefreshGate, dispatch://INFRA-2712 R1). What the refused claims cost is one line of
// the pass, naming how many were left, and nothing else: the lane re-reads every stale claim at
// every sweep, so nothing of them is remembered or lost.
//
// Then the admitted refreshes run their turns, which gives their credits back, and the sweep that
// follows posts the next rate's worth — claims the boot pass refused, none of them one the first
// round already refreshed. That is the drain the whole change is for: the fleet divided by the
// rate, rather than two wakes and a model turn for each session.
//
// The project controller's claim is posted whatever the gate holds, and it takes no credit: its
// relaunch is exempt from the pacing (supervise's reserveWake, claim.IsController), so it goes in
// the instant the boot pass reads it and says in its own line that the pacing did not hold it.
// Without that the one session an operator reads a running wave through would queue behind the
// wave it is reading.
//
// The negative control is the gate's own ask removed from the pass (every claim posted
// admitted): the whole fleet is then in the pacing at once, and the boot-line wait times out,
// since the gate never refuses any claim and writes no "gate is full" line.
func TestTheRefreshGateAdmitsTheRateAtEachSweepAndPostsTheControllerWhateverItHolds(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	// The daemon supervises the controller's own claim only where it launches it; an operator's
	// daemon stops that claim at boot instead (stopLaunchedController).
	cfg.ControllerLaunch = config.ControllerLaunchDaemon
	stale := 3 * testWakeRate
	tokens := waveClaimsOf(t, cfg, claim.RoleImplementer, stale, func(i int, token claim.Token) supervise.Claim {
		c := liveClaim(i, token, supervise.PodUpdateContract-1)
		// Idle rather than working: a worker in a turn takes no admission at all, and its turn's
		// end asks the gate instead (supervise's holdStaleRelaunch, afterTurn).
		c.State = supervise.StateIdle
		return c
	})
	controller := staleController(t, cfg)
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	// The hold keeps the first admitted claim's relaunch and the sweep's refresh pass from running
	// while the boot pass walks the claims. Without the hold on launches, the first admitted
	// claim's relaunch gives its credit back mid-pass and hands the pass a ninth credit. Without
	// the hold on the sweep, its refresh pass changes the shared gate (ReconcileOrphans's comment).
	release := rt.holdLaunches()

	d := startWaveDaemon(t, cfg, clock, rt, logged, func(o *overrides) { o.orphanSweep = 100 * time.Millisecond })
	t.Cleanup(release)

	// The boot pass posted the rate: the one line it wrote for the rest names every claim it
	// left, and the lane holds no more than the rate in the pacing at any reading after it.
	testwait.Eventually(t, "the boot pass to say it left claims to a later sweep", func() bool {
		return bootRefusal(t, logged) != nil
	})
	release()
	boot := bootRefusal(t, logged)
	if boot["claims"] != float64(stale-testWakeRate) {
		t.Fatalf("the boot pass left %v claims, want %d: it posts the rate and no more",
			boot["claims"], stale-testWakeRate)
	}
	first := awaitGate(t, d, testWakeRate)
	sweeps := len(rt.fake().CallsOf("ReconcileOrphans"))
	testwait.Eventually(t, "three sweeps over the claims the boot pass left", func() bool {
		return len(rt.fake().CallsOf("ReconcileOrphans")) >= sweeps+3
	})
	if held := refreshWakesWaiting(t, d); len(held) > testWakeRate {
		t.Fatalf("the lane holds %d refreshes in the pacing after three more sweeps, want at most the rate, %d",
			len(held), testWakeRate)
	}
	if got := len(rt.launches()); got > testWakeRate+1 {
		t.Fatalf("%d processes were relaunched while the first refreshes still wait, want at most the rate and the controller's own", got)
	}

	// The controller's claim went in the instant the pass read it, unpaced and holding none of
	// what the gate counts.
	testwait.Eventually(t, "the controller's own relaunch", func() bool { return rt.launchesOf(controller) == 1 })
	line, wrote := wakeLineOf(t, logged, controller)
	if !wrote || line["kind"] != string(supervise.WakePluginRefresh) || line["paced"] != false {
		t.Fatalf("the controller's wake line is %v, want a %s wake the pacing did not hold",
			line, supervise.WakePluginRefresh)
	}

	// Every admitted refresh runs at its turn, and the credit each took comes back there. The
	// clock moves on from timer to timer until each runs (advanceUntil), so no turn is run in the
	// instant of another's.
	for _, wake := range first {
		clock.advanceUntil(func() bool { return rt.launchesOf(wake.Claim) != 0 })
		testwait.Eventually(t, fmt.Sprintf("the relaunch of %s at its turn", wake.Claim), func() bool {
			return rt.launchesOf(wake.Claim) == 1
		})
	}

	// The sweep that follows posts the next rate's worth, over claims the first round left.
	next := awaitGate(t, d, testWakeRate)
	refreshed := claimsOfWakes(first)
	for _, token := range tokens {
		if rt.launchesOf(token) > 0 {
			refreshed[token] = true
		}
	}
	for _, wake := range next {
		if refreshed[wake.Claim] {
			t.Fatalf("the sweep after the first round posted %s again, want a claim the boot pass had left", wake.Claim)
		}
	}
	if len(refreshed)+len(next) > stale {
		t.Fatalf("the lane has acted on %d claims of %d, want no more than the fleet it read", len(refreshed)+len(next), stale)
	}
}

// staleRelaunchHeldLine is the line a machine writes where it takes the lane's post over a claim
// in a turn and holds the relaunch for that turn's end (supervise's holdStaleRelaunch). It is
// how the case below reads that such a claim was posted at all: it parks no wake and relaunches
// nothing until its turn ends, so the line is the only thing the post leaves behind.
const staleRelaunchHeldLine = "supervise: the process speaks another plugin contract; its relaunch waits for the agent's turn to end"

// A stale claim the boot's snapshot shows in a turn is posted and takes no credit, and the
// credits of that pass go to the claims the lane can relaunch now: "A claim in a turn takes no
// admission; its turn's end asks the gate, so it is relaunched then if a credit is free and at
// the next sweep otherwise" (requirement R2 of dispatch://INFRA-2712, afterTurn,
// holdStaleRelaunch).
//
// What an admission for such a claim would cost is the whole of the gate's point. The machine
// raises no relaunch for it, so the credit buys no wake, and it is held until the machine's own
// release lands — which is after this pass has walked every claim, since the pass posts to each
// claim's inbox and the decisions follow. A turn is minutes while the sweep is one, so the
// same claim takes another credit at every tick of its turn; and the stale set grows richer in
// claims in a turn as the wave drains, because a refreshed idle claim leaves the set and a
// working one stays, so the last idle stragglers would wait sweeps behind credits that raised
// nothing.
//
// The claims in a turn are still the lane's work, and both halves of that are read here: the
// pass posts each of them, which is the line the machine writes as it holds the relaunch
// (staleRelaunchHeldLine), and the count the state serves names them, because the lane has
// them left to refresh (claimsToRefresh).
//
// The negative control is the skip reverted (the StateWorking branch of refreshStalePlugins
// removed): the claims in a turn then take the credits of the boot pass, which this test reads
// at the claims that pass says it left to a later sweep — the idle ones it should have
// admitted among them.
func TestAStaleClaimInATurnIsPostedWithNoCreditWhileTheIdleClaimsTakeTheRate(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	// Twice the rate in a turn, so that a pass admitting them would run the gate dry before it
	// reached an idle claim, and twice the rate idle, so that the gate is full and the claims it
	// leaves are countable.
	inATurn := waveClaimsFrom(t, cfg, claim.RoleImplementer, 1, 2*testWakeRate,
		// liveClaim is working with a process of its own, which is the claim an earlier daemon
		// left mid-turn and the one this boot's snapshot reads.
		func(i int, token claim.Token) supervise.Claim {
			return liveClaim(i, token, supervise.PodUpdateContract-1)
		})
	idle := waveClaimsFrom(t, cfg, claim.RoleImplementer, 2*testWakeRate+1, 2*testWakeRate, func(i int, token claim.Token) supervise.Claim {
		c := liveClaim(i, token, supervise.PodUpdateContract-1)
		c.State = supervise.StateIdle
		return c
	})
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)
	// The hold keeps the first admitted claim's relaunch and the sweep's refresh pass from running
	// while the boot pass walks the claims. Without the hold on launches, the first admitted
	// claim's relaunch gives its credit back mid-pass and hands the pass a ninth credit. Without
	// the hold on the sweep, its refresh pass changes the shared gate (ReconcileOrphans's comment).
	release := rt.holdLaunches()

	d := startWaveDaemon(t, cfg, clock, rt, logged, func(o *overrides) { o.orphanSweep = 100 * time.Millisecond })
	// Registered after the daemon's own cleanup, so it runs first: a test that ends before the
	// pass's line lets the held launch go before the daemon is stopped.
	t.Cleanup(release)

	// The boot pass left exactly the idle claims it had no credit for: a claim in a turn is in
	// none of that count, since nothing refused it. It is read before the pacing is, because it
	// is the first thing a pass that spent its credits on claims in turns says of itself.
	testwait.Eventually(t, "the boot pass to say how many claims it left to a later sweep", func() bool {
		return bootRefusal(t, logged) != nil
	})
	release()
	boot := bootRefusal(t, logged)
	if boot["claims"] != float64(len(idle)-testWakeRate) {
		t.Fatalf("the boot pass left %v claims, want %d: the %d claims in a turn take no admission, so the %d idle ones less the rate are all it leaves",
			boot["claims"], len(idle)-testWakeRate, len(inATurn), len(idle))
	}

	// Every credit the pass granted went to a claim the lane can relaunch now.
	first := awaitGate(t, d, testWakeRate)
	working := claimsOfTokens(inATurn)
	for _, wake := range first {
		if working[wake.Claim] {
			t.Fatalf("the refresh of %s is in the pacing, want none of the claims in a turn there: their relaunch waits for the turn's end and takes no wake now", wake.Claim)
		}
	}

	// Each of them was posted all the same, and holds its relaunch for the end of its turn with
	// its process untouched.
	for _, token := range inATurn {
		testwait.Eventually(t, fmt.Sprintf("%s to hold the relaunch the boot pass posted it", token), func() bool {
			for _, line := range loggedLines(t, logged.String(), staleRelaunchHeldLine) {
				if line["claim"] == string(token) && line["trigger"] == "boot" {
					return true
				}
			}
			return false
		})
		// A wrongful relaunch of this claim, one the hold keeps from completing, is counted here
		// because the runtime records a launch before it awaits the hold (record, then await). With
		// the reverse order the record would race this check after release().
		if got := rt.launchesOf(token); got != 0 {
			t.Fatalf("%s was relaunched %d times while its turn runs, want none: the turn's end is what raises its relaunch", token, got)
		}
	}

	// And the lane still has them to do, which is what the count the state serves says of a
	// fleet whose claims are in turns (claimsToRefresh).
	if left := d.state().ClaimsToRefresh; left < len(inATurn) {
		t.Fatalf("the state says the lane has %d claims to refresh, want at least the %d in a turn: their relaunch is still owed", left, len(inATurn))
	}
}

// claimsOfTokens is a set of the tokens given, for a membership test over a wave's own claims.
func claimsOfTokens(tokens []claim.Token) map[claim.Token]bool {
	set := make(map[claim.Token]bool, len(tokens))
	for _, token := range tokens {
		set[token] = true
	}
	return set
}

// A restart while the pacing still holds a wave loses no wake and runs none twice: the claims the
// first daemon launched are re-adopted, the claims whose turn had not come are still launching
// with no process recorded, and the second daemon raises them again as its own wave, at its own
// pace. Counted over both daemons, every claim of the wave is launched exactly once.
//
// The negative control is the pacing reverted, the rate at 0: the first daemon then launches the
// whole wave before the restart (TestWithNoPacingTheBootWaveGoesOutInOneTick), and there is no
// wave left for a restart to lose.
func TestARestartRaisesTheWakesStillWaitingAndEachHappensOnce(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)
	waiting := awaitWave(t, d, rt, tokens)

	// A few turns of the wave go out, and the daemon is stopped with the rest still waiting.
	const before = 3
	runWave(t, clock, rt, waiting[:before], 1)
	stillWaiting := waitingWakes(t, d)
	if len(stillWaiting) != waveSize-before-1 {
		t.Fatalf("%d wakes wait at the restart, want the %d the wave has left", len(stillWaiting), waveSize-before-1)
	}
	launchedFirst := map[claim.Token]int{}
	for _, launch := range rt.launches() {
		launchedFirst[launch.claim]++
	}
	d.stop()

	rebindHeldPorts(t, &cfg)
	restartClock, restartLog := newWaveClock(), &syncBuffer{}
	restarted := newWaveRuntime(restartClock)
	restartOrigin := restartClock.Now()
	second := startWaveDaemon(t, cfg, restartClock, restarted, restartLog, nil)

	// The wave the restart finds is exactly the wakes the stop left waiting: the claims already
	// launched record a process and are re-adopted, never launched again.
	again := awaitWave(t, second, restarted, wakeClaims(stillWaiting))
	assertSpread(t, "the restart's own wave", launchMoments(runWave(t, restartClock, restarted, again, 1)), restartOrigin)

	total := map[claim.Token]int{}
	for token, count := range launchedFirst {
		total[token] += count
	}
	for _, launch := range restarted.launches() {
		total[launch.claim]++
	}
	for _, token := range tokens {
		if total[token] != 1 {
			t.Fatalf("%s launched %d times over the restart, want exactly once: no wake of the wave is lost and none runs twice",
				token, total[token])
		}
	}
	if left := waitingWakes(t, second); len(left) != 0 {
		t.Fatalf("wakesWaiting once the restart's wave has gone = %+v, want none", left)
	}
}

// dispatch://INFRA-5472: a restart while the pacing holds the relaunch of a process the daemon
// found dead raises that relaunch again in the restart's own wave, beside the unfinished launches,
// and does not wait for the runtime to report the death a second time. Such a claim records the
// dead process (the park writes nothing of it), so boot restores it as live rather than as an
// unfinished launch, and before this the only path that raised its relaunch again was the
// sweep's next report of the death. In an issue pod whose roles container restarted, that report
// waits for the pod's launcher to reconnect and say it runs no child, which is a probe interval
// after boot: by then the boot wave holds the pacing, and the relaunch went in behind all of it
// (in the outage this was filed from, a pod's five roles whose turns were due 53 minutes after a
// restart ran 67 minutes after it, behind the 248 unfinished launches that restart raised first).
//
// What the stored claim says is what the boot reads: the death was charged (DeathCharged), so
// no new report is needed to know the process is gone. That relaunch is the one the death
// raised, so the report that does come later decides nothing, and no death is charged twice.
func TestARestartRaisesTheRelaunchOfARecordedDeathInItsOwnWave(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	dead := waveClaimsFrom(t, cfg, claim.RoleImplementer, waveSize+1, 1, func(i int, token claim.Token) supervise.Claim {
		return liveClaim(i, token, api.DaemonAPIVersion())
	})[0]
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)
	awaitWave(t, d, rt, tokens)
	// The roles container of the dead claim's pod restarted: the runtime reports its process gone,
	// and the daemon charges the death and parks the relaunch behind the wave.
	recorded := d.claim(dead)
	death := runtime.Observation{Locator: *recorded.Locator, Kind: runtime.Gone, At: clock.Now(), OutOfMemory: true,
		Detail: "pod legion-acme-1 (uid 1) role implementer's launcher reports no child; container roles restarted 1 times"}
	rt.fake().Emit(death)
	testwait.Eventually(t, "the relaunch of the dead process to wait its turn behind the wave", func() bool {
		return slices.ContainsFunc(waitingWakes(t, d), func(w api.WakeWaiting) bool { return w.Claim == dead })
	})
	charged := d.claim(dead).Budgets
	launchedFirst := map[claim.Token]int{}
	for _, launch := range rt.launches() {
		launchedFirst[launch.claim]++
	}
	if launchedFirst[dead] != 0 {
		t.Fatalf("the dead claim launched %d times before the restart, want none: its relaunch waits its turn", launchedFirst[dead])
	}
	d.stop()

	rebindHeldPorts(t, &cfg)
	restartClock, restartLog := newWaveClock(), &syncBuffer{}
	restarted := newWaveRuntime(restartClock)
	restartOrigin := restartClock.Now()
	second := startWaveDaemon(t, cfg, restartClock, restarted, restartLog, nil)

	// The runtime reports nothing of the dead process to this daemon: its launcher has not
	// reconnected. The wave is every unfinished launch the first daemon had not run, and the
	// relaunch of the death with them.
	var left []claim.Token
	for _, token := range tokens {
		if launchedFirst[token] == 0 {
			left = append(left, token)
		}
	}
	left = append(left, dead)
	again := awaitWave(t, second, restarted, left)
	inWave := slices.ContainsFunc(again, func(w api.WakeWaiting) bool { return w.Claim == dead }) ||
		slices.ContainsFunc(restarted.launches(), func(l waveLaunch) bool { return l.claim == dead })
	if !inWave {
		t.Fatalf("the restart's wave of %d wakes holds no relaunch of %s, whose death the first daemon recorded", len(left), dead)
	}

	// The launcher reconnects and reports the death again. The relaunch the boot raised is that
	// death's relaunch, so the report reserves no second wake and moves no turn. Where the burst
	// let that relaunch straight out, it has already replaced the process the report is about.
	if slices.ContainsFunc(again, func(w api.WakeWaiting) bool { return w.Claim == dead }) {
		restarted.fake().Emit(death)
		testwait.Eventually(t, "the late report of the recorded death to be judged", func() bool {
			return second.claim(dead).ProcessGone
		})
		assertQueueLeft(t, second, "the late report of the recorded death", again)
	}
	assertSpread(t, "the restart's own wave", launchMoments(runWave(t, restartClock, restarted, again, 1)), restartOrigin)

	for _, token := range append(slices.Clone(tokens), dead) {
		launches := launchedFirst[token] + restarted.launchesOf(token)
		if launches != 1 {
			t.Fatalf("%s launched %d times over the restart, want exactly once", token, launches)
		}
	}
	for _, launch := range restarted.launches() {
		if launch.claim == dead && !launch.resumed {
			t.Fatalf("%s was spawned rather than resumed; the relaunch of a death comes back on its recorded session", dead)
		}
	}
	if got := second.claim(dead).Budgets; got.Deaths != charged.Deaths || got.LaunchFailures != charged.LaunchFailures {
		t.Fatalf("the dead claim has %d deaths and %d launch failures after the restart, want the %d and %d the first daemon charged: one death is charged once",
			got.Deaths, got.LaunchFailures, charged.Deaths, charged.LaunchFailures)
	}
	if left := waitingWakes(t, second); len(left) != 0 {
		t.Fatalf("wakesWaiting once the restart's wave has gone = %+v, want none", left)
	}
}

// R2 of dispatch://INFRA-976/spec asks of a waiting wake that it lose nothing, not only that its
// claim still decide: an operator's suspend of a claim whose wake waits over no process writes no
// outbox row and, were it held, would live in the machine's memory alone, so a restart inside the
// tens of minutes such a wake waits would forget the drain while the claim stood persisted
// launching — and boot relaunches every unfinished launch it finds (launchUnfinished), the claim
// the operator drained among them. Decided where it arrives, the suspension is written: the
// restart finds the claim suspended, raises no wake for it and launches nothing of it, while
// every other claim of the wave is still woken exactly once.
//
// The negative control is the suspension held for the wake's turn instead: the claim is then
// stored launching when the daemon stops, the restart counts it among the unfinished launches,
// and it is relaunched — the drain undone by a restart nobody connected to it.
func TestASuspendDecidedWhileTheWakeWaitedSurvivesARestart(t *testing.T) {
	t.Parallel()
	cfg := waveConfig(t)
	tokens := waveClaims(t, cfg, claim.RoleImplementer, func(i int, _ claim.Token) supervise.Claim { return unfinishedLaunch(t, i) })
	clock, logged := newWaveClock(), &syncBuffer{}
	rt := newWaveRuntime(clock)

	d := startWaveDaemon(t, cfg, clock, rt, logged, nil)
	waiting := awaitWave(t, d, rt, tokens)

	// The claim the operator drains is the last of the queue, whose turn is the whole wave away.
	drained := waiting[len(waiting)-1].Claim
	status, body := d.request(http.MethodPost, "/legion/v1/operator/claims/"+string(drained)+"/suspend", nil, true)
	if status != http.StatusOK {
		t.Fatalf("the suspend of a waiting claim = %d; body %s, want 200 with the claim suspended", status, body)
	}
	if stored := storedClaim(t, cfg, drained); stored.State != supervise.StateSuspended || stored.SuspendedBy != supervise.SuspendedByOperator {
		t.Fatalf("the stored claim is %s suspended by %q before the restart, want %s by the operator",
			stored.State, stored.SuspendedBy, supervise.StateSuspended)
	}
	launchedFirst := map[claim.Token]int{}
	for _, launch := range rt.launches() {
		launchedFirst[launch.claim]++
	}
	d.stop()

	rebindHeldPorts(t, &cfg)
	restartClock, restartLog := newWaveClock(), &syncBuffer{}
	restarted := newWaveRuntime(restartClock)
	restartOrigin := restartClock.Now()
	second := startWaveDaemon(t, cfg, restartClock, restarted, restartLog, nil)

	// The drained claim comes back suspended, and the wave the restart raises is the rest of the
	// queue: the claim already launched records a process and is re-adopted, and the drained one is
	// no unfinished launch at all.
	if c := second.claim(drained); c.State != string(supervise.StateSuspended) || c.SuspendedBy != string(supervise.SuspendedByOperator) {
		t.Fatalf("after the restart the drained claim is %s suspended by %q, want %s by the operator",
			c.State, c.SuspendedBy, supervise.StateSuspended)
	}
	rest := slices.DeleteFunc(wakeClaims(waiting), func(token claim.Token) bool { return token == drained })
	again := awaitWave(t, second, restarted, rest)
	for _, wake := range again {
		if wake.Claim == drained {
			t.Fatalf("the restart holds a wake for the drained claim, %+v, want none: it is suspended, not an unfinished launch", wake)
		}
	}
	assertSpread(t, "the restart's own wave", launchMoments(runWave(t, restartClock, restarted, again, 1)), restartOrigin)

	total := map[claim.Token]int{}
	for token, count := range launchedFirst {
		total[token] += count
	}
	for _, launch := range restarted.launches() {
		total[launch.claim]++
	}
	for _, token := range tokens {
		want := 1
		if token == drained {
			want = 0
		}
		if total[token] != want {
			t.Fatalf("%s launched %d times over the restart, want %d: the drained claim is relaunched never and every other wake happens once",
				token, total[token], want)
		}
	}
	if c := second.claim(drained); c.State != string(supervise.StateSuspended) {
		t.Fatalf("the drained claim is %s once the restart's wave has gone, want it left %s", c.State, supervise.StateSuspended)
	}
	if left := waitingWakes(t, second); len(left) != 0 {
		t.Fatalf("wakesWaiting once the restart's wave has gone = %+v, want none", left)
	}
}

// pacedLaneTree is a lane tree whose claims' launches wait in a pacer whose limiter a wave of forty
// has already spent, so the next launch this issue raises is held exactly as the fortieth of a
// roll is: the limiter is the daemon's own, at the shipped pace, and the pacer and the machines
// keep the lane's own held clock so a wake's turn is a moment the test fires. The deps are set
// before any machine exists, which is how the daemon sets them (newSupervisor, then run's own
// Deps).
func pacedLaneTree(t *testing.T, log *slog.Logger) *laneTree {
	t.Helper()
	tree := startLaneTree(t, log)
	limiter := pacedWakes()
	tree.runner.supervisor.deps.Clock = tree.clock
	tree.runner.supervisor.deps.WakePace = wakePaceOf(limiter, tree.clock)
	for range waveSize {
		limiter.Reserve(tree.clock.Now())
	}
	return tree
}

// waitingWakeOf is the wake the pacing holds over the issue's role, as the machine publishes it.
func waitingWakeOf(t *testing.T, tree *laneTree, role claim.Role) (*supervise.Machine, supervise.WakeWaiting) {
	t.Helper()
	token := mustClaimToken(t, tree.root.Key, role)
	machine, ok := tree.runner.supervisor.Machine(token)
	if !ok {
		t.Fatalf("no machine for %s", token)
	}
	wake := machine.View().WakeWaiting
	if wake == nil {
		t.Fatalf("the pacing holds no wake over %s, want the launch its start raised", token)
	}
	return machine, *wake
}

// The issue's lane runs on while the wake its start raised still waits: the start row finishes
// rather than holding the lane until the claim's turn, the suspend that follows it runs on the
// same lane and is decided there and then, and no row of the issue is ever held long enough to
// raise the daemon's held-row warning — two minutes of lease ticks pass with the wake still
// waiting and nothing is logged. The suspend of that claim is decided where it lands, since the
// claim records no process while its wake waits, and the wake goes with it.
//
// The negative control is this same wait held inside the machine's decision, where the gated
// runtime holds the architect's start: the suspend is then not decided until that start returns,
// and the issue's lane logs the row held behind it
// (TestARunningLifecycleRowLogsEachRowHeldBehindItOnceItHasWaitedLong pins that shape).
func TestALaneRunsOnWhileTheClaimsWakeWaits(t *testing.T) {
	t.Parallel()
	var logged syncBuffer
	tree := pacedLaneTree(t, slog.New(slog.NewJSONHandler(&logged, nil)))

	// Where the clock stands when the start runs is the moment the gate reserves from, so the wait
	// the wake's timer was armed for is its turn less this.
	reservedAt := tree.clock.Now()
	tree.commit(t, "architect-start", tree.start(t, claim.RoleArchitect))
	testwait.Eventually(t, "the start row to finish while the wake it raised waits", func() bool {
		return outboxRows(t, tree.pool) == 0
	})
	machine, wake := waitingWakeOf(t, tree, claim.RoleArchitect)
	if wake.Kind != "launch" || wake.At.Sub(tree.clock.Now()) < testWakeInterval {
		t.Fatalf("the wake the start raised is %+v, want a launch at least one interval out from %s", wake, tree.clock.Now())
	}
	if spawned := spawnedRoles(tree.rt); len(spawned) != 0 {
		t.Fatalf("the runtime launched %v while the wake waits, want nothing", spawned)
	}

	// A row of another lane of the same issue — the board lane's status write — runs while that
	// claim's wake still waits: the lanes of an issue are not held behind one another, and none of
	// them is held behind a wake.
	tree.commit(t, "board-status", mustOutboxRow(t, tree.root.Key,
		record.OrdinaryStatusWrite("in_progress", "todo", ""), tree.clock.Now()))
	testwait.Eventually(t, "the board row of the same issue to run while the wake waits", func() bool {
		return tree.client.count() == 1 && outboxRows(t, tree.pool) == 0
	})

	// Two minutes of lease ticks with the wake still waiting — the harness holds every timer, the
	// wake's own among them — and no row of the issue is held behind a running one, so nothing is
	// logged for an operator to look at.
	for range int(heldWarnAfter/(outboxLease/3)) + 1 {
		tree.clock.advance(outboxLease / 3)
		tree.clock.fire(outboxLease / 3)
	}
	if held := heldWarnings(t, logged.String()); len(held) != 0 {
		t.Fatalf("the lane logged %v held behind a running row, want none: no row waits on a wake's turn", held)
	}
	if rows := outboxRows(t, tree.pool); rows != 0 {
		t.Fatalf("%d rows are left while the wake waits, want none: each row of the issue ran where it stood", rows)
	}
	if _, still := waitingWakeOf(t, tree, claim.RoleArchitect); still.At != wake.At {
		t.Fatalf("the wake is due at %s after two minutes of ticks, want the turn it already held, %s", still.At, wake.At)
	}

	// The suspend of that same claim: the machine decides it the moment the row runs, and the row
	// finishes there. The claim records no process while its wake waits, so the suspension has no
	// process to protect and nothing to wait for (holdSuspendUntilReady): it suspends the claim
	// where it arrives — written, so a restart relaunches nothing — and takes the wake with it,
	// rather than answering the wait every durable caller retries on and landing at a turn tens of
	// minutes out.
	suspend := mustOutboxRow(t, tree.root.Key, record.SuperviseRequest{Op: "suspend", Tree: tree.root.Tree,
		Role: claim.RoleArchitect, Generation: tree.root.Generation}, tree.clock.Now())
	tree.commit(t, "architect-suspend", suspend)
	testwait.Eventually(t, "the suspend row to finish with the claim whose wake waited", func() bool {
		return outboxRows(t, tree.pool) == 0
	})
	if c := machine.Claim(); c.State != supervise.StateSuspended || c.SuspensionHeld {
		t.Fatalf("the claim whose wake waited is %s with suspensionHeld %v, want %s with nothing held",
			c.State, c.SuspensionHeld, supervise.StateSuspended)
	}
	if still := machine.View().WakeWaiting; still != nil {
		t.Fatalf("the pacing holds %+v over the suspended claim, want the wake gone with the suspension", *still)
	}

	// The moment the wake would have had: its place went with the suspension, so the turn the
	// pacer reserved for it comes — the pacer's own timer, the one that fires there, since that
	// turn's token is drawn — and lets nothing of this claim out: nothing is launched. Before the
	// place-based pacing the wake's own timer was disarmed and nothing fired at all.
	if fired := tree.clock.fire(wake.At.Sub(reservedAt)); fired != 1 {
		t.Fatalf("%d timers fired at the turn the dropped wake held, want the pacer's own turn alone: the suspension gave the wake's place up", fired)
	}
	if c := machine.Claim(); c.State != supervise.StateSuspended {
		t.Fatalf("the suspended claim is %s at the turn its wake held, want it left %s", c.State, supervise.StateSuspended)
	}
	if spawned := spawnedRoles(tree.rt); len(spawned) != 0 {
		t.Fatalf("the runtime launched %v at the suspended claim's turn, want nothing", spawned)
	}
}

// A second start of a claim whose wake the pacing already holds takes no second place and starts
// no second launch: the wake keeps the place it had, a place joined after it is let out one turn
// after that place rather than two, and the runtime is asked for nothing. The sweep of a wave
// re-posts such a start every tick, so a second place each time would push the whole queue behind
// it a turn further out. A waiting place draws no token, so where this test once read the
// limiter's next reservation it reads the estimate of a probe place joined behind the wake.
//
// The negative control is the same wave with the pacing off (the rate at 0): the first start then
// launches at once, there is no wake for a second start to meet, and
// TestWithNoPacingTheBootWaveGoesOutInOneTick holds that shape for the launches themselves.
func TestASecondStartOfAWaitingClaimTakesNoTokenAndStartsNoSecondLaunch(t *testing.T) {
	t.Parallel()
	tree := pacedLaneTree(t, nil)

	tree.commit(t, "architect-start", tree.start(t, claim.RoleArchitect))
	testwait.Eventually(t, "the start row to finish while the wake it raised waits", func() bool {
		return outboxRows(t, tree.pool) == 0
	})
	_, wake := waitingWakeOf(t, tree, claim.RoleArchitect)

	tree.commit(t, "architect-start-again", tree.start(t, claim.RoleArchitect))
	testwait.Eventually(t, "the second start row to finish", func() bool { return outboxRows(t, tree.pool) == 0 })

	if spawned := spawnedRoles(tree.rt); len(spawned) != 0 {
		t.Fatalf("the second start launched %v, want nothing: the claim is already launching", spawned)
	}
	if _, still := waitingWakeOf(t, tree, claim.RoleArchitect); still.At != wake.At {
		t.Fatalf("the wake is due at %s after the second start, want the turn it already held, %s", still.At, wake.At)
	}
	// A place joined now waits one turn behind this claim's, which the estimate counts at the
	// limiter's pace, the interval and the mean of its jitter (wakepace.Limiter.Pace): a second
	// place would have put it a further turn out.
	turn := pacedWakes().Pace()
	probe := tree.runner.supervisor.deps.WakePace.Pacer.Join(wakepace.Second)
	defer probe.Leave()
	if due := probe.Estimate(); !due.Equal(wake.At.Add(turn)) {
		t.Fatalf("a place joined after the second start is due at %s, %s past this claim's turn, want %s past it: the second start took a place",
			due, due.Sub(wake.At), turn)
	}
}

// noticeRowOf is the notice row of one issue, and whether the outbox holds one.
func noticeRowOf(t *testing.T, pool *store.Pool, issue string) (noticeRow, bool) {
	t.Helper()
	var row noticeRow
	// A notice the pacing reserved no moment for carries no paced_at at all (omitzero).
	var pacedAt *time.Time
	err := pool.QueryRow(context.Background(), `select id, (payload->>'paced_at')::timestamptz, created_at, next_at
		from outbox where kind = $1 and issue = $2 order by id`, string(record.OutboxKindNotice), issue).Scan(&row.id, &pacedAt, &row.createdAt, &row.nextAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return noticeRow{}, false
	}
	if err != nil {
		t.Fatalf("read the notice row of %s: %v", issue, err)
	}
	if pacedAt != nil {
		row.pacedAt = pacedAt.UTC()
	}
	row.createdAt, row.nextAt = row.createdAt.UTC(), row.nextAt.UTC()
	return row, true
}

// A ready of an architect whose own catch-up waits in a queue of forty leaves that catch-up
// exactly where the queue holds it — the ready releases the notices that waited for the architect
// to come back, and this wake is waiting for a turn instead — and the minute that turn falls in
// still holds no more than the rate plus the burst. A later notice of the same tree, written while
// the catch-up waits, is published after it and never before it, so the architect is woken once
// and reads the later notice in the turn that wake starts.
//
// The negative control is the pacing reverted for this lane, the engine given no hold hook
// (TestWithNoPacingTheCatchUpWaveIsWrittenDueAtOnce): the catch-up is due at once, the ready
// has nothing to leave where it was, and the architect's minute holds the whole wave.
func TestAReadyAndALaterNoticeLeaveThePacedCatchUpWhereTheQueueHoldsIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	sup, _ := newOutboxSupervisor(t, "legion", t.TempDir())
	clock := &waveClock{now: wakeOrigin}
	// A jitter whose mean is half an interval, as the limiter's contract states (wakepace.New),
	// and which varies, as assertSpread asks: alternately a quarter and three quarters of an
	// interval. The pending turn already includes its draw when the later notice reads the
	// catch-up's estimate, and the eighteen turns ahead of the catch-up draw nine of each, so the
	// catch-up runs at exactly the due time the notice read (Limiter.Pace), and the notice and the
	// catch-up are due in the same drain.
	draws := 0
	limiter := wakepace.New(testWakeRate, testWakeBurst, func(interval time.Duration) time.Duration {
		draws++
		if draws%2 == 0 {
			return 3 * interval / 4
		}
		return interval / 4
	})
	pacing := testCatchUpPacing(t, pool, limiter, clock)
	publisher := &holderPublisher{}
	engine := wakeEngine(records, pacing, clock.Now)
	runner := &outbox{log: quietLogger(), pool: pool, dispatchProject: "LEGION", records: records, supervisor: sup,
		notices: publisher, trees: outboxTreeStore(t, pool), tokens: outboxTokens{}, project: "legion", stateDir: t.TempDir(),
		handlers: []intake.Handler{engine, admit.New(records, engine, 2, "legion", quietLogger())},
		now:      clock.Now, catchUps: pacing}

	for i := 1; i <= waveSize; i++ {
		key := fmt.Sprintf("LEGION-%d", i)
		runningArchitect(t, pool, records, sup, key)
		if err := runner.execute(ctx, startRow(t, key, wakeOrigin)); err != nil {
			t.Fatalf("start the running architect of %s: %v", key, err)
		}
	}

	// An architect from the middle of the queue, whose turn is minutes out.
	const woken = "LEGION-20"
	catchUp, ok := noticeRowOf(t, pool, woken)
	due := pacing.estimate(catchUp.id)
	if !ok || !catchUp.pacedAt.Equal(record.CatchUpHeldAt) || !catchUp.nextAt.Equal(record.CatchUpHeldAt) ||
		!due.After(clock.Now().Add(time.Minute)) {
		t.Fatalf("the catch-up of %s is %+v (estimate %s), want held with its estimate more than a minute out", woken, catchUp, due)
	}
	architect := mustClaimToken(t, woken, claim.RoleArchitect)

	if err := runner.releaseWaiting(ctx, architect); err != nil {
		t.Fatalf("release the notices waiting for %s: %v", architect, err)
	}
	if after, _ := noticeRowOf(t, pool, woken); !after.nextAt.Equal(catchUp.nextAt) {
		t.Fatalf("the catch-up of %s is due at %s after its architect's ready, want the turn the queue holds it at, %s",
			woken, after.nextAt, catchUp.nextAt)
	}
	rows := noticeRows(t, pool)
	letOut := make(map[int64]time.Time, len(rows))
	readLetOuts := func() {
		for _, row := range noticeRows(t, pool) {
			if row.paced() && !row.pacedAt.Equal(record.CatchUpHeldAt) {
				letOut[row.id] = row.pacedAt
			}
		}
	}
	readLetOuts()

	// The later notice of that tree, written while the catch-up waits and due at once.
	enqueueOutbox(t, pool, records, mustOutboxRow(t, woken, record.Notice{Kind: "phase-finished", Role: claim.RoleArchitect,
		Phase: phase.Planning, Summary: "the planner finished"}, clock.Now()))
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("drain the outbox while the catch-up waits: %v", err)
	}
	if got := publishedTo(t, publisher, woken); len(got) != 0 {
		t.Fatalf("published %v to the architect of %s while its catch-up waits, want nothing: it is woken once, by the catch-up", got, woken)
	}

	letOutCatchUps(t, clock, 19)
	readLetOuts()
	if err := runner.RunOnce(ctx); err != nil {
		t.Fatalf("drain the outbox at the catch-up's moment: %v", err)
	}
	if got := publishedTo(t, publisher, woken); fmt.Sprint(got) != "[catch-up phase-finished]" {
		t.Fatalf("published %v to the architect of %s, want the catch-up and then the notice written behind it", got, woken)
	}
	letOutCatchUps(t, clock, waveSize-20)
	readLetOuts()
	moments := make([]time.Time, 0, len(rows))
	for _, row := range rows {
		moments = append(moments, letOut[row.id])
	}
	assertSpread(t, "the queue after the architect's ready", moments, wakeOrigin)
}

// publishedTo is the kind of each notice published to the issue's architect, in order.
func publishedTo(t *testing.T, publisher *holderPublisher, issue string) []string {
	t.Helper()
	_, delivered := publisher.snapshot()
	var kinds []string
	for _, published := range delivered {
		if published.topic != architectTopic(t, issue) {
			continue
		}
		notice, ok := published.payload.(record.Notice)
		if !ok {
			t.Fatalf("the architect of %s was published %T, want a notice", issue, published.payload)
		}
		kinds = append(kinds, string(notice.Kind))
	}
	return kinds
}
