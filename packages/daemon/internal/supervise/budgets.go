package supervise

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/wakepace"
)

// Budgets are a claim's retry counters, each a separate policy with its own reset point.
//
//   - LaunchFailures: launches that never became a working agent — a spawn or resume the runtime
//     refused, a process that died, one whose agent never registered or registered and never said
//     it was ready. Reset by the agent's ready: a registration alone proves nothing about the
//     next launch. A report that finds an agent already up running, while the relaunch of the
//     death it ends waits, drops that relaunch and resets the count as the relaunch's own ready
//     would have (dropOutlivedRelaunch). Every retry starts it over too, the workflow's own
//     included (retry), so the moments of the same failures are kept beside it
//     (Claim.LaunchFailureTimes), and those only a ready or a retry a person or the controller
//     asks clears: a claim the limit of whose launches failed within the hour waits out that hour
//     whatever retried it (launchFailuresFull).
//   - Deaths: processes that died after their agent was ready with work outstanding — a pending
//     task, or a turn the agent had begun and not ended, whether or not a task was behind it
//     (chargeDeath). The relaunch reaches ready again whatever killed the last process, so ready
//     cannot bound these; an agent that dies in its turn each time it is woken would otherwise be
//     relaunched for ever. The count ends with the work it was charged against: the task's retire
//     (retirePending) or a turn that ends normally (turnEnded), either of which says the agent got
//     through what it was doing. A death with no turn open and nothing pending is not counted: a
//     parked agent — idle, holding no task — that the environment kills now and then is relaunched
//     however often it happens. Bounded by the launch failure limit.
//   - PromptFailures: prompts the agent refused, acknowledged prompts that started no turn, and
//     prompts refused after their acknowledgement. A prompt lost to the transport, not sent for
//     want of a connection, or refused because the agent is in a turn of its own (Oh My Pi's busy
//     answer or the Claude Code bridge's, before or after its acknowledgement, or as a result that
//     ran no turn), is re-queued at no charge. Which events charge this budget, and the other two,
//     is one policy's (Charges, outcome.go). Reset by a started turn.
//   - PromptRetires: processes retired because PromptFailures ran out. Reset by a started turn,
//     never by the relaunch itself — a claim that keeps acknowledging and never turning runs out.
type Budgets struct {
	LaunchFailures int
	Deaths         int
	PromptFailures int
	PromptRetires  int
}

// Limits are where each budget runs out: three launch failures, three prompt failures, and two
// prompt retirements in the shipped daemon. The caller reads them from its configuration.
// LaunchFailures bounds Deaths as well: both count processes that did not survive.
type Limits struct {
	LaunchFailures int
	PromptFailures int
	PromptRetires  int
}

// Spent is whether a failure that left the claim's budgets at b spent any of them: one at or past
// its limit in l, deaths measured against the launch failure limit as chargeDeath measures them. A
// failure that spent none, a provider error's run of refused turns (turnOutcome) or a prompt
// refused at launch (promptRefused), failed the claim on its own account.
func (b Budgets) Spent(l Limits) bool {
	return spentAt(b.LaunchFailures, l.LaunchFailures) || spentAt(b.Deaths, l.LaunchFailures) ||
		spentAt(b.PromptFailures, l.PromptFailures) || spentAt(b.PromptRetires, l.PromptRetires)
}

// spentAt is whether count has reached limit, a limit of 0 being none.
func spentAt(count, limit int) bool { return limit > 0 && count >= limit }

// OneAttemptLeft is what b, the budgets a claim failed with, leaves the half-open retry of a
// production check's look (RequestRetry.OneAttemptLeft): each budget the failure spent (Spent) set
// one attempt short of its limit in l, and every other count as the failure left it, so one more
// failure of the same kind fails the claim again. A failure that spent none of them leaves nothing
// to keep, and the retry starts a fresh run, as every other retry does: the zero Budgets.
func (b Budgets) OneAttemptLeft(l Limits) Budgets {
	if !b.Spent(l) {
		return Budgets{}
	}
	short := func(count *int, limit int) {
		if spentAt(*count, limit) {
			*count = limit - 1
		}
	}
	short(&b.LaunchFailures, l.LaunchFailures)
	short(&b.Deaths, l.LaunchFailures)
	short(&b.PromptFailures, l.PromptFailures)
	short(&b.PromptRetires, l.PromptRetires)
	return b
}

// FailureCause is the one word for what failed a claim, chosen by the site that fails it rather
// than read back out of the sentence that site writes (Claim.Failure): one sentence covers four
// different events today, and a reader of it cannot tell a dead process from an agent that never
// came up. The set is closed, so an agent choosing between a retry and an escalation reads a word
// it can decide on and the sentence stays for the person behind it.
//
// It answers a different question than Outcome, which is why the two are two types. An Outcome is
// one event and whether it charges a budget (Charges), and it is never stored. A FailureCause is
// what ended a claim, stored on the claim (Claim.FailureCause, Claim.PendingCause), and served as
// `failure.cause` and `pendingCause`. Many prompt outcomes share prompt_retires_exhausted.
// Other outcome-derived causes come from failureCause. The provider classifier reads the refusal
// code separately to identify a policy hold (classifyProviderError).
type FailureCause string

const (
	// CauseLaunchRefused: the runtime refused the launch until the launch budget ran out, or
	// refused it in a way no try changes, a system prompt past the start frame (launchTries,
	// promptRefused), with no other cause pending for the relaunch it refused.
	CauseLaunchRefused FailureCause = "launch_refused"
	// CauseDied: the process died until the deaths or the launch budget ran out (died, directly
	// and through relaunchAfterFailure).
	CauseDied FailureCause = "died"
	// CauseNeverRegistered: the agent did not register before its deadline, or registered and
	// never said it was ready, until the launch budget ran out (registrationDeadline). The one
	// word covers both, which is what the deadline itself does.
	CauseNeverRegistered FailureCause = "never_registered"
	// CauseStalePlugin: a relaunch onto the daemon's own plugin contract that ran out
	// (staleRegistration).
	CauseStalePlugin FailureCause = "stale_plugin"
	// CausePromptRetiresExhausted: the prompt retirements ran out (chargePrompt).
	CausePromptRetiresExhausted FailureCause = "prompt_retires_exhausted"
	// CauseProviderError: a provider error that cannot clear ended the claim's turn, as the
	// result of the prompt that turn ran says (providerErrored), or as the report of a turn that
	// ran no prompt of the daemon's says (unpromptedTurnEnded), which is the provider refusing to
	// run this session's turns: the one thing a reader of the word has to act on. A claim an
	// earlier daemon failed can carry it for a run of refused turns that reached the launch failure
	// limit, which fails no claim now (turnOutcome); the sentence beside the word says which it was.
	CauseProviderError FailureCause = "provider_error"
	// CauseCyberPolicy: OpenAI refused the session's content for cyber policy, or Oh My Pi held a
	// request after such a refusal (Oh My Pi's class `cyber_policy`). No live path writes it: such
	// a refusal clears (classifyProviderError), since the turn goes on in the same session on the
	// next model of the chain and only the refused model's cooldown, which no prompt ends, decides
	// when the session goes back to it. A daemon before this one failed claims under it and stored
	// them as `provider_error` with claims.held_for beside it; migration
	// 20261205174728_release_cyber_policy_holds released them, and each reads back as failed under
	// CauseProviderError. The word stays in the API's closed set of causes (contract entry
	// 20261125174608, cyber-policy), which plugins of that contract read.
	CauseCyberPolicy FailureCause = "cyber_policy"
	// CauseUnrecorded: the claim failed before the daemon recorded a cause. No live path writes
	// it; the migration that adds the column writes it for every stored failure whose sentence
	// does not say which event wrote it.
	CauseUnrecorded FailureCause = "unrecorded"
)

// FailureCauses is the closed set the constants above are, in the order they are declared: the
// roster of the set, which nothing in Go can read off the constants themselves. A cause added
// here with no word added to the `legion-api.ts` enum of the same set would make every strict
// plugin refuse the whole state body, so the two are pinned to each other through one file both
// suites read: `internal/api`'s TestFailureCausesGolden writes this list to
// `packages/contracts/fixtures/daemon-api/failure-causes.json`, and
// `packages/contracts/src/legion-api.test.ts` holds that file equal to `LEGION_FAILURE_CAUSES`.
// The roster itself is kept by hand beside the constants: a constant added above and left out of
// this list fails no test, so add every new cause here as well. What the fixture ties is this
// list to the enum, so a word added to one of those two alone fails one of the suites.
var FailureCauses = []FailureCause{
	CauseLaunchRefused,
	CauseDied,
	CauseNeverRegistered,
	CauseStalePlugin,
	CausePromptRetiresExhausted,
	CauseProviderError,
	CauseCyberPolicy,
	CauseUnrecorded,
}

// relaunchAfterFailure relaunches the same session after a process that did not survive, once its
// turn in the wake pacing has come (reserveWake). Whether o charges is the policy's (Charges).
// Where it does, one launch failure is counted (chargeLaunch) and the relaunch waits the backoff
// for the failures charged so far (backOff), or the claim fails when the budget is spent. Where it
// does not, nothing is counted and no backoff is waited (Charges says which ends those are): the
// backoff spaces out the failures charged against the claim, and this end is none of them. That
// relaunch is launch itself, on the caller's turn (launchAfter), with the one lifecycle check and
// the retry every launch has. A death is charged once however often its relaunch is raised
// (deathLaunchFailureCharged).
//
// A relaunch the tree lifecycle refuses (its cleanup reserved) is checked before the charge, so
// it costs none; one whose process is already stopped is relaunchRefused's. That check is a guard
// of this site's and no outcome question: it asks whether the tree may launch at all, which no
// event of the claim's answers. The retry relaunchRefused arms restores the machine's
// stale-plugin intent (retryHolding), so the kind that retry is recorded under is read off that
// same intent here (pluginIntent.waitsUnder, relaunchLater). No such intent is on the machine on
// this path today, since a relaunch after a failure is no relaunch of the stale-plugin lane, so
// the kind is the launch kind; it is read off the intent rather than written as the launch kind so
// that the two cannot drift apart.
//
// o is what failed the process this relaunch replaces, from the caller that saw it. Where the
// policy charges o, the cause derived from it (failureCause) is recorded on the claim before the
// charge: it is what the claim fails under when this budget runs out, and what a launch the
// runtime refuses on the way fails under too (launchTries, Claim.PendingCause). An outcome the
// policy charges nothing records no cause and leaves the one pending as it was: it fails nothing
// itself, so it has no word for the claim to fail under. The retry of a relaunch the lifecycle
// check refused carries the same outcome, which is why it is handed over in a closure rather than
// as the method value.
//
// ending is why the process the claim still records is let go, in the daemon's words, which the
// launch records with what that process ended (launch, letGo); noEnd where the caller let it go
// already (registrationDeadline), and the boot's replay of a decided death, whose let-go records
// nothing (relaunchRecordedDeath, recordEnd). It is the record's words and no outcome: what the
// policy reads is o alone.
//
// place is the place the caller already took for this relaunch in the wake pacing, as launchAfter
// takes it, and nil for every caller but the boot's replay of a recorded death
// (RecordedDeath.Place). The retry of a refused relaunch passes nil: it is raised anew, so it
// takes a place afresh.
func (m *Machine) relaunchAfterFailure(ctx context.Context, o runtime.Outcome, ending string, place *wakepace.Place) error {
	if !Charges(o) {
		return m.launchAfter(ctx, false, false, false, place, ending)
	}
	if err := m.checkLaunch(ctx); err != nil {
		return m.relaunchRefused(ctx, m.pluginRelaunch.waitsUnder(), func(ctx context.Context) error {
			return m.relaunchAfterFailure(ctx, o, ending, nil)
		}, err)
	}
	charging := !m.deathLaunchFailureCharged(failureCause(o))
	if failed, err := m.chargeRelaunch(ctx, o); failed {
		return err
	}
	// The charge — the count, its moment in the hour of failed launches and the cause it records
	// pending, which says a later raise of a death's relaunch charges none
	// (deathLaunchFailureCharged) — is written here, before the launch, where the launch could
	// otherwise return on its own lifecycle check (checkLaunch, relaunchRefused) or park in the wake
	// pacing over the process the claim still records (reserveWake, waitOnMachine), neither of
	// which writes the claim. Left in memory, a restart's replay of the death would charge it again
	// at the restart's moment, which moves its place in the hour and can hold the claim past the
	// hour of its real failures. A decision that let its process go
	// already (registrationDeadline) awaits the record of that let-go, which acts outside the
	// machine only once it lands (awaitRecord): this write would be that record, early, so it is
	// left to the write the launch makes of the claim launching with no process, which carries the
	// charge with it. A write the store would not take is owed and logged where it fails, and the
	// launch goes on under it, as died's write of the decision does.
	if charging && Charges(o) && m.awaitingRecord.empty() {
		return errors.Join(m.persist(ctx), m.launchAfter(ctx, true, false, false, place, ending))
	}
	return m.launchAfter(ctx, true, false, false, place, ending)
}

// chargeRelaunch counts o, an outcome the policy charges (Charges), against the launch budget,
// recording its cause on the claim (Claim.PendingCause), and fails the claim where that count spends
// the budget. It answers whether it failed the claim, and the failure's error. It is
// relaunchAfterFailure's count, and the whole of a registration deadline's whose count spends the
// budget: that deadline ends its process rather than replacing it, so no lifecycle check stands
// between its own check and the failure (registrationDeadline).
func (m *Machine) chargeRelaunch(ctx context.Context, o runtime.Outcome) (bool, error) {
	cause := failureCause(o)
	// Whether the count spends the budget is read before the count is made, by the one rule the
	// registration deadline reads too (relaunchSpends). A death an earlier raise of this relaunch
	// charged is in the count already: this raise counts nothing, and fails the claim only where
	// that count spent the budget.
	spent := m.relaunchSpends(o)
	if !m.deathLaunchFailureCharged(cause) {
		m.claim.PendingCause = cause
		m.chargeLaunch(o)
	}
	if !spent {
		return false, nil
	}
	return true, m.fail(ctx, cause, "launch failures ran out")
}

// deathLaunchFailureCharged is whether cause is a death whose launch failure an earlier raise of
// the same relaunch has already charged. A death's relaunch is raised as often as that one death
// is: by the report that decided it (died), by the sweep's next report of the same death, where
// the lifecycle check refused the relaunch before (relaunchRefused keeps such a claim over its
// dead process and arms no retry), and by the boot's replay of the death after a restart
// (relaunchRecordedDeath). A report read as from outside the pod is one of those reports: the
// first judgement of a process stands, so judge sends such a report over a death died judged to
// died (judgedDeath). The first of them that passes the lifecycle check charges the launch
// failure, and the others charge none. What says the charge was made is the cause it records
// (Claim.PendingCause), over an end the claim holds decided (Claim.DeathCharged): died clears
// the cause in the decision that charges the death, and the charge sets it to died in the same
// claim write as the count. So a write the claim makes while the relaunch waits — a task a start
// queues meanwhile — stores the two together, and a restart reads either both or neither.
func (m *Machine) deathLaunchFailureCharged(cause FailureCause) bool {
	return cause == CauseDied && m.claim.DeathCharged && m.claim.PendingCause == CauseDied
}

// chargeLaunch counts one launch failure where the policy charges o (Charges), and reports whether
// the launch budget is spent. It is the count both launch-budget sites make: a process that did not
// survive (relaunchAfterFailure) and a launch the runtime refused (launchTries, which retries in
// its own loop rather than relaunching). Its moment goes into the claim's window beside the count
// (recordLaunchFailure), so the failed launches a retry's fresh budget forgets still hold the
// claim to launch_failure_limit within the hour (launchFailuresFull).
func (m *Machine) chargeLaunch(o runtime.Outcome) bool {
	if !Charges(o) {
		return false
	}
	m.claim.Budgets.LaunchFailures++
	m.recordLaunchFailure()
	return m.launchBudgetSpent()
}

// launchFailureWindow is how long a failed launch counts against the claim's launches
// (Claim.LaunchFailureTimes): the hour over which a claim is held to launch_failure_limit failed
// launches.
const launchFailureWindow = time.Hour

// recordLaunchFailure keeps the moment of the launch failure chargeLaunch has just counted in the
// claim's window (Claim.LaunchFailureTimes), dropping every moment the window has passed and all
// but the newest launch_failure_limit, which are all that launchFailuresFull reads. The slice is
// built anew, so it shares nothing with a claim handed out of the machine or written to the store.
func (m *Machine) recordLaunchFailure() {
	now := m.deps.Clock.Now()
	kept := append(launchFailuresWithin(m.claim.LaunchFailureTimes, now), now)
	if limit := m.deps.Limits.LaunchFailures; limit > 0 && len(kept) > limit {
		kept = kept[len(kept)-limit:]
	}
	m.claim.LaunchFailureTimes = kept
}

// launchFailuresWithin is a new slice of the moments of times that lie within the window ending
// at now, in their order. A moment exactly one window old is out of it.
func launchFailuresWithin(times []time.Time, now time.Time) []time.Time {
	since := now.Add(-launchFailureWindow)
	var within []time.Time
	for _, at := range times {
		if at.After(since) {
			within = append(within, at)
		}
	}
	return within
}

// launchFailuresFull is whether launch_failure_limit of the claim's launches failed within the
// hour that ends now (Claim.LaunchFailureTimes), and if so the moment the oldest of those is an
// hour old, when the claim may launch again. A limit of 0 holds
// nothing, as it spends no budget elsewhere (spentAt).
//
// Every claim is held to it, the project controller's too. Its keeper's retry is the daemon's own
// (RequestRetry), which leaves the hour as the workflow's does, so the keeper's backoff does not
// stand in for the hour; the operator's retry of a controller held so is admitted (askedRetry)
// and starts the hour over, as it does for every other claim.
func (m *Machine) launchFailuresFull() (time.Time, bool) {
	return launchFailuresFullAt(m.claim.LaunchFailureTimes, m.deps.Limits.LaunchFailures, m.deps.Clock.Now())
}

// launchFailuresFullAt is launchFailuresFull's rule over the moments times, read against limit at
// now: the one rule the machine's hold and the boot's placing read (LaunchHeldForFailures).
func launchFailuresFullAt(times []time.Time, limit int, now time.Time) (time.Time, bool) {
	if limit <= 0 {
		return time.Time{}, false
	}
	within := launchFailuresWithin(times, now)
	if len(within) < limit {
		return time.Time{}, false
	}
	return within[len(within)-limit].Add(launchFailureWindow), true
}

// LaunchHeldForFailures is whether a launch of c raised now would be held for its failed launches
// (launchFailuresFull), so that it takes no turn of the wake pacing: the boot reads it before it
// hands the unfinished launches and the recorded deaths it raises their places in the pacing
// (internal/daemon's placeRelaunches), since a place joined for a held launch spends a turn that
// leaving it does not give back. The claim's machine then holds the launch with no place, as it
// holds every other (waitOutLaunchFailures). charging is whether the launch raised will charge one
// launch failure first, at now: the boot's replay of a recorded death whose charge no raise made
// yet (deathLaunchFailureCharged). Read so, a death whose charge fills the hour is held, and one
// whose outcome the policy charges nothing (Charges) is given no place and joins the pacing at its
// own gate, which costs it only its place in line.
func LaunchHeldForFailures(deps *Deps, c *Claim, charging bool) bool {
	times, now := c.LaunchFailureTimes, deps.Clock.Now()
	if charging {
		times = append(slices.Clone(times), now)
	}
	_, full := launchFailuresFullAt(times, deps.Limits.LaunchFailures, now)
	return full
}

// launchFailureHoldLine is the one line a launch held for its claim's failed launches writes
// (waitOutLaunchFailures), at Warn: it is the line that says why a role that keeps failing to
// start has stopped being launched, and when it will be launched again. It names the claim (the
// machine's logger carries it), how many of its launches failed within the hour and the limit
// that holds them, `until`, the moment TimerRelaunch raises the launch again, and `cause`, the
// daemon's sentence for the latest of those failures (lastLaunchFailureCause), beside its word
// (`pendingCause`) where a relaunch of a failure is in flight.
const launchFailureHoldLine = "supervise: this claim's launches failed launch_failure_limit times within the hour; it takes no turn of the wake pacing and is launched again when the oldest of those failures is an hour old"

// lastLaunchFailureCause is the daemon's sentence for the latest failure of the claim's launches
// it records: its last death's (Claim.LastDeathCause) or its last refused start's
// (Claim.LastStartFailure), whichever it recorded later, and "" where it records neither.
func (c *Claim) lastLaunchFailureCause() string {
	if c.LastStartFailure != "" && !c.LastStartFailureAt.Before(c.LastDeathAt) {
		return c.LastStartFailure
	}
	return c.LastDeathCause
}

// waitOutLaunchFailures holds a launch of a claim whose launches failed launch_failure_limit times
// within the hour (launchFailuresFull) until until, the moment the oldest of those is an hour old.
// It is where that launch's turn would have come, so the launch takes
// no place in either queue of the pacing in the meantime: a place would take a turn for a launch
// that is not to run.
//
// The claim keeps its state of the launch the hold replaces: the process it still records, the
// one the launch was to replace (a death's, whose relaunch this is), is let go for cause as the
// launch's own turn would let it go (letGo), and stopped once the claim's write records the hold,
// as a failure stops one (fail); the claim then waits launching with no process, its task kept,
// and nothing is failed, so its architect is told nothing more than the budget's own failure
// tells it. At until the launch is raised again from the top (relaunchLater, relaunchAgain),
// charged and exempt as it was, and takes its place in the pacing then; launchFailuresFull reads
// the window again there, so a failure that came in between holds it again. The retry is an
// ordinary launch's, WakeLaunch, and restores no stale-plugin intent, as a session store's wait is
// (startWaitsForStore): a refresh credit held for an hour would stop the lane. The hold writes one
// line (launchFailureHoldLine), and the claim's view names it as a waiting wake of its own kind,
// due at until (WakeLaunchHeld, publish), so the state read shows when the claim runs again.
//
// What can end the hold first: a retry a person or the controller asks, which starts the count over
// and launches the claim at once (retryHeldLaunch), a suspension, which is decided where it
// arrives (holdSuspendUntilReady), and a stop or a close, whose let-go takes the retry with it
// (letGo). A restart forgets the retry, and the boot's launch of the claim it finds launching with
// no process meets the window again, which the store keeps.
func (m *Machine) waitOutLaunchFailures(ctx context.Context, until time.Time, cause string, charged, exempt bool) error {
	m.takePluginRelaunch()
	loc := cloneLocator(m.claim.Locator)
	after := m.letGo(ctx, cause)
	if loc != nil {
		after.stops = []processStop{{loc: loc}}
	}
	m.log.Warn(launchFailureHoldLine, "failedLaunches", len(launchFailuresWithin(m.claim.LaunchFailureTimes, m.deps.Clock.Now())),
		"limit", m.deps.Limits.LaunchFailures, "window", launchFailureWindow, "until", until,
		"cause", m.claim.lastLaunchFailureCause(), "pendingCause", string(m.claim.PendingCause),
		"launchFailures", m.claim.Budgets.LaunchFailures)
	m.relaunchLater(until.Sub(m.deps.Clock.Now()), WakeLaunch, func(ctx context.Context) error {
		return m.launchAfter(ctx, charged, exempt, false, nil, noEnd)
	})
	m.relaunch.until = until
	m.awaitRecord(after)
	return m.persist(ctx)
}

// waitsOutLaunchFailures is whether the claim's launch is held for its failed launches
// (waitOutLaunchFailures): the retry relaunchLater left waiting is that hold's.
func (m *Machine) waitsOutLaunchFailures() bool {
	return m.relaunch != nil && !m.relaunch.until.IsZero()
}

// retryHeldLaunch is a retry that starts the claim's count over reaching a claim whose launch is
// held for its failed launches over no process (waitOutLaunchFailures): one a person or the
// controller asks (RequestAskedRetry), and the start of a person's re-admission
// (RequestRetry.Readmission), which reaches a held claim where the re-admission fenced off the old
// generation's suspends of its park (internal/daemon's outbox). The table answers a launching
// claim's retry "the claim has not failed", but this claim launches nothing only because its
// launches failed, and such a retry is the reset of that count: so it is made here
// as it is made of a failed claim (askedRetry, retry), which starts the budget and the window over
// and launches the claim at once — unpaced for the operator, at the controller's own turn for the
// controller, at the workflow's turn for a re-admission's start (exemptWake) — in a new session
// where it asks for one. A re-admission the claim took already (takeReadmission), which the
// outbox's next attempt of the same start names again, is decided here too, and leaves the hold as
// it stands: the failures counted since the reset hold the claim. The hold is taken off the machine
// first, and put back where the retry launched nothing: refused for its source (askedBy), its work
// (startHolds), its session's hold (resumeRefusal) or its admission (revive), all of which leave
// the claim as they found it. It answers whether it decided ev, and the retry's answer.
func (m *Machine) retryHeldLaunch(ctx context.Context, ev Event) (bool, error) {
	if !m.waitsOutLaunchFailures() || m.claim.Locator != nil {
		return false, nil
	}
	again := askedRetry
	switch ev := ev.(type) {
	case RequestAskedRetry:
		m.log.Info("supervise: a retry a person or the controller asked reached a claim whose launch waits out its failed launches; the retry starts their count over",
			"until", m.relaunch.until, "by", ev.By)
	case RequestRetry:
		if ev.Readmission.Issue == "" {
			return false, nil
		}
		if !m.readmissionNew(ev.Readmission) {
			m.log.Info("supervise: the start of a re-admission the claim took already reached its launch held for its failed launches; the hold stands",
				"until", m.relaunch.until, "readmittedIssue", ev.Readmission.Issue, "readmittedSeq", ev.Readmission.Seq)
			return true, nil
		}
		m.log.Info("supervise: the start of a re-admission reached a claim whose launch waits out its failed launches; the re-admission starts their count over",
			"until", m.relaunch.until, "readmittedIssue", ev.Readmission.Issue, "readmittedSeq", ev.Readmission.Seq)
		again = retry
	default:
		return false, nil
	}
	held := m.relaunch
	m.relaunch = nil
	m.disarm(TimerRelaunch)
	err := again(m, ctx, ev)
	if _, full := m.launchFailuresFull(); full && m.refusal == nil && m.relaunch == nil && m.wake == nil &&
		m.claim.Locator == nil && m.claim.State == StateLaunching {
		m.relaunch = held
		m.arm(TimerRelaunch, held.until.Sub(m.deps.Clock.Now()), "")
	}
	return true, err
}

// clearLaunchFailures empties the claim's window of failed launches (Claim.LaunchFailureTimes):
// the agent's ready (ready, and the drop of a relaunch that stands in for one,
// dropOutlivedRelaunch), a retry a person or the controller asks (retry, ForgetLaunchFailures)
// and a re-admission the claim has not taken (takeReadmission) end the episode it counts.
func (m *Machine) clearLaunchFailures() { m.claim.LaunchFailureTimes = nil }

// Readmission is a person's re-admission of an issue, a move of it back to todo
// (record.Readmission): the issue, a tree's root or a child, and the sequence of that move in the
// issue's Dispatch event log, which Dispatch numbers per issue from 1, so a later move of an issue
// has a higher sequence than every earlier one. A start the re-admission produces carries it — the
// root's promotion and the return of its tree's members, the first phase of the re-admitted issue,
// and each start a person's todo on a held root makes, on its fact or on the later fact a wait of
// its start ends on (record.SuperviseRequest.Readmission) — and the claim the start reaches starts
// the hour of its failed launches over once for it (takeReadmission).
// The zero value is none.
type Readmission struct {
	Issue string
	Seq   int64
}

// Readmissions is what a claim remembers of the re-admissions it took (Claim.Readmissions): the
// sequence of the newest one of each issue, by the issue's key. A claim's starts carry the
// re-admissions of its own issue and of the root of its tree, which a member's return carries, so it
// holds at most those, and a tree it is carried into adds its root's. nil holds none. A value is
// never written in place, since the copies of a claim the machine hands out share it (With).
type Readmissions map[string]int64

// Took says whether the claim took r already, or a newer re-admission of r's issue, which r is
// older than: each re-admission resets a claim once, and one older than a reset the claim took is
// past already, whatever other issue's re-admission came between.
func (t Readmissions) Took(r Readmission) bool {
	taken, ok := t[r.Issue]
	return ok && r.Seq <= taken
}

// With is t with r taken as its issue's newest, a map of its own.
func (t Readmissions) With(r Readmission) Readmissions {
	taken := make(Readmissions, len(t)+1)
	maps.Copy(taken, t)
	taken[r.Issue] = r.Seq
	return taken
}

// readmissionNew is whether r names a re-admission newer than every one of its issue the claim
// took (Claim.Readmissions).
func (m *Machine) readmissionNew(r Readmission) bool {
	return r.Issue != "" && !m.claim.Readmissions.Took(r)
}

// takeReadmission starts the hour of the claim's failed launches over for r, a re-admission its
// start carries, where r is newer than every re-admission of its issue the claim took
// (readmissionNew), and records r as the newest it took of that issue (Claim.Readmissions) in the
// same change of memory, which the claim's next write carries to the store whole: the window
// cleared and the record of r, or neither. So each re-admission resets each claim once: the
// outbox's next attempt of the same start row, another start of the same re-admission, a later
// phase's start and a start of an older re-admission of the same issue carry r or an older one
// again, or carry none, and leave the failures counted since the reset in place, whatever
// re-admission of another issue the claim took between. revive's admitted runs it where the
// admission has bound the claim and before the launch reads the hour (spawn, resumeByRule, retry),
// and TakeReadmission runs it for every other start that carries r — one that brings the claim
// back by no decision, and one whose decision was refused — so r is taken at the first start of it
// that reaches the claim, whatever the claim's state.
func (m *Machine) takeReadmission(r Readmission) {
	if !m.readmissionNew(r) {
		return
	}
	m.log.Info("supervise: a re-admission starts the hour of the claim's failed launches over",
		"readmittedIssue", r.Issue, "readmittedSeq", r.Seq, "failedLaunches", len(m.claim.LaunchFailureTimes),
		"tookSeqBefore", m.claim.Readmissions[r.Issue])
	m.claim.Readmissions = m.claim.Readmissions.With(r)
	m.clearLaunchFailures()
}

// takingReadmission is revive's admitted for a start that carries r: takeReadmission, and nil for
// a start that carries none.
func (m *Machine) takingReadmission(r Readmission) func() {
	if r.Issue == "" {
		return nil
	}
	return func() { m.takeReadmission(r) }
}

// TakeReadmission takes r, the person's re-admission a start carries, at the claim that start
// reaches, whatever the start's decision did (internal/daemon's outbox runs it once that decision
// is made). A claim running a process, or launching one outside a hold, is brought back by no
// decision, and a decision its source, its work or its admission refused takes nothing at its
// admission (takeReadmission): each takes r here, so a re-admission resets the hour of a claim's
// failed launches when its first start reaches the claim, and the failures counted after that
// stand. A later start of the same generation names the same re-admission — the workflow's revive
// of a failed architect and its restart of a failed owner name the one that opened the issue's
// generation (workflow's childArchitectStart) — and finds it taken. A start that names none, or a
// re-admission the claim took, leaves the claim as it stands and writes nothing. Where the
// claim's launch is held for its failed launches, the hold ends with the window
// (endLaunchFailureHold). It is a locked section of its own and ends in unlock.
func (m *Machine) TakeReadmission(ctx context.Context, r Readmission) error {
	m.mu.Lock()
	defer m.unlock()
	m.section = "TakeReadmission"
	if err := m.rereadWait(); err != nil {
		return err
	}
	if !m.readmissionNew(r) {
		return nil
	}
	m.takeReadmission(r)
	m.endLaunchFailureHold()
	return m.persist(ctx)
}

// endLaunchFailureHold ends the hold of the claim's launch for its failed launches
// (waitOutLaunchFailures) once its window is emptied outside a retry (ForgetLaunchFailures,
// TakeReadmission): the held retry is raised now, and launches the claim at its turn of the pacing,
// as at the hour's end. A launch that is not held is left as it stands. The caller holds mu.
func (m *Machine) endLaunchFailureHold() {
	if !m.waitsOutLaunchFailures() {
		return
	}
	m.relaunch.until = time.Time{}
	m.disarm(TimerRelaunch)
	m.arm(TimerRelaunch, 0, "")
}

// ForgetLaunchFailures empties the claim's window of failed launches (Claim.LaunchFailureTimes)
// for a retry a person or the controller asks that reaches the machine as the workflow's own: the
// API's retry of a failed or retired phase worker starts the issue's phase again (internal/api's
// retryStart), and the start that restart writes reaches the claim as a RequestRetry, which leaves
// the window, so without this the retry a person asked would wait out the hour of the claim's
// failed launches. The caller runs it before the restart, so the
// start finds the window empty whenever it comes. by is who asked, which the line names.
//
// A claim that counts no failed launch is left as it stands and written nowhere. Where the
// workflow's retry has held the claim's launch for the window since the caller read the claim
// failed (waitOutLaunchFailures), the hold ends with the window (endLaunchFailureHold). It is a
// locked section of its own and ends in unlock, as Retree is.
func (m *Machine) ForgetLaunchFailures(ctx context.Context, by SuspendSource) error {
	m.mu.Lock()
	defer m.unlock()
	m.section = "ForgetLaunchFailures"
	if err := m.rereadWait(); err != nil {
		return err
	}
	if len(m.claim.LaunchFailureTimes) == 0 {
		return nil
	}
	m.log.Info("supervise: a retry a person or the controller asked starts the hour of the claim's failed launches over before the workflow's start reaches the claim",
		"by", string(by), "failedLaunches", len(m.claim.LaunchFailureTimes), "state", m.claim.State)
	m.clearLaunchFailures()
	m.endLaunchFailureHold()
	return m.persist(ctx)
}

func (m *Machine) launchBudgetSpent() bool {
	return m.launchBudgetSpentAt(m.claim.Budgets.LaunchFailures)
}

// launchBudgetSpentAt is whether a count of launch failures spends the launch budget.
func (m *Machine) launchBudgetSpentAt(failures int) bool {
	return failures >= m.deps.Limits.LaunchFailures
}

// relaunchSpends is whether the count of o after a failure (chargeRelaunch) spends the launch
// budget, and so fails the claim rather than relaunch it, read before anything of the count is
// made: it is the one rule of it, which chargeRelaunch reads before it counts. The registration
// deadline reads it before it stops anything: a deadline whose count fails the claim writes that
// failure before its process is stopped, as every failure does, and one that relaunches stops its
// process first, the relaunch's claim write being its record (registrationDeadline,
// suspendProcess).
func (m *Machine) relaunchSpends(o runtime.Outcome) bool {
	if !Charges(o) {
		return false
	}
	if m.deathLaunchFailureCharged(failureCause(o)) {
		return m.launchBudgetSpent()
	}
	return m.launchBudgetSpentAt(m.claim.Budgets.LaunchFailures + 1)
}

// chargeDeath counts a process that died after its agent was ready with work outstanding, and
// reports whether those deaths have reached the limit. Whether the death charges is the policy's
// (Charges, asked of o); whether there is anything to charge it against is this function's guard,
// which is no outcome question: a claim not yet ready owes nothing a death could
// cost, and neither does one with no work outstanding. Work is outstanding when the claim holds a
// task, and also when a turn of the agent's was open at the death — the claim's last turn started
// and has not ended — since a turn an Envoy message began does the issue's work with no task
// behind it, and a root architect killed six times inside its turns was relaunched for ever
// because each death found nothing pending. A death with no turn open and nothing pending is a
// parked agent the environment killed, which is not counted however often it happens.
//
// The daemon's own delivery of a relaunch's record is no task (HoldsTask): it is the sentence of
// what the last let-go ended, which a parked agent is given at every ready that finds it holding
// nothing, so a parked agent killed again before it read it holds that and nothing else, and its
// death is not counted either.
//
// The death ends the turn it interrupted (Claim.LastTurnEnd), as the controller keeper's end of a
// turn open past its bound does (endTurnPastBound) and a compaction's start does for a turn whose
// end was never dated (compactStart): a turn whose agent died would otherwise stay open until one
// of those, and every later death of the relaunched agent — idle, with nothing pending — would be
// charged against it, failing a claim that is doing nothing wrong. Each death after this one is
// judged on the turn it finds, as the first was.
func (m *Machine) chargeDeath(o runtime.Outcome) bool {
	if slices.Contains(unready, m.claim.State) {
		return false
	}
	open := m.turnOpen()
	task := HoldsTask(m.claim.Pending)
	if !task && !open {
		return false
	}
	// This is the death budget's only question of the policy. died asks it of the outcome its end
	// names (endOutcome), so an end the policy charges nothing costs no death whatever state the
	// claim is in, and a change to Charges decides this budget as it decides every other.
	// TestTheDeathBudgetChargesWhatTheOutcomePolicySays holds it.
	if !Charges(o) {
		return false
	}
	m.claim.Budgets.Deaths++
	m.claim.LastTurnEnd = m.deps.Clock.Now()
	m.log.Warn("supervise: the agent died with work outstanding", "outcome", string(o), "deaths", m.claim.Budgets.Deaths,
		"limit", m.deps.Limits.LaunchFailures, "pending", pendingID(m.claim.Pending), "turnOpen", open)
	return m.claim.Budgets.Deaths >= m.deps.Limits.LaunchFailures
}

// turnOpen is whether the agent began a turn it has not ended: the claim is working, which is the
// state a turn's start puts it in and its end takes it out of, or the claim's recorded turn times
// say so. Both are persisted, so the answer survives the restart that rebuilt the machine, and
// the times answer for a claim whose state has already moved on.
func (m *Machine) turnOpen() bool {
	_, open := m.claim.OpenTurn()
	return m.claim.State == StateWorking || open
}

// chargePrompt counts one prompt failure where the policy charges o (Charges), and charges
// nothing where it does not. At the limit the process is retired — suspended, the session kept —
// and the same session relaunched, or, once retirements run out too, the claim fails with its
// prompt count left at the limit, under the prompt budget's own word: what ran out is the
// retirements, whichever event spent the last of them (CausePromptRetiresExhausted).
//
// Three guards here are not outcome questions, and stay this function's. A
// relaunch the tree lifecycle refuses is checked before the suspension so the process is kept
// (checkLaunch): it asks whether the tree may launch at all. A retirement while an operator's
// suspension is held is that suspension's stop instead, charged nothing (suspendHeld): the
// operator decided what becomes of the process. And the last retirement fails the claim (fail)
// rather than relaunching it, which is the budget running out, not an event's charge. A retirement
// that relaunches and whose suspension fails charges nothing: the next failure reaches the limit
// again and tries the retirement again. The last retirement writes the claim failed first, and a
// stop the runtime then refuses is logged at Error (stopRefusedLine) and sets stopUnconfirmed: the
// claim stays failed, and nothing tries the stop again (stopRecorded).
//
// The retirement's stop is where the process is let go, so that is where what it ended is
// recorded, under the retirement's own cause (endRetired, letGo). A retirement that relaunches
// stops its process first and relaunches it in the same decision, the relaunch's claim write being
// its record, whichever write that is (suspendProcess): the revocation of the process's capability
// and the stop of its session's registration follow that write once it lands or fails owed, and a
// write the store refuses makes neither. The launch that follows lets nothing go. The last
// retirement ends the process rather than replacing it, so it stops nothing first: it records the
// retirement's end and fails the claim over its live process, the failure written before that
// process is stopped (fail), so a failure the store refuses stops nothing.
func (m *Machine) chargePrompt(ctx context.Context, o runtime.Outcome) error {
	if !Charges(o) {
		m.log.Info("supervise: the turn's outcome charges nothing", "outcome", string(o))
		return nil
	}
	failures := m.claim.Budgets.PromptFailures + 1
	if failures < m.deps.Limits.PromptFailures {
		m.claim.Budgets.PromptFailures = failures
		m.log.Warn("supervise: prompt failure", "outcome", string(o), "promptFailures", failures,
			"limit", m.deps.Limits.PromptFailures)
		return m.persist(ctx)
	}
	if m.held != nil {
		return m.suspendHeld(ctx)
	}
	retires := m.claim.Budgets.PromptRetires + 1
	last := retires >= m.deps.Limits.PromptRetires
	if last {
		m.recordEnd(ctx, endRetired, "", false, false, false)
	} else {
		if err := m.checkLaunch(ctx); err != nil {
			return fmt.Errorf("retire %s after %d prompt failures: %w", m.claim.Token, failures, err)
		}
		if err := m.suspendProcess(ctx, endRetired); err != nil {
			return fmt.Errorf("retire %s after %d prompt failures: suspend: %w", m.claim.Token, failures, err)
		}
	}
	m.claim.Budgets.PromptRetires = retires
	m.log.Warn("supervise: retired after prompt failures", "outcome", string(o), "promptFailures", failures,
		"relaunchCycle", retires, "limit", m.deps.Limits.PromptRetires)
	if last {
		m.claim.Budgets.PromptFailures = failures
		return m.fail(ctx, CausePromptRetiresExhausted, "prompt retirements ran out")
	}
	m.claim.Budgets.PromptFailures = 0
	return m.launch(ctx, noEnd)
}
