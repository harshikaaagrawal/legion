package supervise

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// EndedWork is the claim's record of what the last let-go of its process ended of the work its
// agent had running (dispatch://INFRA-3276 R3): when, why in the daemon's own words, whether a
// turn was cut off and whether that turn was the pending task's, what background work the
// process's own activity report named, whether the daemon held a report of that process that
// speaks of its last turn at all, and whether the record has been told. The next process is told
// it in a prompt: the sentence RelaunchSentence composes from it, in front of the task the claim
// holds or as a delivery of the daemon's own when it holds none (Delivery.message,
// queueRelaunch), and marked told at the confirmation of the prompt that carried it
// (confirmCarrying). This is the record that sentence is built from, written where the machine
// lets the process go (letGo, recordEnd) and persisted on the claim's row (store's ended_work),
// since that prompt can be a relaunch, a wake and a daemon restart away.
//
// A let-go that ended nothing worth telling — no turn running, no task taken back, no background
// work reported, and a report of the process's last turn or no turn run in it (recordEnd) —
// records nothing, so the zero value, Cause empty, is a claim whose let-gos ended nothing worth
// telling or that has been let go of none. This is the one list of the ends that ended nothing
// worth telling and still leave a record, with what each record tells:
//
//   - A death the runtime read a plain cause of (Death), of a claim holding a task: recordEnd
//     records it whatever it cut off, untold, so the role's next task says what killed the
//     process (dispatch://INFRA-1117 R9).
//   - An end from outside the pod (FromOutside, markFromOutside) and a displacement (Displaced,
//     markDisplaced, but not over an end already decided): each leaves a record of its launch's
//     end typed as its judgement, so every later report of the launch reads that judgement
//     (leaveRecord). The record is told already, by no delivery, so no prompt carries it and the
//     next process is told nothing of that end; but where an earlier launch's record still tells,
//     that record becomes this launch's, typed as this end's, and keeps its own words, which the
//     next process is told.
//   - The judgement of an end over a record of the launch that no judgement types (unjudgedRecord;
//     retype: died, markFromOutside, markDisplaced): the record takes the judgement's cause and
//     type and keeps its told state. It is the record of a death a verdict finding the process
//     running ended (Outlived), which that verdict left told by no delivery and holding no fact of
//     the death (reportedProcess), so the next process is told nothing of the end, exactly as it
//     would be had the false death never been; or one an earlier daemon stored without the types.
//
// Every other let-go that ended nothing worth telling leaves the record as it stood, and the next
// process is told nothing of that end.
type EndedWork struct {
	// At is when the process was let go, and Cause why: a sentence the daemon writes, beginning
	// with what the decision that let the process go found (the cause constants and functions
	// below), so the sentence it is told in can name it after "because". Both are of one end, the
	// one whose cause is told, save where an end that ended nothing worth telling leaves its typed
	// record over an earlier launch's that still tells (leaveRecord): At is then that end's, and
	// Cause, with Death, the earlier end's, whose words are what is told. A record joined over an
	// earlier one still untold (joined) takes the newer end's moment and cause, and so does a
	// record of a death a running read ended that the next judgement types (retype: died,
	// markFromOutside, markDisplaced), since that end is the one that let the process go.
	At    time.Time `json:"at"`
	Cause string    `json:"cause"`
	// Death is the kind of the cause the runtime read of the death this record is of, where Cause
	// opens with the daemon's plain sentence of it (runtime.DeathCause, plainCause, endDied), and
	// "" for every other let-go. It is what the record is decided and read by where that sentence
	// matters: a death of a claim holding a task is recorded whatever it cut off (recordEnd), and
	// the out-of-memory note in front of a task keeps only its guidance where the record already
	// names the `roles` container's memory limit (outOfMemoryNote). It is stored in the claim's
	// JSON with the rest of the record, and an earlier daemon reading the row passes over the key.
	Death runtime.DeathCauseKind `json:"death,omitempty"`
	// FromOutside is whether the end this record is of was one from outside the pod: the runtime
	// read it so (runtime.PodEndNotOurs) and the daemon recorded it so (endedFromOutside), before
	// the take-back and the decision that follow. It is written where the record is made
	// (recordDisplaced, markFromOutside), or by markFromOutside over a record of the same launch
	// that no end from outside the pod made (markFromOutside says which), never read off Cause,
	// and it is what every decision reads such an end by: a report of the ended process (judge,
	// recordedFromOutside) and the boot's replay of the decision after a restart
	// (decidedFromOutside). So a reword of endFromOutside, a sentence told to roles, leaves the
	// records an earlier daemon wrote read as they were.
	//
	// An end from outside the pod leaves a record of its launch's end whatever that end ended, so
	// the decision's write carries this field; EndedWork lists what such a record tells. It is
	// stored in the claim's JSON with the rest of the record, and an earlier daemon reading the
	// row passes over the key.
	FromOutside bool `json:"fromOutside,omitempty"`
	// Died is whether the end this record is of was a death died judged. died records the end
	// before its take-back and its decision (recordGoneEnd), and the store can fail the
	// take-back's write, so where the rule owes that write a record of the claim's launch that
	// says so stands for a judged death whether or not that death is decided yet (a refused write
	// loses it, as judgedDeath says). It is written where died judges the end, on the record
	// it makes or on the one of the same launch it finds standing (died), as FromOutside is,
	// never read off Cause, and it is what a later report of the process read as from outside
	// the pod finds that death by (judge, judgedDeath): the first judgement stands, and a reword
	// of a sentence leaves the records an earlier daemon wrote read as they were. A verdict that
	// finds the process running clears it, with the charge (reportedProcess): the process lives,
	// so the death judged of it is over, and a later end of it is judged afresh. It is stored in
	// the claim's JSON with the rest of the record, and an earlier daemon reading the row passes
	// over the key. A record an earlier daemon stored without it reads as no death died judged,
	// so where no decision was stored with it, a later report of that end read as outside goes
	// to endedFromOutside, as it did on that daemon.
	Died bool `json:"died,omitempty"`
	// Displaced is whether the end this record is of was one displaced judged: the daemon's own
	// replacement of the pod, or its take-over of another runtime's process
	// (runtime.Observation.Displaced). It is written where the record is made (recordDisplaced,
	// markDisplaced), as Died and FromOutside are, never read off Cause, and it is what a later
	// report of the process read neither way finds that judgement by (judge, recordedDisplaced):
	// the first judgement of a process stands, and a displacement is one, so such a report over
	// no death died judged first (judgedDeath) is that displacement again, charged nothing, and
	// never a death. A later report read as from outside the pod types the record as one from
	// outside the pod and leaves this as it is (markFromOutside), so the record still says
	// displaced judged the end first.
	//
	// A displacement leaves a record of its launch's end whatever that end ended, but over an end
	// already decided (Claim.DeathCharged, markDisplaced), where the decision's record or its
	// absence stands, so a later report finds the judgement standing whatever the claim held;
	// EndedWork lists what such a record tells. It is stored in the claim's JSON with the rest of
	// the record, and an earlier daemon reading the row passes over the key. A record an earlier
	// daemon stored without it reads as no displacement, so a later report of that end read
	// neither way goes to died, as it did on that daemon.
	Displaced bool `json:"displaced,omitempty"`
	// Outlived is whether a verdict that found the process running ended the death judgement this
	// record carried (reportedProcess clears Died and sets this): the process ran on, so the end
	// this record is of never came, and the verdict marks it told by no delivery, so no prompt,
	// relaunch or catch-up tells it. The verdict leaves the record no fact of that death either:
	// it drops the turn and the task's turn the death named and the background work and report it
	// read (Turn, TaskTurn, Background, Kinds, Reported), so the record is as none to what a later
	// end tells. What a later end of the process cuts off is that end's own to record and tell:
	// recordEnd records such an end afresh over this record, with its own turn, task and report,
	// untold, under its own cause and type, as for a first end of the launch, so the role is told
	// that end's own cause where the end cut off its work. So it is for a death the runtime read a
	// plain cause of (Death: the memory limit or an eviction) of a role holding its task, which
	// recordEnd keeps whatever it cut off (kept) and the role is told. Where any other end ends
	// nothing worth telling, the judgement it is types this record under its own cause and leaves
	// it told (retype), so the role is told nothing of that end, as with no death before it: a
	// role holding a task is sent its task alone, and a role holding none is not woken. The list
	// in the EndedWork doc names each case. Every write of a type clears it. It is stored in the
	// claim's JSON with the rest of the record, and an earlier daemon reading the row passes over
	// the key.
	Outlived bool `json:"outlived,omitempty"`
	// SentAgain is the id of the task the death this record judged took back (interrupted), where a
	// verdict that found the process running ended that death (reportedProcess): the task goes
	// again to the process that never ended, behind the one sentence that says the daemon read
	// that process wrongly as ended and tells no end (Delivery.message, Claim.sentAgain). The
	// false death's marks go with it. Where the read puts back an earlier launch's record
	// (Earlier), it puts SentAgain on that record, and restores that end's marks to its task only
	// where the take-back saved them (TookBackEarlierTask), so the sent-again sentence follows
	// that end's words where that end still tells. The mark goes with the task's id wherever a
	// prompt of the task comes to nothing and the task goes back to waiting under a new id
	// (takeBackPending), as the telling of a record does (moveTelling), and wherever a send
	// rewrites the task under a new id for the news it carries (rewritePending), so a provider
	// error's retry, the send after a busy answer and the send of the task as the record reads now
	// carry the sentence too. A later death keeps it, since that death can be false as well: the
	// record that death writes carries it (recordEnd), the judgement that types a record leaves it
	// (retype), and a read that ends that death keeps it where the death took nothing back
	// (reportedProcess). It ends with the process (letGo), with a turn that runs the task's prompt
	// to its result, which writes the clear (promptResulted), and with the task (retirePending): a
	// newer task that takes the place of one on the provider error's ladder, for one. It is stored
	// in the claim's JSON with the rest of the record, and an earlier daemon reading the row
	// passes over the key, so a rollback loses the sentence alone.
	SentAgain string `json:"sentAgain,omitempty"`
	// TookBack is the id the take-back of a death died judged gave the task it took back
	// (interrupted), written on that death's record where it keeps an earlier launch's (Earlier).
	// Such a record can say the task's turn was cut off where either end cut it (joined), and the
	// task can carry the marks of the earlier end's take-back whether that end is told or not, so
	// neither says which end took the task back; the id does, on the daemon that judged the death
	// and after a restart, for a verdict that finds the process running (reportedProcess). A
	// record of a death that keeps no earlier one says it by its turn, the task's mark and the
	// task's confirmation (TaskTurn, Delivery.Interrupted, Delivery.ConfirmedAt): a take-back that
	// landed clears the confirmation, and one the store refused leaves the task confirmed. Such a
	// record carries no id. It is stored in the claim's JSON with the rest of the record. An
	// earlier daemon, which has no such key, ignores it: it never marks the record told at a
	// running verdict, so after a rollback the death's record is told, in the false death's words.
	TookBack string `json:"tookBack,omitempty"`
	// TookBackEarlierTask says the delivery named by TookBack was already marked as
	// interrupted by Earlier, and the daemon that took it back had taken no clean result of the
	// prompt the take-back replaced (interrupted, Machine.ranTask): a turn that ran that prompt to
	// its result was not interrupted. ranTask is memory only, so after a restart between that
	// result and the take-back the flag is set, as for a result the take-back makes stale, and the
	// task sent again tells that end again with its interruption. TaskTurn alone does not
	// identify the delivery: a newer task can replace the interrupted task while the earlier
	// record stands. A running read uses this flag to restore the earlier marks only on the same
	// task. It is stored in the claim's JSON; an earlier daemon ignores it.
	TookBackEarlierTask bool `json:"tookBackEarlierTask,omitempty"`
	// TookBackEarlierOutOfMemory is the earlier task's OutOfMemory mark before the take-back
	// overwrote it. The mark can be set even if Earlier.Death has no memory-limit cause.
	// A running read restores it with the interruption if TookBackEarlierTask is set.
	// The claim's JSON stores it with the take-back; an earlier daemon ignores it.
	TookBackEarlierOutOfMemory bool `json:"tookBackEarlierOutOfMemory,omitempty"`
	// Earlier is the record of an earlier launch's end that the record of a death died judged
	// joined or replaced (recordEnd), kept whole and typed beside it, its told state included:
	// one no turn had yet confirmed a prompt carrying (Tells), which the death's record joins
	// (joined) and which is what is told meanwhile, or one told already, which the death's
	// record replaces. A false death erases nothing, so a verdict that finds the process running
	// puts that record back as it stood, in place of the death's (reportedProcess). The death's
	// take-back stores it untold where the confirmation that take-back clears told it and the
	// daemon has taken no clean result of that prompt (interrupted). Put back untold, it is told
	// at the next prompt in its own words, a death's plain sentence among them
	// (dispatch://INFRA-1117 R9), and nothing of the false death: a task the take-back sent again
	// goes behind it (Delivery.message). Put back told, it keeps the id of the confirmation that
	// told it, so where the take-back was refused, that prompt's result that takes the task back,
	// a provider error or one that ran no turn, takes the telling back too (moveTelling), and the
	// retry tells it again in its own sentence, as with no false death; a task sent again tells
	// nothing of it. Only a record of the claim's launch is read for it, so the record kept here
	// keeps no Earlier of its own, and a claim handed out of the machine holds a copy of it (clone,
	// copyClaim). It is stored in the claim's JSON with the rest of the record. An earlier daemon,
	// which has no such key, ignores it: it never marks the record told at a running verdict, and
	// it tells the death's record, in the false death's words, so a rollback loses the earlier
	// end's own words there.
	Earlier *EndedWork `json:"earlier,omitempty"`
	// Generation is the launch whose process this records the end of, which is what keeps one
	// process's end to one record: a decision that records the end of a process it already knows
	// is gone (died, displaced) and the let-go that follows it in the same decision or at a wake's
	// turn are two calls about one launch, and the second finds this launch's record standing
	// (recordEnd).
	Generation uint64 `json:"generation"`
	// Turn is whether a turn was running when the process was let go: the claim was working for
	// one, which is a turn the stream showed begin, one an earlier daemon's process was in, or
	// one the agent's busy answer said it was in (recordBusyTurn). A claim working for nothing
	// that runs is in no turn (endState): one whose compaction has no turn under it (compactStart
	// puts the claim in working in no turn), and one whose held suspension runs at the end of its
	// turn or its compaction (suspendHeldAtEnd). TaskTurn is whether the pending task's turn was
	// cut off: the decision that let the process go took the task back from it (interrupted,
	// Machine.cutTurnOf), whatever the claim's state, or a turn was running and had confirmed the
	// task. So TaskTurn can stand without Turn: a turn that ended while its prompt's result was
	// still to come leaves the claim idle with the task confirmed, and a death, a displacement, a
	// repoint, a stale-plugin relaunch or a paced wake's turn takes that task back, to be sent
	// again as interrupted (Delivery.message). A confirmed task no decision takes back is in no
	// turn cut off: that of the held stop at a turn's end, which settle retires, and that of an
	// idle claim whose let-go takes nothing back (suspendNow).
	Turn     bool `json:"turn,omitempty"`
	TaskTurn bool `json:"taskTurn,omitempty"`
	// Background is whether the process's own last activity report of its launch said background
	// work of its session was running, and Kinds the kinds that report named (the store keeps the
	// known ones alone: claim.BackgroundWork.KnownKinds). A report that said work ran and named no
	// known kind is Background with no Kinds. They are taken from that report however old it is: a
	// report read before the start of the process's last turn still says what background work ran
	// in that process, though it says nothing of that turn (Reported, recordEnd).
	Background bool     `json:"background,omitempty"`
	Kinds      []string `json:"kinds,omitempty"`
	// Reported is whether the store held an activity report of that launch (Deps.ClaimActivity)
	// that speaks of what the process last did: for a process that ran a turn, a report read no
	// earlier than the start of its last turn (Claim.LastTurnStart), since a report older than
	// that turn has said nothing about it — the idle rule's own rule (claim.ReadSessionWork).
	// Such a report still gives the record its Background and Kinds, so a record that is not
	// Reported can name background work. A record that is not Reported is one whose process ran a
	// turn and left no report of it — a Claude Code worker reports only at its Stop hook, so a turn
	// cut off before its end has none and the newest report is the turn before's, and a stale
	// plugin's report is refused — so what background work that turn started is unknown, as is all
	// of the process's where it left no report at all, which is said rather than read as nothing
	// (dispatch://INFRA-3276 R3, "unknown is not silence").
	Reported bool `json:"reported"`
	// Told is whether the record has been told to a later process, and ToldBy the delivery whose
	// confirmation told it, as confirmCarrying states, or "" for an old session's record the
	// abandonment of that session ended (forgetStored), for a record told at its making
	// (FromOutside, Displaced), for the record of a death a running verdict ended (Outlived), and
	// for the record a judgement typed over such a record (retype), which keeps its told state.
	// A record not yet told is replaced by a newer one only as the union of the two (joined), so
	// what the earlier let-go ended is not lost before anyone reads it.
	Told   bool   `json:"told,omitempty"`
	ToldBy string `json:"toldBy,omitempty"`
}

// Tells is whether the next prompt to this claim's agent must still carry the record: a let-go
// recorded something and no turn has confirmed a prompt that carried it.
func (e EndedWork) Tells() bool { return e.Cause != "" && !e.Told }

// joined is newer recorded over e, an earlier record nobody has been told yet: the newer moment,
// cause, death and launch, and the union of what each ended — a turn either cut off, the task's
// turn either cut off, every background kind either named, and no report where either process
// left none. What the earlier process ended is still true and still untold, so the newer record
// keeps it rather than dropping it. The cause, its death and whether the end was from outside the
// pod are the newer's together, since the last two say what kind of end the cause names; so are
// whether it was a death died judged (Died) and whether displaced judged it (Displaced).
func (e EndedWork) joined(newer EndedWork) EndedWork {
	newer.Turn = newer.Turn || e.Turn
	newer.TaskTurn = newer.TaskTurn || e.TaskTurn
	newer.Background = newer.Background || e.Background
	kinds := slices.Clone(e.Kinds)
	for _, kind := range newer.Kinds {
		if !slices.Contains(kinds, kind) {
			kinds = append(kinds, kind)
		}
	}
	newer.Kinds = kinds
	newer.Reported = newer.Reported && e.Reported
	return newer
}

// clone is e with no slice or record shared with e, for a claim handed out of the machine
// (copyClaim).
func (e EndedWork) clone() EndedWork {
	e.Kinds = slices.Clone(e.Kinds)
	if e.Earlier != nil {
		earlier := e.Earlier.clone()
		e.Earlier = &earlier
	}
	return e
}

// retype makes e, the record of the claim's launch that no judgement types (unjudgedRecord), the
// record of the end judged now: at its moment, under its cause and death kind, and no longer one
// a running verdict outlived. The caller writes the judgement's type. The record keeps its told
// state. A record a running verdict marked told (Outlived) stays told: recordEnd records afresh
// over it any end that ended work worth telling, so the end judged here ended none, and the
// verdict left the record no fact of the false death (reportedProcess), so the next process is
// told nothing of this end, as with no false death before it (EndedWork lists the case). The mark
// of a task sent again stays (EndedWork.SentAgain): this judgement can be a false death too, and
// the let-go of the process ends the mark (letGo).
func (e *EndedWork) retype(at time.Time, cause string, death runtime.DeathCauseKind) {
	e.At, e.Cause, e.Death, e.Outlived = at, cause, death, false
}

// ActivityReport is one launch's last activity report as the store holds it
// (PutClaimActivity's columns, the phase reminder aside): when the session read what it was
// doing, whether background work of its own was running, and the kinds it named.
type ActivityReport struct {
	At         time.Time
	Background bool
	Kinds      []string
}

// The causes a let-go records, in the daemon's words: each is what the decision that let the
// process go found, written so that it reads after "because" (EndedWork.Cause). noEnd is the
// cause of a let-go that records nothing: a launch of a claim that records no process to let go
// — a spawn, a resume, a retry, and every relaunch whose process an earlier step of the same
// recovery already let go — the boot's relaunch of a death the daemon before it decided, whose
// let-go records nothing over that decided end (relaunchRecordedDeath, recordEnd), and a
// retirement that ends the claim's work on purpose, the tree's or the issue's close and the
// agent's own exit (retire). endStopped is a stop's (RequestStop: `legion claims stop`, the
// operator's close of a tree stopping its other agents, and the daemon stopping a controller it
// launched once the deployment leaves the controller to its operator), since every retry that
// keeps the session relaunches a stopped agent on the session its claim records — the
// operator's (`legion claims retry`: RequestAskedRetry for an architect or a worker whose issue
// works no phase of its role, and the workflow's start of that phase, below, for a worker in its
// phase), the controller keeper's retry of a retired controller (daemon's controllerKeeper.keep,
// RequestRetry) and the workflow's start of a retired worker's phase (daemon's
// outbox.supervise, RequestRetry) — and that session's next turn reads what the stop ended
// (dispatch://INFRA-3276 R3). endDisplaced and endFromOutside are the two causes of a process
// found gone through no fault of its own, which recordDisplaced records, and they say who ended
// it: endDisplaced an act of the daemon's own (runtime.Observation.Displaced: its replacement of
// the pod, or its take-over of another runtime's process; displaced), and endFromOutside an end
// that something outside the pod made (runtime.PodEndNotOurs, endedFromOutside), which the daemon
// did not make and so never tells as a replacement.
//
// The cause is read into an agent's prompt as it stands (RelaunchSentence), so every word of it
// that is not the daemon's own — the runtime's account of a death, the failure sentence that can
// carry a provider's or a launcher's text — is quoted as a Go string (strconv.Quote), as
// abandonedTask quotes the provider's reason: the quotes bound it, and a newline or a quote inside
// it is escaped rather than read as a sentence of the daemon's own.
const (
	noEnd          = ""
	endRetired     = "the daemon retired it after its prompts came to nothing"
	endStalePlugin = "it ran an older plugin and was started again on the current one"
	endDisplaced   = "its pod was replaced"
	endFromOutside = "its pod was ended from outside it"
	endRepointed   = "its address changed"
	endStopped     = "its claim was stopped"
	endReviewHead  = "the head it reviews moved, and it was started again in a clone at that head"
)

// endDied is a death's cause. Where the runtime read a cause the daemon tells in plain words it is
// that sentence (plainCause), the daemon's own and unquoted, then, for an eviction for the pod's
// own disk, the note of what the kubelet counted and where the role's large files belong, and then
// the runtime's own account of the death (deathAccount), quoted; a death of any other cause is the
// account alone, quoted, behind "the process died". An eviction for the pod's disk limit gets the
// note of what that limit counts, the pod's test database among it where the pod kept that on a
// counted volume (diskLimitTask); one over its ephemeral-storage request keeps the note of R9
// alone (diskTask), since the kubelet's message there names only the container's own layer and
// logs. The record's sentence carries it into the role's next task (RelaunchSentence,
// interruptedTask), so that task reads what ended the process and its number before the
// runtime's detail (dispatch://INFRA-1117 R9, R11).
func endDied(observation runtime.Observation) string {
	account := strconv.Quote(deathAccount(observation))
	plain := plainCause(observation.Cause)
	if plain == "" {
		return "the process died: " + account
	}
	told := plain + ". "
	if note := diskNote(observation.Cause); note != "" {
		told += note + " "
	}
	return told + runtimeDetail + account
}

// endStalled is the stall backstop's cause, with the bound the claim's last step passed. It names
// a turn only where the stop finds one (inTurn: the claim reads working, endState). The daemon's
// sweep posts over any claim stored working past its bound (the daemon's backstopStalledTurns),
// and that includes a claim working for a compaction with no turn started under it, which endState
// reads as no turn: there it is the claim that showed no progress, so the sentence the next process
// reads never says a turn stalled and then that it was in none (relaunchSentence).
func endStalled(bound time.Duration, inTurn bool) string {
	if inTurn {
		return fmt.Sprintf("its turn showed no progress for %s", bound)
	}
	return fmt.Sprintf("its claim showed no progress for %s", bound)
}

// endedPastBound is the cause of the controller keeper's end of a controller turn open longer
// than its bound (Machine.endTurnPastBound, dispatch://INFRA-2045 R2), with that bound, as
// endStalled is the stall backstop's.
func endedPastBound(bound time.Duration) string {
	return fmt.Sprintf("its turn stayed open longer than %s, so the daemon ended it", bound)
}

// endSuspended is a suspension's cause, naming who suspended the claim.
func endSuspended(by SuspendSource) string { return fmt.Sprintf("it was suspended (%s)", by) }

// endFailed is a failure's cause, with the sentence the failure is recorded under (fail), quoted:
// it can carry the provider's refusal or the launcher's error.
func endFailed(why string) string { return "its claim failed: " + strconv.Quote(why) }

// endNeverReady is the registration deadline's cause, with what its agent never did
// (registrationDeadline), and then that the daemon retired the process for it: the cause reads
// after "because" and carries no "because" of its own.
func endNeverReady(never string) string { return "its agent " + never + ", so the daemon retired it" }

// recordEnd records what letting the claim's process go ends, for cause, before anything of the
// process is cleared: letGo calls it first, and so do the decisions that find the process already
// gone (died, recordDisplaced), through recordGoneEnd, before they take its task back, since what
// they find is the whole of what that process's end did and the let-go they lead to can be a
// wake's turn away.
//
// It records nothing for a claim that records no process, for noEnd, for a launch whose end is
// recorded already (EndedWork.Generation), and for a process whose end is decided
// (Claim.DeathCharged): the decision recorded what that end ended before it decided it, died
// and endedFromOutside alike, or found nothing worth recording, and that stands through every
// let-go of that process — the relaunch's, run in the decision or at a wake's turn, a held
// suspension's, a failure's — and every later report of it. Read again here, the launch's
// activity could answer otherwise than it did for the decision, a store that refuses the read
// among them, and a role whose death ended nothing worth telling would be told that its process
// died (queueRelaunch). A verdict that finds the process running clears the decision
// (reportedProcess), so the next end of that process is recorded as its own. Otherwise it reads
// what it decides on: whether a turn was running (the claim is working for one: endState),
// whether the pending task's turn was
// cut off (this let-go's own decision took the task back, whatever the claim's state: cutTurnOf;
// or the turn that was running had confirmed it), and the launch's own activity report from the
// store (launchActivity), read here because the machine's claim holds only what it read at its
// own boot and because the launch that follows clears it (store's putClaim). Of a process that
// ran a turn, a report read before that turn began (Claim.LastTurnStart) is no report of that
// turn, as the idle rule holds (claim.ReadSessionWork): the record is not Reported, rather than
// reading the turn before's "nothing runs" as this one's. It still takes that report's background
// work, which the report saw running in this process, so the sentence of a turn cut off names
// that work and then says that the daemon has no report of what the turn started
// (relaunchSentence). Nothing is written when no turn was running, no task was taken back and a
// report of the last turn says nothing runs, or when no turn was running, no task was taken back
// and none had run in this process, which can have started no background work; a process that
// ran a turn and left no report of it is recorded as unreported rather than as having ended
// nothing. A take-back always leaves a record of its let-go, since the task it took is sent again
// behind that record's sentence (Delivery.message). A record still untold is replaced as the
// union of the two (joined).
//
// A claim stored working is in a turn, except where it is working for nothing that runs
// (endState): while a compaction runs with no turn started under it, since compactStart puts the
// claim in working in no turn; once a gone verdict has dropped such a compaction with its process
// (compactionLostProcess), until the let-go, which a parked relaunch makes a wake's turn after the
// death or the displacement that calls this first, a turn's start or end over the claim
// (turnStarted, turnStartedWhileBusy, turnEnded), or a running verdict that gives it back
// (returnDroppedCompaction); and while a held suspension runs at the end of the turn or the
// compaction the claim was working for (suspendHeldAtEnd). The let-go there cuts off no
// turn: the record is not Turn, its task is in no turn cut off unless the let-go's own decision
// takes it back (above), and whether the process ran a turn is read from the state that
// compaction or that end gives the claim back in, ready or idle. A turn Oh My Pi started under
// the compaction (compacting.inTurn) is a turn as any other.
//
// A record written here is new words, so a prompt that carried the sentence of the record it
// replaces carried none of this one: the mark of such a prompt goes (Machine.carried), and only a
// prompt sent from here on tells this record when its turn begins (confirmCarrying).
//
// Before anything else it takes back a telling the let-go cannot vouch for, that of a confirmation
// a turn took while the send of its prompt was in flight or a prompt of the task still waited on
// its result (untellInFlight, where that rule is), so the record that telling had marked told is
// untold again and the record written here joins it. The record it writes keeps the mark of a
// task sent again to the process after a read found it running (EndedWork.SentAgain): the end it
// records can be a false death too, after whose read that task goes again behind the same
// sentence, and letGo, which calls this first, ends the mark with the process.
//
// It writes nothing itself: the record is a field of the claim, and the let-go's own write — the
// launch's, the suspension's, the failure's, the retirement's, the death's charge, or the decision
// of an end from outside the pod (endedFromOutside) — carries it, and the untelling with it. So it
// costs the relaunch one read and waits for nothing else.
//
// death is the kind of the cause the runtime read of a death this let-go records, whose cause
// opens with the daemon's plain sentence of it (endDied, EndedWork.Death), and "" for every other
// let-go. Such a death of a claim that holds a task is recorded whatever the let-go cut off,
// though no turn ran and nothing was taken back: the death is charged (chargeDeath) and the task
// is the role's next one, which must say what killed the process (dispatch://INFRA-1117 R9). A
// task the agent never confirmed, of a claim in no turn, is in no turn the death cut off, and
// without this the record would be skipped. A claim holding no task is left to the rule above:
// its death is not charged, and a record kept for it would wake a parked agent with a delivery of
// its own (queueRelaunch).
//
// fromOutside is whether the end is one from outside the pod, which the record carries from its
// making (EndedWork.FromOutside): true where endedFromOutside records it (recordDisplaced), and
// false for every other let-go. displaced is whether displaced judged the end, which the record
// carries from its making too (EndedWork.Displaced): true where displaced records it
// (recordDisplaced), and false for every other let-go. died is whether the end is a death died
// judged, which the record carries from its making as well (EndedWork.Died): true where died
// records it, and false for every other let-go. A death's record that joins an earlier launch's
// untold record, or replaces one told already, keeps that record whole, its told state included
// (EndedWork.Earlier), so a verdict that finds the process running puts it back as it stood
// (reportedProcess): a false death erases nothing.
func (m *Machine) recordEnd(ctx context.Context, cause string, death runtime.DeathCauseKind, fromOutside, displaced, died bool) {
	m.untellInFlight()
	if cause == noEnd || m.claim.Locator == nil {
		return
	}
	if m.claim.DeathCharged {
		return
	}
	// A record of this launch stands for its end, but one a running verdict outlived
	// (EndedWork.Outlived): the process ran on after it, so this end is recorded as its own.
	if held := m.claim.EndedWork; held.Cause != "" && held.Generation == m.claim.Generation && !held.Outlived {
		return
	}
	state := m.endState()
	ended := EndedWork{Cause: cause, Death: death, FromOutside: fromOutside, Displaced: displaced, Died: died,
		Generation: m.claim.Generation, Turn: state == StateWorking}
	// The pending task's turn was cut off where this let-go's own decision takes the task back
	// (interrupted, cutTurnOf), whatever the claim's state: a turn that ended before its prompt's
	// result came leaves the claim idle with the task confirmed, and a take-back from there sends
	// it again as interrupted, behind this record's sentence (Delivery.message). Where a turn was
	// running, a task it confirmed was in it. A confirmed task no decision takes back is in no
	// turn cut off: the turn whose end runs a held suspension (suspendHeldAtEnd), whose task
	// settle retires instead, and an idle claim's let-go that takes nothing back (suspendNow).
	if p := m.claim.Pending; p != nil {
		taken := m.cutTurnOf != "" && p.ID == m.cutTurnOf
		ended.TaskTurn = taken || (ended.Turn && !p.ConfirmedAt.IsZero())
	}
	// A claim idle or working has run a turn in this process: idle is reached only by a turn's
	// end, and a relaunched process comes up through ready. A claim working for a compaction in
	// no turn has run one where the compaction took it from idle (endState).
	ranTurn := state == StateWorking || state == StateIdle
	report, reported := m.launchActivity(ctx)
	if reported && report.Background {
		ended.Background, ended.Kinds = true, slices.Clone(report.Kinds)
	}
	// A report read before the claim's last turn began has said nothing about that turn
	// (claim.ReadSessionWork), so it is no report of it, though the background work it saw is
	// kept above. LastTurnStart is the daemon's first word of the turn (Claim.LastTurnStart's doc
	// lists who dates it). A daemon restarted under a working claim reads the one the daemon before
	// it stored.
	ended.Reported = reported && !(ranTurn && report.At.Before(m.claim.LastTurnStart))
	kept := ended.Death != "" && HoldsTask(m.claim.Pending)
	if !kept && !ended.Turn && !ended.TaskTurn && !ended.Background && (ended.Reported || !ranTurn) {
		return
	}
	ended.At = m.deps.Clock.Now()
	m.log.Warn("supervise: the relaunch ended work the agent had running",
		"cause", cause, "generation", ended.Generation, "turn", ended.Turn, "taskTurn", ended.TaskTurn,
		"background", ended.Background, "kinds", ended.Kinds, "reported", ended.Reported,
		"delivery", pendingID(m.claim.Pending))
	held := m.claim.EndedWork
	if held.Tells() {
		ended = held.joined(ended)
	}
	if died && held.Cause != "" && held.Generation != m.claim.Generation {
		// The death can be false, and a false death erases nothing: the earlier launch's record
		// it joins or replaces is kept whole, told or not, for the verdict that finds the process
		// running to put back as it stood (reportedProcess), or untold where the death's take-back
		// clears the confirmation that told it with no clean result of that prompt taken since the
		// daemon started (interrupted). So a prompt after that verdict that tells the earlier end
		// tells it in its own sentence, with its cause and its background work, and with the
		// out-of-memory note its death kind gives where the task carries that end's out-of-memory
		// mark (relaunchSentence, outOfMemoryNote), and none tells the false death. That record is
		// of an earlier launch, so no verdict reads the Earlier it kept itself.
		held.Earlier = nil
		ended.Earlier = &held
	}
	ended.SentAgain = m.claim.EndedWork.SentAgain
	m.claim.EndedWork, m.carried.ended = ended, false
}

// recordGoneEnd is recordEnd for the decisions that find the claim's process already gone and
// record its end before they take its task back (died, recordDisplaced). Each takes a confirmed
// task back whatever the claim's state — died and endedFromOutside at once, displaced first thing
// in its replacement (replaceProcess, replaceNow) — so the task is marked here as taken by this
// decision (Machine.cutTurnOf), under the id it still holds, and the record says its turn was cut
// off as the record of a let-go that follows its take-back says it. The take-back then moves the
// mark to the id it gives the task (interrupted), and letGo clears it with the process. A
// take-back the store refuses leaves the mark on the task it left confirmed, which no later
// let-go of this process reads while the record of this launch stands (EndedWork.Generation);
// a verdict that finds the process running, after which a later end records afresh
// (EndedWork.Outlived), clears the mark with the judgement it ends (reportedProcess).
// death, fromOutside, displaced and died are recordEnd's.
func (m *Machine) recordGoneEnd(ctx context.Context, cause string, death runtime.DeathCauseKind, fromOutside, displaced, died bool) {
	if p := m.claim.Pending; p != nil && !p.ConfirmedAt.IsZero() {
		m.cutTurnOf = p.ID
	}
	m.recordEnd(ctx, cause, death, fromOutside, displaced, died)
}

// endState is the claim's state as a let-go reads it for the turn it cuts off (recordEnd): the
// claim's own, except for a claim stored working for nothing that runs, which reads as the state
// it is given back in. That is the state a held suspension running at the end of the turn or the
// compaction the claim was working for finds it in (Machine.heldStopBack); and, for a claim working
// for a compaction with no turn started under it, the compaction in flight or the one a gone
// verdict dropped with its process (Machine.compacting, Machine.lostCompaction), the state that
// compaction took the claim from, or idle once a turn ended under it (compacting.back). A turn
// Oh My Pi started under the compaction (compacting.inTurn) is a turn, and reads working. A
// claim no longer working — the turn of a dead connection that ended after its compaction was
// dropped (compactionLostProcess) — reads as it stands.
func (m *Machine) endState() ClaimState {
	if m.claim.State != StateWorking {
		return m.claim.State
	}
	if m.heldStopBack != "" {
		return m.heldStopBack
	}
	run := m.compacting
	if run == nil {
		run = m.lostCompaction
	}
	if run != nil && !run.inTurn {
		return run.back
	}
	return StateWorking
}

// launchActivity is the activity report the store holds for the launch the claim records now
// (Deps.ClaimActivity), and whether it holds one. Only a report of this launch counts: the store
// writes a report onto the launch it was authenticated for alone, and clears the report on the
// write that moves the generation, so a report of an earlier launch is never this one's. Whether
// the report it reads speaks of the turn the process last ran is recordEnd's to decide: one read
// before that turn began is no report of that turn (claim.ReadSessionWork), though the background
// work it says ran is kept.
//
// The read is bounded as the writes of a decision are (bounded), so a store that has stopped
// answering costs the record and never holds the let-go: a read that fails, and a daemon that
// wires no read, are a launch with no report, which the record says rather than reading it as
// nothing running.
func (m *Machine) launchActivity(ctx context.Context) (ActivityReport, bool) {
	if m.deps.ClaimActivity == nil {
		return ActivityReport{}, false
	}
	reading, cancel := m.bounded(ctx)
	defer cancel()
	report, held, err := m.deps.ClaimActivity(reading, m.claim.Token, m.claim.Generation)
	if err != nil {
		m.log.Warn("supervise: the activity report of the process being let go could not be read; its end records no report",
			"generation", m.claim.Generation, "error", err)
		return ActivityReport{}, false
	}
	return report, held
}
