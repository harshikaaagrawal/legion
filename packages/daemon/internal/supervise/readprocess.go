package supervise

import (
	"context"
	"time"

	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// ProcessRead is what one read of the process a claim records found, at the moment of the read.
// It is the answer a caller that must know whether a process stands behind a claim gets, and the
// one such answer the machine gives: a claim stored working is in a turn, or it is one no
// process stands behind at all (Claim.ProcessGone, which states the windows that leave one), and
// what the daemon last heard of that process is memory a restart forgets. A caller reads the
// process itself instead (ReadProcess), and this is what it reads.
type ProcessRead string

const (
	// ProcessRuns is the runtime answering that the process the claim records is running: alive,
	// or alive at an address a process launched now is not handed (runtime.StaleAddress), which
	// is a live process with a turn of its own (repoint).
	ProcessRuns ProcessRead = "runs"
	// ProcessGone is the runtime answering that the process the claim records is not running:
	// nothing is there (runtime.Gone), or what is there is not the process the locator recorded
	// (runtime.NotRecordedProcess). Whatever the claim's session was doing when that process
	// went, no turn of it is running now.
	ProcessGone ProcessRead = "gone"
	// ProcessUnanswered is the runtime unable to say either — a verdict of runtime.Uncertain, or
	// a runtime that could not be asked at all. It is no statement about the process, so a
	// caller acts on it as it acts on knowing nothing: the claim is left exactly as it stands.
	ProcessUnanswered ProcessRead = "unanswered"
	// ProcessNotRecorded is no read having been made because the claim records no process: it
	// has none for the runtime to be asked about. It is not an answer about any process, and the
	// record is all the caller has of the claim it is given for (ReadProcess, api's
	// refuseWorkingClaim).
	ProcessNotRecorded ProcessRead = "not recorded"
	// ProcessReplacedByLaunch is no read having been made because a launch the wake pacing parks
	// waits over the process the claim records: that launch's turn lets the process go and
	// starts the next, so what the process is doing now decides nothing (wakeNow, launchNow). It
	// is not an answer about the process either; it says the claim is between states, with that
	// launch in flight, as the machine stood under the lock the read was asked under.
	ProcessReplacedByLaunch ProcessRead = "replaced by launch"
)

// processReadBound is how long the runtime has to answer one read of a claim's process
// (ReadProcess). It is a constant with no setting, as the read itself is one runtime call and
// not a deployment's business: five seconds is many times what a runtime that is answering takes
// to say what one process is doing, and it is the whole of what a runtime that has stopped
// answering may hold for. The read is made under the machine's lock, where every other event of
// the claim queues behind it — the sweep's reports, the agent's stream, the operator's own
// requests — so a runtime left to its own patience here would stop the claim rather than report
// on it. A read the bound cuts short answers ProcessUnanswered, which says exactly what has
// happened: the runtime did not answer.
const processReadBound = 5 * time.Second

// ReadProcess asks the runtime about the process the claim records, now, and answers what it
// found. It is no event and no row, as ReleaseUncertainLaunch and PodUpdateTold are neither: it
// takes the machine's lock, reads, and answers. The lock is what makes the answer one the caller
// can act on — the claim cannot move under the read, and the machine's fence drops any report of
// another incarnation — and it is held through the publish, because the read can change what the
// claim publishes (current, Claim.ProcessGone).
//
// Two claims are asked nothing, and each answers why with its own answer. A claim that records no
// process has none to read (ProcessNotRecorded), and a claim whose paced launch waits over the
// process it records has one a launch is to replace: its turn lets that process go and starts the
// next (ProcessReplacedByLaunch, wakeNow, launchNow), unless the runtime's sweep first finds the
// process running over a death whose relaunch that launch is, which drops it (judge,
// dropOutlivedRelaunch). That drop is the sweep's report's to make, not a caller's read. probe
// leaves both claims alone for those same reasons. The reason is told apart here, under the lock,
// because this is the one moment it is true of the claim the caller asked about: a view read
// after the lock is released can find the parked launch already run and the claim launching. The
// route reads the parked launch before it calls this (api's relaunchWaits), and a park raised
// between its view and this lock is what ProcessReplacedByLaunch answers; a claim recording no
// process is no claim anyone asks this about.
//
// What the read finds is recorded exactly as the sweep's own report of the same process is
// recorded (reportedProcess). A running verdict that clears the death charge (Claim.DeathCharged),
// or the record's judgement of that death (EndedWork.Died), is written here in the same write
// judge makes for that report (writeCleared): the claim as the machine holds it, and with it, in
// the same transaction, the pending delivery where the verdict changed the task's marks. Whatever
// an earlier decision set in memory and no write carried yet goes into the store with the clear —
// in the window a refused relaunch leaves, its launch failure count and its pending cause —
// exactly as it would at the sweep's next running report. Held in memory alone, the clear would
// be lost at a restart, the sweep's next report of the live process would find nothing to clear,
// the process's next real death would go uncounted toward the deaths limit, and a later end of it
// read as from outside the pod would be charged as the death that is over (judgedDeath).
//
// A running verdict over a process a gone verdict took for dead during a compaction also gives
// the claim that compaction back, as the sweep's report of it does (returnDroppedCompaction, which
// says what each verdict gives back, and frames the give-back as Handle frames a decision, since
// this read makes it outside Handle: outsideHandle). The read makes the give-back once the clear's
// write is made, and only where the verdict is runtime.Alive: a process at a stale address is one
// a relaunch replaces, and this read raises none, so it leaves a dropped compaction dropped there
// for the sweep's next report of the process, which puts back one whose end is still to come and
// raises the relaunch (judge, repoint). A give-back that fails is logged, as a clear whose write
// failed is.
//
// The give-back is the compaction's end, owed since the false death and made where the death is
// found false, and it does not meet what a door does next: the doors act only on a read that
// found the process gone, and refuse a process found running with the code CLAIM_IN_A_TURN (api's
// refuseWorkingClaim) — a claim still stored working after this read as a claim in a turn (api's
// refuseInATurn), and one no longer working after it, as this give-back can leave it, with a
// sentence that says the claim is no longer stored working and names the state it is in (api's
// refuseNoLongerWorking) — so no caller acts on the claim this give-back left.
//
// The read is not the refusal a caller gives on its answer (dispatch://INFRA-3161 R3): that
// refusal stops, suspends, forgets, takes back and starts nothing (api's refuseWorkingClaim).
// Nothing else is judged: no death, no displacement, no repoint, and no relaunch or timer but the
// ones the compaction's end makes in the give-back (compactionOver). What the answer means is the
// caller's — the recovery it is read for suspends the claim and starts it again — and a read that
// relaunched would start a process the caller is about to replace, so the read reports and the
// caller decides.
func (m *Machine) ReadProcess(ctx context.Context) ProcessRead {
	m.mu.Lock()
	defer m.unlock()
	m.section = "ReadProcess"
	// While a read of the claim's row is owed after a refused claim write, the claim decides
	// nothing and asks the runtime nothing (Machine.rereadOwed): the answer is no statement about
	// the process, as for a runtime that could not be asked.
	if m.rereadOwed != "" {
		m.log.Info("supervise: the process is not read while the claim waits for a read of its row after a refused claim write")
		return ProcessUnanswered
	}
	if m.claim.Locator == nil {
		m.log.Info("supervise: the claim records no process to read; the runtime is asked nothing")
		return ProcessNotRecorded
	}
	if m.launchWaits() {
		m.log.Info("supervise: the process a waiting launch replaces is not read; its turn replaces that process",
			"incarnation", m.claim.Locator.Incarnation, "due", m.wake.due())
		return ProcessReplacedByLaunch
	}
	reading, cancel := context.WithTimeout(ctx, processReadBound)
	defer cancel()
	observation, err := m.deps.Runtime.Probe(reading, *m.claim.Locator)
	if err != nil {
		// The runtime itself could not be asked, which is never a statement about the process
		// (runtime.Runtime.Probe). Nothing is recorded: the last report of this process, from
		// whenever it came, still stands.
		m.log.Warn("supervise: the runtime could not read the claim's process",
			"incarnation", m.claim.Locator.Incarnation, "error", err)
		return ProcessUnanswered
	}
	var clearErr error
	if cleared, delivery := m.reportedProcess(observation); cleared {
		// The read found the process running, and the charge or the death judgement standing in
		// the store is of a death that is over (Claim.DeathCharged, reportedProcess), as are the
		// marks that death's take-back left on the pending task. They are written here as judge
		// writes them (writeCleared), because a clear held in memory alone is lost at a restart
		// and leaves the sweep's next report of the same live process nothing to clear, so the
		// process's next real death would go uncounted, and a later end of it read as from
		// outside the pod would be charged as that death. A failure the rule owes leaves the clear
		// in memory, and the write is marked owed, so the repair or the claim's next write carries
		// it (claimWriteFailed). A failure the rule refuses leaves nothing in memory: the section
		// ends by reading the claim's row and building the machine again over it (unlock,
		// settleRefusal), so the charge stands in memory as in the store, for the next read or
		// report that finds the process running to clear, as this one did.
		if clearErr = m.writeCleared(ctx, delivery); clearErr != nil {
			m.log.Error("supervise: the read of the claim's process found it running and the cleared death charge was not written; a write the rule owes is made at the claim's next decision, and one the store refused leaves the charge as the store holds it",
				"incarnation", m.claim.Locator.Incarnation, "error", clearErr)
		}
	}
	// The give-back can let the process go, as a held suspension it runs does, so the log names
	// the process the read was of.
	incarnation := m.claim.Locator.Incarnation
	if clearErr == nil && observation.Kind == runtime.Alive {
		if err := m.returnDroppedCompaction(ctx, observation.Kind, true); err != nil {
			m.log.Error("supervise: the read of the claim's process found it running and the give-back of the compaction its false death dropped was not made or did not finish",
				"incarnation", incarnation, "error", err)
		}
	}
	m.log.Info("supervise: the claim's process was read at the caller's request",
		"incarnation", incarnation, "observed", string(observation.Kind), "detail", observation.Detail)
	read := processReadOf(observation.Kind)
	if read == ProcessUnanswered && observation.Kind != runtime.Uncertain {
		// A verdict this daemon has no word for is read as no answer rather than as a process
		// gone: the caller suspends a claim on gone, and a kind nobody here understands must not
		// stop a worker. The runtime and this package move together, so it says so in the log.
		m.log.Error("supervise: the runtime answered the read with a verdict this daemon does not know; reading it as no answer",
			"incarnation", incarnation, "observed", string(observation.Kind))
	}
	return read
}

// processReadOf is what a verdict of the runtime says of the process it is about, and the one
// grouping of the kinds there is: the read answers it (ReadProcess), and the machine records it
// as what the last report of the process found (reportedProcess), so the two cannot part on a
// kind. Nothing there and something that is not the process the locator recorded are both a
// process gone; a live process and one alive at a stale address both run; and a verdict of
// Uncertain, or a kind this daemon has no word for, says nothing of the process either way.
func processReadOf(kind runtime.ObservationKind) ProcessRead {
	switch kind {
	case runtime.Gone, runtime.NotRecordedProcess:
		return ProcessGone
	case runtime.Alive, runtime.StaleAddress:
		return ProcessRuns
	default:
		return ProcessUnanswered
	}
}
