package record

// A Dispatch status write is the one outbox payload whose retry is judged differently for each
// thing a write can be for, so what it is for is a value of its own (StatusRowKind), stored in
// the row and set by one constructor per kind. They live here rather than beside the other
// payloads because they are a vocabulary in their own right: six kinds, six constructors and
// the rule that every reader of the list is held to the same six.

// StatusRowKind is what a status row is for, and the one thing that decides the rule the outbox
// judges its retry by (the daemon's stillWanted). It is stored in the payload rather than worked
// out from the row's other fields: while the kind was derived from a set of marks, a kind nobody
// had given a mark read as the ordinary one and was judged by the ordinary rule in silence, so a
// row queued at a status out of the workflow — a re-assert of the daemon's own status over a
// session's close, a person's handover, the daemon's own close — was dropped for standing at the
// very status it exists to undo. Every kind is named once, in StatusRowKinds, which the daemon's
// rule switch and the tests of both packages read, so a kind added to that list and nowhere else
// fails its row and reddens the package rather than borrowing another kind's rule.
type StatusRowKind string

const (
	// OrdinaryStatusRow is the workflow moving an issue along inside the workflow: the phase
	// statuses. The done a merge or an architect's close writes is a CloseStatusRow.
	OrdinaryStatusRow StatusRowKind = "ordinary"
	// PersonHandoverStatusRow is a person's handover: a person's legion label on an unrecorded
	// root in triage, or a person's approval of a parked labelled root's primary document. It is
	// queued at the triage, backlog or icebox that act found, to bring the issue into the
	// workflow. The pending-row rule (Store.PersonHandoverPending) reads the kind to tell such a
	// row from the workflow's other status rows, which suppress nothing: while one is pending for
	// an issue, no second one is queued for it. The outbox's status executor also drops such a row
	// at delivery when the re-read issue no longer carries the label: a person who took it off
	// withdrew the handover. A HandOverStatusRow, also a todo, is not one.
	PersonHandoverStatusRow StatusRowKind = "person-handover"
	// ReassertStatusRow is the daemon setting its own status back over a status that it does not
	// take (ReassertStatusWrite names the cases): a session's write, which the workflow
	// keeps out of the record (workflow's sessionStatusWrite), or the daemon's own stale
	// hand-over todo (rejectStaleHandover). The write it undoes stands in Dispatch, or, for the
	// set-back an acceptance or a close queues before its request (the API's queueSetBack), may
	// still land, and the record kept the daemon's status, so this row is queued observing a status
	// the issue is not meant
	// to be at, such as done, backlog or icebox, exactly as a person's handover is. Asking the
	// ordinary rule of it, whether the issue is still in the workflow, would drop the row for
	// being at the status it exists to undo.
	ReassertStatusRow StatusRowKind = "reassert"
	// HandOverStatusRow hands a child of a closed tree to Legion: the write also puts
	// dispatch.LegionLabel on the issue, in the same Dispatch write, and the runner makes it while
	// the label is missing even where Dispatch already shows Status.
	HandOverStatusRow StatusRowKind = "hand-over"
	// CloseStatusRow is the daemon's own close of an issue: the done a merge or an architect's
	// close_root writes, queued in the transaction that takes the record out of the workflow. The
	// ordinary rule cannot judge it, for the reason the re-assert's cannot: one refusal — an
	// agent's comment, a handoff record, or the done reason this row itself just posted — sends
	// it to its retry, which would find the record already out of the workflow and drop the write
	// that puts Dispatch there, leaving the issue open in Dispatch for good while the tree
	// lingers and frees its slot. Its own rule asks the question that matters instead: the close
	// still stands in the record at the generation the row names.
	CloseStatusRow StatusRowKind = "close"
	// NextChangeStatusRow is the todo that starts an issue's next change (the workflow's
	// StartNextChange, through its nextChangeStatus). Its event can come back after the record has
	// moved on from todo, and would then read as a new todo that starts a second run. So the
	// outbox gives each row of it a UUID, which it commits (StatusWriteID, status_write_ids) before
	// it sends the write on Dispatch's marked status write, and Dispatch stores the UUID on the
	// write's own event, so the consumer tells that event by it from any other todo and records it
	// with no move (the workflow's dispatchIssue). It is not "next-change", which is a notice kind
	// already.
	NextChangeStatusRow StatusRowKind = "next-change-todo"
)

// StatusRowKinds is every kind of status row, listed once. The daemon's rule switch, the
// migration that gave the stored rows their kind and the tests of both packages read this list,
// so a kind is added in one place and every reader of it is held to the same six.
var StatusRowKinds = []StatusRowKind{OrdinaryStatusRow, PersonHandoverStatusRow, ReassertStatusRow, HandOverStatusRow, CloseStatusRow, NextChangeStatusRow}

// StatusWrite is a Dispatch status the daemon writes. ObservedStatus is the status Dispatch shows
// until the write runs: the runner writes Status only while Dispatch still shows ObservedStatus, so a
// move someone else made since the write was queued stands. Kind is what the write is for, set by
// the constructor its queueing site goes through — OrdinaryStatusWrite, PersonHandoverStatusWrite,
// ReassertStatusWrite, HandOverStatusWrite, CloseStatusWrite or NextChangeStatusWrite — which are
// the only places one is built, so no row reaches the outbox without a kind (validateOutboxPayload
// refuses one that does).
type StatusWrite struct {
	Kind           StatusRowKind `json:"kind"`
	Status         string        `json:"status"`
	ObservedStatus string        `json:"observedStatus"`
	// Reason is posted as a message on the issue before the runner writes the status, so it is on
	// the issue before the status lands: a done write's reason, and the reason of a workflow move
	// nothing else on Dispatch explains (workflow's moveReason: a worker's backward move). Empty
	// for a write with no reason to record.
	Reason string `json:"reason,omitempty"`
	// HandOverTree and HandOverLinger fence a hand-over (HandOverStatusRow): the runner writes it
	// only while the issue is still that tree's and the tree's root still lingers at that
	// generation (Issue.LingersAt), so a root re-admitted since keeps the issue as its child.
	HandOverTree   string `json:"handOverTree,omitempty"`
	HandOverLinger uint64 `json:"handOverLinger,omitempty"`
	// CloseGeneration fences the daemon's own close (CloseStatusRow) on the run it closed: every
	// attempt of the row writes done only while the record still holds that generation, so a
	// person's reopen, which re-admits the issue in a generation of its own, drops a close that
	// has not landed rather than closing the issue the person just took back. Zero in a row no generation is
	// known for — one migration 20261102003600 gave its kind, queued by a release that fenced
	// such a write on nothing — which writes as that release wrote it.
	CloseGeneration uint64 `json:"closeGeneration,omitempty"`
	// ObservedSeq is the Dispatch sequence of the write that a set-back undoes (ReassertStatusRow):
	// a session's write, or the daemon's own hand-over todo that arrived stale (ReassertStatusWrite
	// names each case). Before each write the runner reads the issue's events after it and
	// finishes the row without writing when a later event changed the status and the daemon did
	// not write that event, so a set-back never writes over a move that came after the write it
	// undoes: the owning architect's, or a person's (dispatch://INFRA-3178 R3). A row with zero,
	// which an earlier release queued, writes as that release wrote it. That release decodes a
	// payload strictly, so a rollback removes the key first (the way back of migration
	// 20261120012547).
	ObservedSeq int64 `json:"observedSeq,omitempty"`
}

func (StatusWrite) OutboxKind() OutboxKind { return OutboxKindDispatchStatus }

// OrdinaryStatusWrite is the workflow's own move of an issue inside the workflow, to status from
// the observed status Dispatch shows until the write runs. reason is posted as a message before
// the status lands (StatusWrite.Reason): a done write's, or a move's that no worker's act on
// Dispatch explains; every other write has none.
func OrdinaryStatusWrite(status, observed, reason string) StatusWrite {
	return StatusWrite{Kind: OrdinaryStatusRow, Status: status, ObservedStatus: observed, Reason: reason}
}

// PersonHandoverStatusWrite is the write a person's handover queues, observed at the status that
// person's act found (PersonHandoverStatusRow).
func PersonHandoverStatusWrite(status, observed string) StatusWrite {
	return StatusWrite{Kind: PersonHandoverStatusRow, Status: status, ObservedStatus: observed}
}

// ReassertStatusWrite is the daemon's own status set back over a status that the daemon does not
// take, which the row observes (ReassertStatusRow), at observedSeq, the Dispatch sequence of the
// write that put that status on the issue. The workflow queues one in these cases. A session with
// a claim in the issue's tree writes a status, other than the owning architect's move of a child
// out of the workflow (workflow's sessionStatusWrite). A session with no claim in the tree writes
// a status on a root that runs or that waits on a person (sessionStatusWrite too). The daemon's own
// hand-over todo on a child of a closed tree arrives stale, for example after the root of that tree
// came back (workflow's rejectStaleHandover). The sign_off and close_root routes queue one before
// each Dispatch write of their act, observed at the sequence that request is fenced on: the undo
// of an acceptance or a close the daemon sent and did not record, which the act's fact drops once
// taken (Store.DropSetBacksOver, DropStatusWrites). For it alone the write may not have landed
// when the row runs, so the row posts a fence first where Dispatch still stands at that sequence
// (the outbox's fenceUnlanded).
func ReassertStatusWrite(status, observed string, observedSeq int64) StatusWrite {
	return StatusWrite{Kind: ReassertStatusRow, Status: status, ObservedStatus: observed, ObservedSeq: observedSeq}
}

// HandOverStatusWrite hands a child of tree to Legion at status, fenced on that tree and on the
// root generation whose linger queued the write (HandOverStatusRow).
func HandOverStatusWrite(status, observed, tree string, linger uint64) StatusWrite {
	return StatusWrite{Kind: HandOverStatusRow, Status: status, ObservedStatus: observed,
		HandOverTree: tree, HandOverLinger: linger}
}

// CloseStatusWrite is the daemon's own close of an issue, to status (done) from the observed
// status Dispatch shows, with reason posted as a message before the status lands, fenced on the
// generation of the run the close ended (CloseStatusRow). An architect's close_root writes done in
// Dispatch itself before it queues this row, so there the post follows the status, which Dispatch
// takes on a closed issue, and the row finds done already written.
func CloseStatusWrite(status, observed, reason string, generation uint64) StatusWrite {
	return StatusWrite{Kind: CloseStatusRow, Status: status, ObservedStatus: observed, Reason: reason,
		CloseGeneration: generation}
}

// NextChangeStatusWrite is the todo that starts an issue's next change, to status from the
// observed status Dispatch shows until the write runs (NextChangeStatusRow).
func NextChangeStatusWrite(status, observed string) StatusWrite {
	return StatusWrite{Kind: NextChangeStatusRow, Status: status, ObservedStatus: observed}
}
