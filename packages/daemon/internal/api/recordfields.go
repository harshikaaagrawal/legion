package api

// This file is the decision, field by field, about what the daemon's surfaces serve of the
// three durable records a reader of this wire acts on: `supervise.Claim`, `record.Issue` and
// `record.Assignment`. It is data and nothing else — no route, no view and no projection reads
// it at run time — and its readers are the two tests named
// TestEveryRecordFieldIsServedOrExcluded, one in internal/projection over the agent surfaces,
// which reflects over all three records and fails naming a field that stands in none of the
// three columns, and one in this package over `operatorView`, which fails naming a field of
// the operator column that route serves nowhere.
// A field added to any of the three records later is therefore decided rather than forgotten,
// and a field moved between the columns is a decision a reviewer sees in the diff, because each
// entry carries its reason as data (dispatch://INFRA-3083, R3 and R4).
//
// The columns are of the agent surfaces: `api.ClaimView`, which `read_record` and `read_state`
// carry, `api.Issue`, and `api.AssignmentView`, one of which rides each issue's `assignments`
// for every experiment answer that applies to it. ColumnAgents is served there; ColumnOperator
// is the operator route's own and no agent's, with the reason it is not an agent's;
// ColumnWithheld reaches no surface at all. What a column is not is a judgement of whether a
// role finds the field useful: that is the reviewer's reading, and this table records only
// where each field stands and why.

// RecordColumn is one of the three places a field of a durable record stands in.
type RecordColumn string

const (
	// ColumnAgents is served to the agent surfaces, and its keys are those surfaces' own. The
	// operator route carries most of these fields as well, under the same key or under one of
	// its own, and carries none of `servingGeneration`, `pendingCause`, `providerErrorRun` and
	// `updateReasons` (api.OperatorClaim, which internal/api's own half of
	// TestEveryRecordFieldIsServedOrExcluded holds to this column).
	ColumnAgents RecordColumn = "agents"
	// ColumnOperator is the operator route's alone. Two reasons put a field here and no third
	// has yet: a session-facing schema must not name it, or the store never writes it, so the
	// state route — which reads its claims from the store — would serve a constant while the
	// operator route reads the live machine (supervise.Machine.Claim).
	ColumnOperator RecordColumn = "operator"
	// ColumnWithheld reaches no surface: a secret, another system's record, or bookkeeping.
	ColumnWithheld RecordColumn = "withheld"
)

// BookkeepingReason is the one phrase every field withheld as bookkeeping carries, so a field
// withheld for a reason of its own is told from the default at a glance and by the test
// (ClaimRecordFields' DeathCharged is the one claim field taken out of it).
const BookkeepingReason = "bookkeeping a reader decides nothing on"

// RecordFieldDecision is one field of a durable record, the column it stands in, the wire paths
// it is served under and why it stands there. Keys are dotted where the field is served inside
// another key (`failure.cause`), and empty for a field no surface carries.
type RecordFieldDecision struct {
	Field  string
	Column RecordColumn
	Keys   []string
	Reason string
}

// ClaimRecordFields is every field of `supervise.Claim`, in the order the record declares them.
var ClaimRecordFields = []RecordFieldDecision{
	{Field: "Token", Column: ColumnOperator, Keys: []string{"token"},
		Reason: "the operator's routes address a claim by it; both agent surfaces carry a claim under the issue and the role that hold it"},
	{Field: "Project", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Tree", Column: ColumnOperator, Keys: []string{"tree"},
		Reason: "the operator's listing names each claim's tree; an agent reads it as its issue's own `tree`"},
	{Field: "Issue", Column: ColumnOperator, Keys: []string{"issue"},
		Reason: "the operator's listing names each claim's issue; an agent reads the claim under that issue"},
	{Field: "Role", Column: ColumnOperator, Keys: []string{"role"},
		Reason: "the operator's listing names each claim's role; an agent reads the claim under that role"},
	{Field: "Generation", Column: ColumnOperator, Keys: []string{"generation"},
		Reason: "the run the claim was made for; an agent reads its issue's own `generation`, and `servingGeneration` for the run the claim serves"},
	{Field: "TreeEpoch", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Session", Column: ColumnAgents, Keys: []string{"session"},
		Reason: "the session its agent registered, which is how a seat is addressed and how a transcript is found"},
	{Field: "SessionFile", Column: ColumnOperator, Keys: []string{"sessionFile"},
		Reason: "a path on the pod's own disk, which the operator's tools open and no agent reads of another seat"},
	{Field: "SessionAgent", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "StepSuspended", Column: ColumnWithheld,
		Reason: "the daemon's own mark that the claim is suspended by the preparation of a step's start, read off the claim by the outbox to leave a start that names no agent from resuming it; no surface carries it"},
	{Field: "ServingGeneration", Column: ColumnAgents, Keys: []string{"servingGeneration"},
		Reason: "says whether the work the claim serves is of this generation, which a re-admission and a worker told to wait both turn on"},
	{Field: "GivenEntry", Column: ColumnAgents, Keys: []string{"givenEntry"},
		Reason: "the entry the role's claim was last queued a task of, which its issue carries beside the entry that role's phases row stands on (api.Issue.GivenEntry): the pair says whether the daemon has still to send that role the entry's own work"},
	{Field: "ServedEntry", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Handshake", Column: ColumnWithheld,
		Reason: "no claim view carries it: the issue's own view serves its two times as `entryQueuedAt` and `entryConfirmedAt` (api.Issue.EntryQueuedAt), which for a tree's own root are its architect's whatever phase it stands in, and its entry and generation are only what the projection reads to decide which issue shows them"},
	{Field: "ServingCheckLook", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ServingRetroRun", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "LastStartRow", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Start", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "DeliveredRows", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Locator", Column: ColumnAgents, Keys: []string{"locator"},
		Reason: "the process the claim runs, which says whether one runs at all and which incarnation a report is of"},
	{Field: "WorkingRepository", Column: ColumnWithheld,
		Reason: "the repository the claim's process was launched on, which the daemon writes into the working copy line of each phase task it sends that process; the issue's own `repo` is the repository a reader acts on"},
	{Field: "Enrollment", Column: ColumnWithheld,
		Reason: "the secrets broker's record of this claim's process: that broker's business and no reader's here"},
	{Field: "State", Column: ColumnAgents, Keys: []string{"state"},
		Reason: "where the claim stands in its life, which every decision about a worker starts from"},
	{Field: "Budgets", Column: ColumnAgents, Keys: []string{"failure.attempts"},
		Reason: "the four counts a failed claim failed with, read against the limits in `settings`; served inside the failure record, which is where a reader acts on them"},
	{Field: "LaunchFailureTimes", Column: ColumnWithheld,
		Reason: "the supervisor's own record of when the claim's launches failed within the hour, which its hold reads; the claim's `wake` names a held launch as `launch-held` with the moment the hold ends, which is where a reader acts on it"},
	{Field: "Readmissions", Column: ColumnWithheld,
		Reason: "the supervisor's own record of the newest person's re-admission of each issue whose reset of the claim's hour of failed launches it took, so a replay of one, or an older one of its issue, resets nothing; a reader acts on the claim's `wake` and on the issue's `status`, never on this fence"},
	{Field: "Failure", Column: ColumnAgents, Keys: []string{"failure.detail"},
		Reason: "the sentence the site that failed the claim wrote, which names what no one word can"},
	{Field: "PodEnd", Column: ColumnWithheld,
		Reason: "the pod end the claim's process was last observed to have died of, which the workflow reads off the claim to name the cluster's cause in a worker-died notice's reason; no claim view carries it under a key"},
	{Field: "FailureCause", Column: ColumnAgents, Keys: []string{"failure.cause"},
		Reason: "the one word for what failed the claim, which a retry, an escalation or a re-admission turns on"},
	{Field: "FailedAt", Column: ColumnAgents, Keys: []string{"failure.at"},
		Reason: "when the claim failed, which says whether the record is of this round or an older one"},
	{Field: "LeakCheckCause", Column: ColumnAgents, Keys: []string{"leakCheckCause"},
		Reason: "the sentence the latest launch try was refused with because the shared public leak check could not be installed in the role's pod, which says what to fix where the failure's sentence says only that launches ran out"},
	{Field: "PendingCause", Column: ColumnAgents, Keys: []string{"pendingCause"},
		Reason: "names the cause of the death whose relaunch is in flight, which an architect reads while `failure` is still empty"},
	{Field: "Pending", Column: ColumnAgents, Keys: []string{"pendingTask"},
		Reason: "reduced to what a reader decides on — that one is held, its phase, when it was queued, how many sends failed and the last send error — and never its text, which the operator route serves whole"},
	{Field: "BootTokenHash", Column: ColumnWithheld,
		Reason: "a secret: the hash the shim's hello and the agent's registration are resolved by"},
	{Field: "CapabilityHash", Column: ColumnWithheld,
		Reason: "a secret: the hash of what the agent's registration was issued"},
	{Field: "UncertainStreak", Column: ColumnOperator, Keys: []string{"uncertainStreak"},
		Reason: "the run of uncertain process reports, which an operator reads in the listing and no role acts on"},
	{Field: "SuspendedBy", Column: ColumnOperator, Keys: []string{"suspendedBy"},
		Reason: "packages/contracts/src/legion-api.ts states that a session-facing schema must never carry the suspender, and a test holds it there"},
	{Field: "SuspensionHeld", Column: ColumnOperator, Keys: []string{"suspensionHeld"},
		Reason: "the store never writes it, so the state route would serve a constant for it while the operator route reads the live machine"},
	{Field: "SuspensionHeldBy", Column: ColumnOperator, Keys: []string{"suspensionHeldBy"},
		Reason: "the store never writes it, and it names the suspender besides, which no session-facing schema carries"},
	{Field: "SuspensionHeldStep", Column: ColumnWithheld,
		Reason: "the daemon's own mark that a held suspension is a step preparation's, read off the live machine by the outbox to leave a start that names no agent from resuming a claim whose turn has not ended; the store never writes it and no surface carries it"},
	{Field: "Compacting", Column: ColumnOperator, Keys: []string{"compacting"},
		Reason: "the store never writes it, so the state route would serve a constant for it while the operator route reads the live machine"},
	{Field: "ProcessGone", Column: ColumnOperator, Keys: []string{"processGone"},
		Reason: "the store never writes it, so the state route would serve a constant for it while the operator route reads the live machine"},
	{Field: "DeathCharged", Column: ColumnWithheld,
		Reason: "the supervisor's own accounting of one dead process: the record that keeps a second report of that process from being charged a second death"},
	{Field: "MessageMarkAt", Column: ColumnWithheld,
		Reason: "the wake pacing's own reading of a role with an Envoy message waiting, which sorts its paced wake into the first queue; the message itself is Envoy's, and a reader decides nothing on when the daemon saw it"},
	{Field: "SignOffMarkRow", Column: ColumnWithheld,
		Reason: "the outbox start row the wake pacing's sign-off mark is tied to, which ends the mark at the claim's next start row; it is the daemon's own bookkeeping of that mark, and a reader decides nothing on which row wrote it"},
	{Field: "SignOffMarkAt", Column: ColumnWithheld,
		Reason: "the wake pacing's own reading of the merger's start after the owner's sign-off, which sorts its paced wake into the first queue; the sign-off itself is the workflow's, which the issue's phase already shows, and a reader decides nothing on when the daemon marked the claim"},
	{Field: "SignOffMarkEntry", Column: ColumnWithheld,
		Reason: "the merger's phase entry the sign-off mark was written for, the fence a pause's start that carries the mark on is held to; the entry itself is the merger's phases row's, and a reader decides nothing on which entry the mark names"},
	{Field: "AwaitsPod", Column: ColumnWithheld,
		Reason: "the update round's own reading of a claim that records no process, which the store never writes and a restart forgets; the claim's lastStartFailure names the same pod in the runtime's words"},
	{Field: "AwaitsPodSince", Column: ColumnWithheld,
		Reason: "when the wait AwaitsPod names began, the update round's own reading of a claim that records no process, which the store never writes and a restart forgets"},
	{Field: "RegisteredPods", Column: ColumnWithheld,
		Reason: "the update round's own record of the pods an agent of the claim registered a session in, which only the claim's machine holds, in memory: the store never writes it, and a restart reads no pod of it back, only whether the stored claim shows a session it held, which leaves the set unknown"},
	{Field: "PluginContract", Column: ColumnAgents, Keys: []string{"pluginContract"},
		Reason: "the contract the claim's registration declared, which says what shape its seat parses this body with"},
	{Field: "PluginRelaunchFor", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "AgentResumeGeneration", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ReviewLaunchHead", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ReviewLaunchGeneration", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "UpdateRound", Column: ColumnAgents, Keys: []string{"updateRound"},
		Reason: "the round the claim is in, which says the process holding it is waiting to be replaced"},
	{Field: "UpdateReasons", Column: ColumnAgents, Keys: []string{"updateReasons"},
		Reason: "why the daemon must replace this pod, which the worker answering the round is told to act on"},
	{Field: "UpdateRepository", Column: ColumnWithheld,
		Reason: "the repository a round's pod was built from, which the round's reasons name to the worker and to the operator on a round that a correction of the issue's repository opened; the daemon reads it for its own message on the issue alone"},
	{Field: "UpdateOpenedAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "UpdateTaskedAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "UpdateSignalledAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "UpdateHead", Column: ColumnAgents, Keys: []string{"updateHead"},
		Reason: "the commit the worker reported when it answered its round, which says what the replacement must carry"},
	{Field: "UpdateToldAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "UpdateLeftRound", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ProviderErrorRun", Column: ColumnAgents, Keys: []string{"providerErrorRun"},
		Reason: "the run of provider-error turns, which bounds nothing; the daemon sends the provider-errors notice once at six (providerErrorRunReached says to whom), so this key is the only surface that shows the count before or after that notice"},
	{Field: "Step", Column: ColumnAgents, Keys: []string{"step"},
		Reason: "what the daemon last saw the claim's agent do, which says whether a worker mid-turn is still moving"},
	// The session's own report of what it is doing, which the daemon's minute sweep reads off
	// the live claim and no reader of these routes acts on: an agent reads what it is doing
	// from its own process, and the operator's listing of a pod's activity is the idle view's
	// (pods.IdleClaim), read from the store by a query of its own.
	{Field: "ActivityAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ActivityBackground", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ActivityKinds", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ActivityNextReminderAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "LastTurnStart", Column: ColumnAgents, Keys: []string{"lastTurnStart"},
		Reason: "when the agent last began a turn, which tells a worker still making progress from one wedged in a turn"},
	{Field: "LastTurnEnd", Column: ColumnAgents, Keys: []string{"lastTurnEnd"},
		Reason: "when the agent last ended a turn, which says how long an idle seat has been told nothing"},
	{Field: "LastDeathCause", Column: ColumnAgents, Keys: []string{"lastDeathCause"},
		Reason: "why the claim's process was last found gone, which an architect deciding a retry from an escalation reads"},
	{Field: "LastDeathAt", Column: ColumnAgents, Keys: []string{"lastDeathAt"},
		Reason: "when the daemon recorded the death's cause beside it, which tells a death of an hour ago from one of days ago: the claim keeps the cause through every later ready, and its text says nothing of when"},
	{Field: "LastStartFailure", Column: ColumnAgents, Keys: []string{"lastStartFailure"},
		Reason: "why the claim's last start produced no ready agent, dropped once an agent is ready, which is a different fault from a process that died and is read as one"},
	{Field: "LastStartFailureAt", Column: ColumnAgents, Keys: []string{"lastStartFailureAt"},
		Reason: "when the daemon recorded the start failure beside it, which says how long the claim has failed to start"},
	{Field: "LastReady", Column: ColumnAgents, Keys: []string{"lastReady"},
		Reason: "when the agent last said it could be prompted, against which `lastDeathAt` says whether the running agent survived the death above"},
	{Field: "TurnOutcomes", Column: ColumnWithheld,
		Reason: "the window the run of refused turns is derived from, which the turn-outcome answer alone carries and which reaches no surface"},
	{Field: "Abandoned", Column: ColumnWithheld,
		Reason: "the session this claim left behind, which reaches its replacement in that agent's first task and in its registration answer (`replaces`), and no surface"},
	{Field: "SessionRun", Column: ColumnWithheld,
		Reason: "the run of the claim's session since it last finished a turn, which decides the controller's replacement of a failing session and reaches the daemon's log and the fresh session's first task, and no surface"},
	{Field: "EndedWork", Column: ColumnWithheld,
		Reason: "what the last let-go of this claim's process ended, which reaches the next process in that agent's own prompt and in an architect's catch-up, and no surface"},
	{Field: "SessionLost", Column: ColumnWithheld,
		Reason: "an argument of one spec build, set on the copy handed the builder and never on the claim, so no surface could carry it"},
}

// IssueRecordFields is every field of `record.Issue`, in the order the record declares them. No
// field of it is a secret and none is the operator route's alone, so every entry is served to
// the agent surfaces or withheld, as bookkeeping or for the reason its own entry gives.
var IssueRecordFields = []RecordFieldDecision{
	{Field: "Key", Column: ColumnAgents, Keys: []string{"key"}, Reason: "the issue the whole view is about"},
	{Field: "Tree", Column: ColumnAgents, Keys: []string{"tree"},
		Reason: "the root of the issue's tree, which tells a child from a root and finds the members of a tree that lingers"},
	{Field: "Project", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Title", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Parent", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Phase", Column: ColumnAgents, Keys: []string{"phase"},
		Reason: "where the issue's work stands, which every role reads its own next step from"},
	{Field: "Generation", Column: ColumnAgents, Keys: []string{"generation"},
		Reason: "the run the issue is in, which a claim's `servingGeneration` is read against"},
	{Field: "Status", Column: ColumnAgents, Keys: []string{"status"},
		Reason: "the status the daemon means the issue to have and writes to Dispatch"},
	{Field: "Rank", Column: ColumnWithheld,
		Reason: "the record's field is served as no key of its own: the `rank` and `rootRank` an issue of the project carries are the admission's reading, which the projection writes beside the record for the issues the line and the slots reading place, and no issue of another project carries them"},
	{Field: "LingerUntil", Column: ColumnAgents, Keys: []string{"lingerUntil"},
		Reason: "an absent `holdReason` means either no reason or a tree that lingers, and this is what tells the two apart, which the controller's texts turn on"},
	{Field: "Hold", Column: ColumnAgents, Keys: []string{"holdReason", "heldFrom"},
		Reason: "the reason is a decision someone must act on, suppressed while the tree lingers; the phase is a fact of the record, so every issue at `phase: held` names the phase that stopped"},
	{Field: "LastDispatchSeq", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "HandedOver", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "TakenBack", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "DispatchStatus", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Priority", Column: ColumnAgents, Keys: []string{"priority"},
		Reason: "the issue's own Dispatch priority, null for none; the waiting line reads it only where Dispatch sends no resolved priority"},
	{Field: "Resolved", Column: ColumnAgents, Keys: []string{"resolvedPriority", "priorityFrom"},
		Reason: "the priority Dispatch resolves the issue to and the issue it comes from, which admission reads for the P0 start and the line's bands"},
	{Field: "Repo", Column: ColumnAgents, Keys: []string{"repo"},
		Reason: "the repository the issue's work is done in, which every role's own commands address"},
	{Field: "DefaultBranch", Column: ColumnAgents, Keys: []string{"defaultBranch"},
		Reason: "the branch a role's work is based on and merged into"},
	{Field: "GitHubRepo", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "RepoCorrection", Column: ColumnAgents, Keys: []string{"repoBefore", "repoCorrectedAt"},
		Reason: "the repository the issue left at the newest correction, which says that work saved before that moment is of another repository, and when the correction was applied, which is what a reader tells the work of the repository the issue left from the work of the one it works now"},
	{Field: "RepoChange", Column: ColumnAgents, Keys: []string{"repoChangePending", "repoChangeReason"},
		Reason: "a repository Dispatch has named that the record does not hold yet, so a role reading `repo` knows a change is coming rather than reading a settled fact, and why that change is not applied, which is what a role or an operator acts on to let it through"},
	{Field: "Ancestry", Column: ColumnAgents, Keys: []string{"ancestry"},
		Reason: "the chain that holds a labelled root under an unreleased child, which reaches no other surface"},
	{Field: "HandedOverFrom", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ToldParent", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "Awaiting", Column: ColumnAgents, Keys: []string{"waitingOn"},
		Reason: "what a root in awaiting_person waits on from a person, and whether that person has answered"},
	{Field: "HandoutSeq", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "DeclaredSeq", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "DeclaredAt", Column: ColumnWithheld, Reason: BookkeepingReason},
	{Field: "ReleasedForWaitAt", Column: ColumnWithheld,
		Reason: "the moment a started issue gave its admission slot back because it waits on another issue, which orders it in the waiting line; a reader acts on what it causes, the issue's place in `admission.waiting` and `admission.blocked` and its own `waitingLine`, and never on the moment itself"},
	{Field: "SlotBinding", Column: ColumnWithheld,
		Reason: "the effective review approval that keeps the issue's admission slot in accepting, retro and merging, and whether the admission pass still owes it that slot: a reader acts on what it causes, the slot the issue holds in `admission.active` and the slots reading, and never on the binding itself"},
	{Field: "MovedAt", Column: ColumnWithheld,
		Reason: "when this one issue last moved reaches no surface of its own: what a reader is served is its whole tree's measure, `treeMovedAt` and `quietHours`, which the projection builds from every member's movement and from their claims' steps (record.QuietTrees) and which no field of one record carries"},
	{Field: "TreeStalledToldAt", Column: ColumnWithheld,
		Reason: "the mark that holds one stall to one notice, written on a tree's root as the stalled-tree notice is queued: it is the daemon's own record of what it has already told a controller, and a reader of the state is told the tree's quiet time instead"},
	{Field: "ViewOf", Column: ColumnWithheld,
		Reason: "the ancestor whose requirements the issue's spec is a view on, which reaches the issue's roles as a sentence of each phase task naming that ancestor (workflow's continueLine and checkTask) rather than as a key of the state"},
	{Field: "ChildrenWait", Column: ColumnWithheld,
		Reason: "the phase start a parent held when a child of it was open, and the children that held it (`children_wait_children`), which the daemon resumes it with when no open child is left, naming the children that merged during the wait: its own record of what to do at the return, which no surface carries"},
	{Field: "ChildrenWaitedAt", Column: ColumnWithheld,
		Reason: "when the parent last waited on its children, which the late-completion guard compares a phase entry against after the return: the daemon's own mark, reaching no surface"},
	{Field: "MembersOwed", Column: ColumnWithheld,
		Reason: "the mark that a re-admission still owes its tree's members their return, which the root's promotion or the pass that finds its tree running clears in the same transaction that brings them back: it is the daemon's own record of a return still to make, and a reader acts on what it causes, the members' starts and their places in `admission.waiting`"},
	{Field: "TreeGeneration", Column: ColumnWithheld,
		Reason: "the tree's run, the fence of each member's queued idle release, suspension and design-news credit and of the run of the tree's architect: it parts from the root's `generation` only at the root's next change, which leaves the members and the architect running, so a reader acts on their work and their claims and never on the fence itself"},
	{Field: "ReadmittedGeneration", Column: ColumnWithheld,
		Reason: "the generation a person's move of the issue back to todo opened, which says the re-admission its first starts carry to its claims is of the issue's run now: a reader acts on the issue's `generation` and `status`, and on the claims' `wake`, never on the fence itself"},
	{Field: "ReadmittedSeq", Column: ColumnWithheld,
		Reason: "the sequence in the issue's Dispatch event log of the move back to todo that opened its generation, which names the re-admission its first starts carry to its claims, so each claim resets once for it: a reader acts on the issue's `status` and on the claims' `wake`, never on the fence itself"},
	{Field: "Merge", Column: ColumnWithheld,
		Reason: "the merge snapshot a next change bases its branch on (record.IssueBranchOf) and the close reads the Verification checks against; readers see production merges in productionChecks and close-wait.md"},
	{Field: "CloseWaitSince", Column: ColumnAgents, Keys: []string{"closeWait.since"},
		Reason: "since when the issue's close waits, the merge's time or the time a request applied: a reader of an issue in verifying reads how long it has waited, as close-wait.md's first line says it"},
	{Field: "CloseWait", Column: ColumnAgents,
		Keys:   []string{"closeWait.beneath", "closeWait.openChildren", "closeWait.checks", "closeWait.production", "closeWait.productionChecks", "closeWait.defects", "closeWait.unapproved", "closeWait.unread"},
		Reason: "the stored wait, each item the close waits for with its state and since when: the owning architect acts on each item, and a role that reported a defect reads it there from its report on, before the merge too, as close-wait.md renders the same items"},
	{Field: "ClosedOnChecksAt", Column: ColumnWithheld,
		Reason: "the mark that the issue closed because the checks of its goal passed, which alone decides whether a fail recorded after the close tells the controller: the time of the close reaches a reader in the last version of close-wait.md, and a closed issue waits for nothing"},
	{Field: "NextChange", Column: ColumnWithheld,
		Reason: "the generation of the open next change, the guard that keeps a second change of the issue from starting while one is open and what starts its branch at the merge snapshot (record.IssueBranchOf): a reader sees the open change as the issue's own `generation` and `phase`, and close-wait.md names it with its reasons"},
	{Field: "NextChangeFollows", Column: ColumnWithheld,
		Reason: "the number of the merged pull request the newest next change started from, which tells that change's own pull request from the merge it follows once a person merges the change's pull request before the issue reaches merging: it is the daemon's own record of the merge a change began at, and a reader is told which pull request a change merged as by close-wait.md"},
	{Field: "BranchStartedGeneration", Column: ColumnWithheld,
		Reason: "the mark of the newest generation whose start of the working copy at the issue's branch has run, which every start of a phase worker on a next change reads to name that branch until the mark stands at the issue's generation: it is the daemon's own record of a start it has made, and a reader acts on the work on the branch and never on the mark"},
	{Field: "NextChanges", Column: ColumnAgents, Keys: []string{"closeWait.nextChanges"},
		Reason: "the count of the next changes the issue has started, which a reader of a waiting issue reads beside what the close waits for, and which the notice sent at each multiple of the review round cap names too"},
	{Field: "MergerCompletionOwed", Column: ColumnWithheld,
		Reason: "the daemon's own record that the merger's completion of the merged generation has not landed, which holds a next change back until it lands or the hour after the merge passes: a reader acts on the change's start, which the `next-change` notice tells, and never on the mark"},
	{Field: "StandingToldAt", Column: ColumnWithheld,
		Reason: "the mark that holds the daily notice of the terms that still hold the close to once a day: it is the daemon's own record of what it has already told the owning architect, and a reader is told the terms themselves"},
	{Field: "Running", Column: ColumnWithheld,
		Reason: "the running steps of each task of the issue, read from its run's plan rows: no contract entry of the state names a key for them, so no surface carries them"},
	{Field: "ViewTask", Column: ColumnWithheld,
		Reason: "the task of the plan a copy of the issue is read for inside the workflow, which stands that copy in its task's phase and hold: it has no column, the store refuses to write a copy that names one, and every issue a surface reads is the issue itself, which names none"},
	{Field: "ObservedStepRole", Column: ColumnAgents, Keys: []string{"stepRole"},
		Reason: "the role of the step an issue at step, or held from it, stands at, as its last write recorded it, which the phase alone does not name and the state events name too"},
	{Field: "ClaimLeft", Column: ColumnAgents, Keys: []string{"claimLeft"},
		Reason: "why the newest claim release that judged the issue's Dispatch holder left that holder's claim, with the holder and when: a role reads there why a claim stays on its issue, which otherwise only the daemon's log says"},
}

// AssignmentRecordFields is every field of `record.Assignment`, in the order the record declares
// them. The keys are `api.AssignmentView`'s, one of which rides each issue's `assignments` for
// every experiment answer that applies to it; the issue's `memoryGroup`, `memoryDrawMode` and
// `memoryDrawnAt` are the `memory` row's own arm, mode and instant spelled out for the readers
// that knew them before any experiment was declared (internal/projection's memoryOf), so they
// are those three fields read a second way rather than a second decision. No field of it is a
// secret and none is the operator route's alone, so every entry is served to the agent surfaces
// or withheld.
var AssignmentRecordFields = []RecordFieldDecision{
	{Field: "Experiment", Column: ColumnAgents, Keys: []string{"experiment"},
		Reason: "the name the project declares the experiment under, which is what names the answer and what a reader of one experiment finds its row by"},
	{Field: "Unit", Column: ColumnWithheld,
		Reason: "the projection spends it: a tree's row rides every issue of that tree and an issue's row its own issue, so the answers under an issue are already the ones that apply to it (internal/projection's assignmentViews)"},
	{Field: "Variant", Column: ColumnAgents, Keys: []string{"variant"},
		Reason: "the arm the unit was drawn into, which is the answer itself and what the issue's `memoryGroup` is read off for the row named `memory`; it rides empty as well, an experiment at mode off drawing no arm"},
	{Field: "Mode", Column: ColumnAgents, Keys: []string{"mode"},
		Reason: "the mode in force when the draw was made, which says what kind of answer the arm is, and what the issue's `memoryDrawMode` carries for the row named `memory`"},
	{Field: "DrawnAt", Column: ColumnAgents, Keys: []string{"drawnAt"},
		Reason: "when the draw was made, absent where the row records none: it is how a reader tells a unit a hand-over settled at no arm from one that was drawn, and what the issue's `memoryDrawnAt` carries for the row named `memory`"},
	{Field: "Carried", Column: ColumnWithheld,
		Reason: "the record's mark of a row a hand-over wrote rather than a draw: what a reader of the state measures is the arm the unit ran under, and a carried row names that arm as a drawn one does"},
	{Field: "Plan", Column: ColumnAgents, Keys: []string{"plan"},
		Reason: "the group the arm set when the issue was drawn, which the issue runs on for its whole life: the workflow reads it at the issue's first step and at register_plan and stop_task, and the project's file can change an arm's plan or rename the arm after the draw, so a reader takes the group from the record and never from the settings; it is absent where the arm named none"},
}
