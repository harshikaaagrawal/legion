---
title: Admission and workflow
parent: daemon
paths: [packages/daemon/internal/admit, packages/daemon/internal/intake, packages/daemon/internal/workflow, packages/daemon/internal/classify, packages/daemon/internal/dispatch, packages/daemon/internal/notify, packages/daemon/internal/phase, packages/daemon/internal/signals]
---
This component is the issue-cap admission line, durable Dispatch and GitHub event intake, classification, the transition table, status and notice effects, the Go Dispatch client and the definitions of the admission signals:
`internal/admit`, `internal/intake`, `internal/workflow`, `internal/classify`, `internal/dispatch`, `internal/notify`, `internal/phase` and `internal/signals`.
Each of these packages is on `main`, and they are the paths of this component. LEGION-219 (Stage 3) planned them.

The Dispatch client reads a delivery rank decision for the exact sets of returned issues, starting issues, slot holders and issues that wait for a slot.
An admission pass grants no slot or start from the line without a current decision.
It records why the line is unread and asks for a read after the transaction commits, even for an empty line at boot.
If a nonempty line stays unread longer than the stall notice period, admission checks for stalled trees without counting any entry as able to start.
The reader calls Dispatch outside the transaction, then applies the answer as `RankDecisionRead`.
Under the fact lock, admission checks the answer against the current line, slot holders and issues that wait for a slot, and every rank input it saw during the read.
The holders and the inputs of their effective ranks are also rank inputs.
Dispatch places new starts by each issue's own effective rank, not by its tree root's rank.
Returned work stays oldest first within each band, and only an issue's own resolved P0 can start outside the cap.
The reader logs failed and refused rank reads and backs off before retrying.
A decision with hidden inputs expires 60 seconds after the daemon starts its request.
The Dispatch durable also hears `project.updated` for its own project and projects watched for rank.
Admission compares the project's sequence with the one in its decision. It does not read the event's `rank_order` value.
The durable changes filters in place, so updates to that list keep its cursor.
An issue event of another project reaches admission only when the rank watch accepts its key or blockers.

The workflow advances phases from facts that the coordinator observes.
The table of the issue's line, not an agent, gives the phase that a move on enters.
Agents choose a phase in three ways.
An architect's plan, where the run takes one, sets the steps of each task that names steps, and each step runs as the phase of its role (`register_plan`, `plan.StepsOf`).
The role that runs the issue's phase can send the issue back to an earlier phase of its line (`request_backward_move`), and the workflow refuses a target that no backward row of that line serves.
A step that reports a fail can name an earlier step of its task to return to (`returnTo`).
A task that names no steps and no sub-owner walks the project's default steps (`plan.StepsOf`).
The line of each task ends with Legion's own retro and merging phases, which no plan names (`plan.Line`).
A run that takes no plan from an architect walks the project's default steps (`defaultRows`), for example where its owner gave none or where its experiment group takes none from its owner.
The exception is a run with no plan rows at all, which walks today's line (`todaysWalk`).

The admission line reads its choices from one slot rule value, `record.MainRule` (`record/slot_rule.go`): the phases that keep a slot (`KeepsSlotIn`), whether a wait on a blocked_by link gives a slot back, the order of the line, the start of a P0 issue outside the cap and the mode of admission by signals.
Each reader inside the admission pass, the engine and the projection takes the rule from the pass, the engine or the projection that it was given (`workflow.Config.SlotRule`, `record.LineFacts.Rule`), and the zero value reads as `record.MainRule` (`SlotRule.OrMain`).
Two readers outside them read `record.MainRule`, the daemon's own rule: `blockers.WaitedOn`, the controller tick's choice of what it reads again, and the API's `restartedIssue` (`record.KeepsSlot`).
The slots reading says what the slots in use are spent on (`record.SlotsReading`, assembled by `blockers.SlotsReading`).
It counts each holder in the first of five states that holds for it, `working`, `stopped`, `person`, `issue` or `idle` (`record.HolderStateOf`), with the oldest time in each state.
It also counts the started work that waits without a slot, and the holders that Dispatch's current decision puts below the first issue that waits for a slot.
It dates a holder from the tables `issue_holds` and `slot_waits` and the column `claims.stopped_at`, which migration `20261121103000_slots_reading_times` adds.
The state serves the reading as `admission.slots`, `legion state` prints it as its `slots:` line (`record.SlotsLine`), the controller's tick notice carries it as `slots`, and each tick logs it as `admission: slots reading` (`Admission.tickWake`).
The tick reads the reading under a savepoint of its own transaction (`Admission.tickRead`), so where a read of the reading fails, the tick's promotion, its wake of the controller and its fact still commit: the notice then carries no `slots`, and the tick logs `admission: slots reading failed` with the error.
The record of each admission pass is one `admission: a pass moved slots` line for each pass that gives out or takes back a slot (`admit/pass_record.go`, `record/pass_record.go`).
The line names the slots in use, the cap, each slot moved with its issue and its reason, and each candidate passed over with its kind, its place and its reason, and a pass that moves no slot writes none.
The engine logs each read of a pull request's merge state that the record takes, a clean read included, as `workflow: GitHub's merge state of a pull request was read` (`workflow.MergeStateReadLine`).
`internal/signals` holds the one definition of each of the five signals that admission can read below P0: the idle share, the merge queue's wait, the provider's headroom, the memory guard's kills and the approvals.
It also holds the legal limit of each signal (`signals.CheckLimit`) and the pure decision of admission by signals (`signals.Decide`), over plain values that a caller supplies, and it imports the standard library alone.
An admission pass reads the signals once through the reader that `Admission.UseSignals` registers (`admit/signal_gate.go`), and `SlotRule.SignalsLet` decides each start below P0 that takes a slot of the cap.
The daemon registers no reader, so admission by signals is off and the pass admits below P0 under the cap.

The admission cap counts an issue from its start until the merge moves it out of `merging` or it leaves the workflow, and in `accepting`, `retro` and `merging` only from the effective review approval of its head; the approval gives one slot to an approved issue that holds none.
A parent in `awaiting_children` gives its slot back even after approval because `record.MainRule.KeepsSlotIn` omits that phase.
It keeps its binding and returns through the line; a parent held before its retro holds no slot until its retro starts.
`record.MainRule.KeepsSlotIn` lists those three phases and `record.MainRule.BindsPastReview` is set, and `record.SlotRule.KeepsSlotAt` is the one predicate that the release (`record.LineFacts.NeedsSlot`, admit's `releaseSlots`), the grant (admit's `slotFor`, `record.Waiting`) and the start's slot mark (`workflow.startOrOwe`) read: under `BindsPastReview` it asks in those three phases for a live binding (`record.Issue.LiveSlotBinding`), and it keeps no slot for a parent held before its retro (`record.HeldForChildren`).
The binding is a set of nullable columns on `issues` that migration `20261201135504_slot_binding` adds, all set or all null (`issues_slot_binding_shape`): the tree, the generation, the task, the pull request, the reviewer's entry, the approved head, the time and whether a slot is owed (`record.SlotBinding`).
It is live while it names the issue's own tree and generation, and `PutIssue` never writes it.
In the `review_approved` transition, the engine calls `oweSlot` to write the binding with its slot owed, only under a rule with `BindsPastReview`.
After the releases and `childrenWaits`, but before promotion, admission's `restoreOwedSlots` checks issues whose live bindings owe a slot.
It gives a slot to each issue that needs one and holds none, then clears the owed mark.
The grant can exceed the cap but counts against it.
`Admission.SettleFact` also restores owed slots after the engine settles, before the outbox can claim a start that needs one.
`StartHeldRetro` marks a bound parent's slot owed again when its retro starts.
The binding ends when an issue leaves the workflow (`leave`), gets a different pull request (`putPullRequest`), or takes the merge that moves it out of `merging` into `verifying`, where no slot is kept (`closeMerged` in a lingering tree, `enterVerifying` otherwise).
It also ends when the task restarts (`startAtFirstStep`), a plan version changes or removes it (`writeVersion`), or the issue or tree starts a new generation (`ClearGeneration`, `ClearTreeGeneration`).
Each clear removes the slot mark from the affected issue's queued starts in `accepting`, `retro` and `merging`.
When re-admission carries an orphan's task, `readmit` uses `BindSlot` to write the same approval for its new tree and generation.
Other moves leave any binding to the old tree inactive.
Under `BindsPastReview`, `blockers.waitsOf` frees no slot for a wait of an issue that stands in one of those three phases.
Work that stood past its review when the release started has no binding, so it runs under the rule it started with.
A rollback runs the migration's way back first, for the project that rolls back and with its daemon stopped: it takes the slot mark off that project's queued starts of those phases and clears its bindings, and drops nothing (`docs/kubernetes.md`, "Rolling back the release that binds an admission slot to a review approval").

`message.withdrawn` stays in Dispatch's event log and browser feed, not on an Envoy issue topic.
The daemon's catch-up read of the log does not turn a withdrawal into a workflow fact.

Intake and the workflow engine read the deployment's repository equivalence (`repository_renames`, `config.Config.RepositoryRenames`, a `ghrepo.Renames`) at the sites below, so a transfer that renames a repository leaves the trees already recorded under the old name running:
in intake, `ConsumerSpec.Renames` carries the pair into the consumer's `recordedPullRequest` read;
in `workflow`, one `Engine.sameRepository` compares two names without regard to case and takes the two names of a configured pair as one repository (`ghrepo.Renames.Same`), at `issueForBranch`, `ownPullRequest`, the opened handler's redelivery test, `check.go`'s comparison of a recorded check, `noteOnce` and `Engine.ApplyRepositoryChange`, which therefore corrects nothing when Dispatch re-points an issue at the repository the one it is recorded on moved to, or still names the old name after the rename pass wrote the new one.
The opened handler also reads the clock of a cleared pull request under each name that `ghrepo.Under` gives (`pullRequestOpened`).
Some comparisons of a repository's name do not read the equivalence.
Intake matches an event's repository to the heard set by `strings.EqualFold` alone, and reads no pair.
When the daemon publishes the whole set, at boot or again after a refused update, the set holds the other name of each pair that a record names (`heardRepositories`).
When a new record or a correction names a repository after boot, the daemon adds that name to the set alone, without the other name of its pair (`hearRecorded`).
Intake's `settleObserved` compares two Dispatch resolutions of one issue by `strings.EqualFold` alone.
The engine's `basePush` lists the open pull requests on a base under the push's own name alone, with an exact match (`record.Store.OpenPullRequestsOnBase`).
The engine's `merged` lists, through the same lookup, the open pull requests on the merged pull request's head branch under the record's name of the repository, and writes a `base-merged` notice on the issue of each whose issue is the daemon's own on that repository and project (`tellBaseMerged`, through `ownPullRequest`), after its guard for a merge that is already recorded, so a redelivered merge writes none, and before the close and the `pr-merged` notice; the notice changes no phase, slot or hold.
`ApplyRepositoryChange` makes a recorded issue's repository follow the one Dispatch resolves the issue to, in these passes, which read that resolution: a live Dispatch event (`Engine.dispatchIssue`), the boot listing (admission's reconcile), admission's hand-over of a recorded child as a root of its own, and `internal/daemon`'s `followRecorded`.
It writes nothing on a record that holds no repository (`record.Issue.Unfilled`), which a backfill fills: the boot's, or the refresher's while such a record is left (`backfillLater`).
Once a boot is over, `followRecorded` runs over every recorded issue if that boot's listing found a recorded issue that Dispatch resolves to another repository, because that listing reads GitHub for none.
It runs over each recorded issue whose event's or hand-over's reads GitHub did not answer, until GitHub answers.
The ask for that follow wakes the refresher at once where no follow already owed covers the issue (`requestFollowOf`).
Where one covers it, the ask wakes nothing, because a pass that reads the issue is already coming.
That pass is the one that the earlier ask woke, or, after a pass left the issue owed, the next pass.
The refresher's backoff starts that next pass, unless a new ask wakes one sooner.
`followRecorded` also runs over each issue whose correction the engine skipped because its record moved after the fact was prepared.
When a fact that passes `record.Issue.Outdates` reaches `ApplyRepositoryChange` on a filled record, has an empty `PreparedAgainst`, names a repository that `sameRepository` does not match to the record's, and carries neither a read of GitHub nor a refusal, `followRecorded` runs over that issue too.
Such a fact can be an event prepared while the issue had no record, or while its record held no repository, and applied after a listing recorded the issue or the refresher's backfill filled the record (`backfillLater`).
The engine asks for each of these last two follows when the apply commits.
Each correction is written from the GitHub read that its fact carries (`intake.DispatchIssue.RepositoryRead`: GitHub's spelling and the default branch), read fresh by `correctionReads` for that preparation or shared by `readCorrection` across one `followListing` pass (`followReads`), never from a read the daemon kept across passes.
It applies the correction with one statement of the caller's transaction (`record.(*Postgres).CorrectIssueRepository`), which writes the new repository, its default branch and GitHub's spelling of it, keeps the repository the record held and the moment of the correction, and clears whatever change was waiting.
A fact also carries the repository its record held at its preparation (`intake.DispatchIssue.PreparedAgainst`, `intake.Handover.PreparedAgainst`).
Where that repository is set and the record now holds another repository, `ApplyRepositoryChange` writes nothing from the fact: two reads of Dispatch at one sequence cannot be ordered and a correction moves no sequence, so such a fact would put the record back on an older resolution.
The engine asks for a follow of that issue on its transaction's commit instead (`workflow.Config.FollowIssue`, the daemon's `requestFollowOf`), and the next boot's listing covers a process that stopped between the commit and the ask.
A correction writes no repository that GitHub answered a role App is not installed on.
Unless the record takes the other name of a configured pair in its place (the next paragraph), the record keeps what it has, the issue is told of it unless its last repository note said the same at the same resolution (`noteOnce`), and the change waits on the record (`record.Store.NoteIssueRepositoryChange`).
The preparation of a later event (`prepareRecorded`) reads the change again when the event carries a resolved repository that moves the record, admission's hand-over preparation (`prepareHandover`) does so when its Dispatch read moves the record and is not outdated by `record.Issue.Outdates`, and the follow that the next boot's listing asks for (`followRecorded`) reads it after boot where the issue's listing then still moves the record, since that listing reads GitHub for no repository.
Since #4493 the daemon reads no repository mapping, so a waiting change is applied only from one of those three passes, or from a follow that one of them asks for.
The daemon matches no deploy run any more.
The merge that opens a production check starts its first look.
After that, only three things wake the check: the `wake_at` that its own agent gave on a `pending` report, the retry of a look nobody reported, and the check's own bound.
The check's own agent is the role that the check records (`record.ProductionCheck.Role`).
A check that this release opens takes that role from the project's `production_check` (`openCheck`).
So `projects.<KEY>.deploys` is read for nothing and only warned about.

Six reads look up one pull request by its repository in the `pull_requests` table and ask under each name that `ghrepo.Under` gives: the engine's `pullRequest`, `pullRequestByBranch`, `pullRequestRow` and `pullRequestRowByBranch`, `internal/daemon`'s `reviewedRepository`, and intake's `recordedPullRequest`.
The fact's own name is first, and the pair's other name is read only when the first finds nothing.
This lets a pull request already open at the transfer go on taking its CI, its review and its merge.
The rename pass reads that table without `ghrepo.Under`: it reads an issue's own row under the pair's `from`, and another issue's row that holds the same branch under the pair's `to` alone (`record.RenameIssueRepository`).
After a transfer, an opened or reopened pull request event under the `to` can write the `to` over a pull request row that holds the `from` (`pullRequestOpened`).
The rename pass of `internal/daemon` (`record.RenameIssueRepository`) writes a pair's `to` over its `from` on these rows of an issue: its record, its pull request, its cleared pull requests, its production check and its repository note.
Where another issue's pull request row holds the same branch under the `to`, the pass deletes the issue's pull request row instead.
It runs at boot over every issue of the project.
It also runs over an issue after the daemon removes the issue's pod at a release of the pod or at a suspension of the issue, and over each issue of a tree after the tree's cleanup (`podEnded`).
It does not run when a pod update replaces the pod.
It writes a pair only after GitHub shows the transfer: both role Apps are installed on the `to` and neither is on the `from`.
It leaves the rows of an issue as they are while the runtime keeps the issue's volume for its next pod.
At boot it also leaves them while the runtime holds the issue's Sandbox or pod, or cannot say whether it holds a pod of the issue.
Under tmux it leaves them while a workspace directory of the issue is under the old name or cannot be read.
Admission and a correction also read the equivalence: where neither role App is installed on the name that Dispatch resolves, they write the pair's other name onto the record if both role Apps are installed on the other name.
Until the pass writes a record that holds a pair's `from`, the record keeps that `from`, unless a correction moves the record to another repository, so the pair must stay configured until no row names the old repository.
The pass writes beside `CorrectIssueRepository` and is no correction: the pair names one repository, so it records no repository the issue left, and its statement matches the old name rather than a copy read earlier.
A name is served when GitHub answers that both role Apps are installed on it.
A name of a pair that GitHub has not answered for counts as served where it is the pair's `to`, and as not served where it is the pair's `from`.
So while GitHub has answered for neither name, the rename rule (`ghrepo.Renames.Serving`) addresses a recorded `from` as the `to`.
Once GitHub has answered for both names, the rule addresses a recorded `from` as the `to` only while the `to` is served and the `from` is not, so a pair may be configured before the transfer.
What moves a record onto another repository is Dispatch's own resolution of the issue, which `ApplyRepositoryChange` applies, and nothing else moves it.

The design gate follows Dispatch's own verdict on whether the approval of a gated document stands, where Dispatch sends one, and the version rule where it does not (#5919).
Migration `20261127204213_design_gate_verdict` gives each `design_gates` row that verdict, `record.DesignGate.Verdict` (`record.GateVerdict`): `latest_digest_version`, the newest version Dispatch gave a verdict for, `approval_current`, that verdict, `latest_digest`, that version's digest where a fact named it, and `latest_digest_seq` and `latest_digest_at`, the mark of the fact that gave it.
`approved_digest` (`ApprovedDigest`) is the `approved_sha256` an `artifact.digest` named for the approval the row holds; the two digests are for a reader, and the daemon decides nothing from them.
A row is in hash mode while `latest_digest_version` is set and in version mode while it is null, with `approval_current` null exactly then (`design_gates_verdict_check`); every row the migration found is in version mode.
`digest_owed` is generated as `latest_digest_version < latest_version` and no write sets it, so a late `artifact.version` cannot leave a flag that no digest clears; `record.DigestOwed` derives the same value in Go.
`told_open` (`ToldOpen`) is, in hash mode, whether the step read open when the daemon last told the tree's standing; `basis_root_version` (`GateBasis.RootVersion`) is the version of the root's own document a basis registration stood at; `carried` (`Carried`) marks a copy that `admit`'s `carriedGate` brought from an old root's gate, and the migration set it on each copy it found through `handed_over_roots`.
`record.GateOpen` reads the version rule (`ApprovedVersion == LatestVersion`) in version mode and for a step open on a basis, and otherwise `approval_current` at a `latest_digest_version` at or above `latest_version`, so a row reads closed to every reader that holds work on it while a version owes its digest.
`record.ToldStanding` reads `ToldOpen` in hash mode and `GateOpen` in version mode; the telling of the tree's standing (`putGateTold`) and the state's gated steps (`api.GatedStepViewsOf`, daemon API contract entry 20261128003114) read it, while the gate sentence of a sent task (`gateAtSend`) and the state's why sentence of a tree with a step on a basis (`basisGateReason`) read `GateOpen`.
`record.ToldOpenAfter` is the one write rule of `ToldOpen`, which `classify.ApplyGateFact` and the workflow's own moves (`gateRegistered`, `putGateTold`) apply: `GateOpen` where no digest is owed, and for a step open on a basis at its latest version, whose openness reads no verdict, so a basis that opens a step while a digest is owed is told at once; otherwise the standing told before.
A registration rebuilds the row of a step with no basis and keeps the standing it last told, also one a basis gave (`registeredVerdict`).
`record.OpenOnBasis` and `record.PendOnBasis` leave a step as it is only where the person's own approval holds it (`heldByPerson`: never a step open on a basis, and otherwise `GateOpen` in version mode, and in hash mode `approval_current`, which inside a fill window is that approval's standing at the verdict's version), never by the told standing, which a basis can leave on a row whose basis ended or turned pending while a digest is owed; so a basis registered there, or a pending one that a person's approval of the ancestor's request answers outside a fill window of a newer root version, opens the step at the version registered, and the told standing is set after that move.
`dispatch.Approval.Stands` is the one predicate of whether the approval a read of Dispatch shows stands: where Dispatch sends `digest_owed`, the approval stands when `state` is `approved` and `digest_owed` is false, whatever version was approved, and otherwise only an approval of the latest version stands.

`classify.ApplyGateFact` applies to its row each artifact event and gate seed's read that `applyArtifact` takes and `artifactIgnored` does not pass over as stale or ungated, and `registeredVerdict` applies it to a registration of a gated step whose read carries a digest field; it is `classify.ApplyDesignGateEvent` for a fact with no digest field on a row in version mode.
Entry: an `artifact.version`, an `artifact.digest` or a read that carries `digest_owed` puts a row in version mode in hash mode, first with a verdict at its latest version that the version rule gives over the root's own approval (for a step open on an ancestor's approval, over the row with its basis closed, `record.CloseBasis`), marked by the newest review the row holds, and the standing the row read as `ToldOpen`; the entering fact's own verdict replaces that entry verdict only at or above that version, with a mark the entry verdict's is not after.
Return: of the facts `classify.ApplyGateFact` applies, an `artifact.version` above `latest_version` that carries no `digest_owed`, or a read whose approval carries none, clears every verdict column (`versionModeAgain`); an older such version changes nothing.
A version raises `latest_version`, and while it owes its digest it changes nothing else, but for a root's gate wait that today's rule moves with no answer (`moveAwaitedGate`).
A digest gives the verdict when its version is above the verdict's, or the same with a later mark (`record.EventMark.After`); above `latest_version` it acts first as that version's `artifact.version`, and it writes no approved version.
A true verdict, a digest's or a read's, does not reopen a version whose changes request the row records with no approval of that version.
A person's review keeps today's rules, and in hash mode a review at or above `latest_version` also gives the verdict, true for an approval and false for a changes request, while a review of an older version gives none and queues the gate seed (`classify.GateFactResult.SeedWanted`).
A read (`register_gate`, the gate seed) records what one function gives of the Dispatch body (`intake.ReadApproval`): `approval.version` as the approved version, with its reviewer and the review's mark, wherever Dispatch shows an approval in hash mode, also while the digest is owed, and only an approval of the latest version otherwise; it gives its verdict at `latest_version` where `digest_owed` is false, marked no earlier than that review (`VerdictMark`), and where `digest_owed` is true only raises `latest_version`.
The verdict's mark carries a sequence floor: each reads the issue's `last_seq` before the approval and marks the verdict at the greater of it and the review's sequence (`intake.ReadApproval`), so an event the read did not show, a review whose transaction began before the read and committed after it among them, is ordered after the verdict in either order the two reach the row; a Dispatch that gives no sequence leaves the read's time alone, and a carried copy's seed, whose `last_seq` is the copy's and no place in the old root's log, takes the review's sequence alone as its floor.
The workflow tells a change only where the told standing moves (`putGateTold`, over `standingGateTold`): an artifact event or a gate seed's read that leaves the row owing its digest answers no wait and moves no told standing, though a changes request it carries is told by today's rules (`tellChangesOnce`), and the fact that settles the row (`classify.GateFactResult.Settled`) runs by today's rules what the owed version held back, the answer of a root's wait and the end of a basis at a root version above the one the basis was registered at (`record.RegisteredRootVersion`).
An opening that a verdict gives with no new approval answers a root's wait as an approval does (`answerVerdictOpening`) and is told with today's kinds, naming the approval the row holds and no actor; news follows a rise of the approved version, never a verdict alone (`newsDue`).
A step open on an ancestor's approval follows Dispatch's verdict on the ancestor's document, not on the root's own: the root's own verdict moves nothing for it, and `workflow`'s `ancestorVerdictEndsBasis` closes it (`endOpenBasis`, told as `basis-ended`) when an `artifact.digest` of the basis version or a later one, or a read of the ancestor's document, shows the ancestor's approval not standing, marked after the approval the basis rests on, so a late or replayed fill of the basis version, or a read taken before that approval, ends nothing.
A step pending on an ancestor's request opens on a person's approval of the basis version that Dispatch reports standing (`judgeBasisRead`), and an `artifact.digest` of the basis document is a cue that reads it again (`pendingBasisCue`), as is a fact that settles the root's own row and leaves the step pending (`applyArtifact`), so an approval of the request that the fill window held back opens the step then.
An ancestor of another project sends this daemon no event, since the intake drops every event of another project's issue: at each controller tick `internal/daemon`'s `queueBasisSeedsOfOtherProjects` queues one seed for each step of the project that rests on, or waits on, such an ancestor (`record.Store.GatesOnBasisOfOtherProjects`), a pending-basis seed for a step that waits and a gate seed for a step that stands open, so a pending step opens, and a changes request reaches the root's architect, within one controller wake interval.
It queues none for a step that a seed of its kind still in the outbox reads (`record.Store.QueuedSeedSteps`), and none for a root out of the workflow or whose tree lingers (`record.Stopped`).
A carried copy takes only what opens it (`copyTakes`): an approval, a digest or a read that shows the approval standing, at the copy's version or a later one.

Before each start the gate holds, once the record shows the gate open, the outbox reads Dispatch (`designGateStandsInDispatch`): each member's first phase (`firstPhaseStart`, through `startNewsOf`), each merger start, and each held message that would wake a released merger (`mergerWaitsForTheDesignGate`, which `deliverHeld` reads too).
It reads each registered gated step that stands on no basis and is no carried copy.
A read that fails holds the start on its backoff.
Where `Stands` is false, the start is held and that step's gate seed is queued unless one is pending that no lane holds (`record.EnqueueGateSeed`), whose read closes the record and tells the tree, or, where Dispatch owes the digest, gives no verdict and leaves the telling to the fact that settles the row.
A step whose document Dispatch names on another issue is logged and passed over (Departure D3).
A merger's news-only start reads the record alone.
At each boot `queueRecordedGatesPublish` queues one gate seed for each registered gated step that reads closed in a tree in the workflow, carried copies and steps pending on a basis included, so a verdict the intake lost is read again; the boot catch-up (`catchUpWindow`) replays `artifact.digest` with the other artifact events.
A step open on a basis reads its root version from `approved_version` (`record.RegisteredRootVersion`), which both releases write at the registration and `OpenPendingBasis` sets to the pending registration's root version, so only a pending step reads `basis_root_version`, and a pending basis from before the migration reads its latest version in version mode and its verdict's version in hash mode.
A person's approval of the ancestor's request inside a fill window of a newer root version opens no pending step (`openPendingBasis`): that version's digest ends the wait, told as `basis-ended`.
A daemon from before the migration names none of these columns, so it leaves them as this release last wrote them and never settles what a version owing its digest held back; no reader of this release reads past what it left.
A rollback runs the migration's way back first, for the project that rolls back (`<PROJECT>` in the block), with that project's daemon stopped: for that project's rows alone, on each row that owes its digest it ends each basis, open or pending, whose root version is below `latest_version`, then it marks the carried copies again as the migration does and puts each row in version mode with every other column the migration adds cleared; it drops nothing and deletes no version row, so the daemons of this release that serve other projects from the same database go on, and it tells nobody.
Each boot of a daemon with the workflow, before it applies any fact, writes its `daemon_boot` row and its row of `design_gate_verdict_boots` in one transaction (`openWorkflow`'s `recordBoot`, through `store.Store.RecordWorkflowBoot`, before the repository backfill), and the daemon takes that id over for the boot (`takeBoot`) rather than recording a second row; a boot that returns before it is ready stamps that row as it returns (`stampRecordedBoot`).
A daemon without the workflow records its `daemon_boot` row alone, once it is ready (`store.Store.RecordBoot`), since it runs no reset.
Where the project's newest earlier `daemon_boot` row has no row of `design_gate_verdict_boots`, an earlier release, or this release without the workflow, booted since, and that same transaction puts the project's rows in version mode, clears every column the migration adds and marks the carried copies again as the migration does (`record.ResetGatesAfterEarlierRelease`); it ends no basis and tells nothing, since the columns cannot show what the earlier release did.
It then queues the gate seed of each registered step that the deployment takes (`record.TakesStep`) in each tree in the workflow (`record.EnqueueGateSeeds`), whose verdict tells each change from the standing that version mode reads, as any gate seed's does.

The Go Dispatch client (`internal/dispatch`, `New` with its `Release` option) takes the daemon's release from the workflow runtime (`openWorkflow`), and at boot from `dispatchCredential` for the whoami of a credential traded under `dispatch_token_broker`, and names it in every request's `User-Agent`, `legion-daemon/<release>`, or `legion-daemon/(devel)` when none is named.
It calls `/api/v1` for every read and write but the read of one issue, and Dispatch deprecates `/api/v1` from the first `legion-envoy` release that carries pull request #4274 and serves it until a deployment ends it.
Every daemon read of one issue goes through `IssueRow`, which reads the issue's row alone, `GET /api/v2/issues/{key}?exclude=artifacts`, so its time does not grow with the issue's documents.
On a 4xx that says the read is not served (each 4xx but a 404 `ISSUE_NOT_FOUND`, a 408 and a 429: a 400 `QUERY_KEY_UNKNOWN` from a Dispatch older than the `exclude` key, a router's 404, a proxy's codeless 4xx, a 401 or a 403), it reads the `/api/v2` detail, then the `/api/v1` detail, and the answer of the last read decides; a 404 `ISSUE_NOT_FOUND`, a 5xx, a 408, a 429, a transport failure or a deadline is returned as it is.
Before each of those detail reads it logs one Warn line, `Dispatch does not serve the issue row read; reading the issue's whole detail`, with the issue, the refusal and the next read, to the logger its `Logs` option names (the daemon's own, through `daemonDispatchClient`), else `slog.Default()`.
It keeps no memory of a refusal, so the first read after a Dispatch deploy that serves the row read is the row read.
The client lists an issue's children in every project (`ListChildren`, `GET /api/v1/issues?parent=KEY` with no project): the controller tick lists them for each started parent and each root whose first phase waits on its children (`readObserved`), and reads each child of another project, so the children-first hold and `awaiting_children` count such a child (`record.ChildOpen`, any status but `done` and `icebox` for a child no record holds) within one wake interval.
It writes the status of an acceptance with `refuse_open_foreign_children` under an `Idempotency-Key` (`SetAcceptanceStatus`), and reads Dispatch's `409 FOREIGN_CHILD_OPEN`, and the parent status rule's `409 PARENT_STATUS_CONFLICT` where Dispatch runs that rule and the refusal lists a child, as the children that hold the write (`ForeignChildrenOpen`).

News that a holder is owed of an approved new version (`record.OwedNews`) reaches that holder from the record at send.
The opened role message is composed when the gate opens, and only a holder that is owed no news gets it (`openingDelivery`).
Migration `20261119203047_design_news` adds the told record, `design_news_told`, one row per issue and audience: the `holder` row is what the session holding that issue's phase took, and the `architect` row of a tree root what that tree's root architect took.
`versions` maps a gated step to the approved version taken.
A step that `versions` does not name is a version that the record does not know, and the value 0 is a step taken while no approved version of its document stood.
`opening_owed` says the gate's opening is owed to that audience.
A confirmed delivery's copy of the news its prompt carried (`pending_task_deliveries.carried_news`) is a credit, not a write to the row: every reader reads the told rows through `design_news_told_in`, which adds each standing credit, and a credit counts only in the run it was rendered in (`design_news_current`).
The write that records `carried_ran`, once the turn's result says the turn ran, folds the credit into the row (`store.settleDesignNews`).
A take-back or a retirement writes nothing to the told rows: the delivery written without its copy, or deleted, ends its credit.
`Engine.enter` writes the record of a member's step's agent at its working entry (`record.Store.BaselineAgentTold`), so a delivery retired before its turn ran leaves its news owed.
A member is owed news of a step only when all of these are true:

- The tree is gated on the step.
- The standing gate is open and the tree does not linger.
- The step's approved version is above the told one, or the record does not know the told one.
- The step concerns the member: `spec` and `decisions` concern every member, and `criteria` only the tree root.
- The member is in the workflow, in a phase that has a holder.
- The member's pull request has not merged.

`Engine.backward` also refuses to move back a member whose pull request merged: with `WAITING_ON_CHILDREN` where it waits in `awaiting_children`, and otherwise with `BACKWARD_REFUSED`.
The change set of a pair whose earlier version is above 0 is Dispatch's, read from `GET /api/v1/artifacts/{id}/changes` and kept in `design_changes` once per document and version pair, `read` or `unavailable` with its reason, since two stored versions never change.
A pair from version 0 has no earlier approved version: the daemon records it `read` with no change and does not ask Dispatch.
The outbox kind `design_changes` (`record.DesignNewsReconcile`, one unrun row per tree) runs on a lane of its own, `record.LaneDocuments`, so its Dispatch read holds back no start, stop or suspend of the lifecycle lane and waits behind no architect notice of the board lane.
Its executor, the daemon's `designChanges`, records each pair.
For a told row whose items each name a pair that changed nothing of the work (decision blocks alone, or a version Dispatch answers `unchanged`: `record.DesignChanges.WorkUnchanged`) and that owes no opening, it raises the row's told versions and sends nothing.
For each other told row owed news, it queues a news-only start (`record.SuperviseRequest.News`) for the claim that holds the row, where it can name that claim.
It queues no start for a claim that already has a news-only start queued, holds a task that its worker did not take, or cannot take news now.
A row with an item that the record cannot tell yet, such as a pair whose change set is not recorded, waits.
Four writers queue a `design_changes` row (`record.QueueDesignNews`): `putGateTold` where `newsDue` says news is due, `Engine.queueMovedNews` when a phase move, a release from `held` or the operator's restart of a phase (`restartPhase`) leaves its holder owed news, `designNews` when a send drops a carried item that a reconcile can still send (`readNewsAtSend`'s `dropped`, via `queueDesignNews`), and the entry sweep's tick (`queueOwedDesignNews`) as the backstop.
`newsDue` says none is due for a row that owes its digest.
Otherwise it says news is due when a gated step's approved version rises.
In version mode it also says news is due when the standing gate opens.
In hash mode it also says news is due when the standing gate opens or the row's owed digest settles, but only where a member's holder or the root architect is owed news (`record.OwedNews`).
Every start that delivers a phase entry's work, and every news-only start, carries the news its role is owed, which `workflow.RenderNews` renders at send from the record as it stands then.
An item whose change set is not recorded yet stays owed, and a merger's start waits while its change set is not recorded (`mergerWaitsForTheDesignGate`).
A start that names no entry and is not a news-only start, a resume among them, carries its own text alone.
A start that brings back a failed or retired claim delivers no task where the claim still holds a task of its phase that it will work (`keepsStartTask`), so that start carries no news.
The opening is decided for each holder in one function, `openingDelivery`, which `tellGateMoved` calls.
A gate that moves in a tree that lingers tells nobody.
Otherwise `tellGateMoved` addresses the root architect and each member whose phase names a role other than the architect (`RoleFor`).
A holder owed news is sent no role message, its `opening_owed` is set, and the news task leads with the opened sentence.
Each other holder that it addresses is sent the opened role message.
Where its told row shows it, that message adds that nothing its issue holds changed, or, for the root architect, that nothing the tree holds changed.
A child's own architect is sent no role message of the root's gate: it gets the opening only through the news that it is owed for a member in accepting that it holds.
The closed message goes, as before, to the root architect and to each member whose phase names a role other than the architect.
