// Package record owns the durable Postgres-backed facts of Legion's issue workflow.
package record

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/pods"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/treelifecycle"
)

// AttemptRun is the latest check-run id the daemon observed for one check name (ID), with the
// head GitHub reported that run on (Head) and what the run came to (Conclusion). Those two are
// facts of the run rather than of the settlement that carried it, and they are kept with the id
// because the fence is merged per check name over the settlements of the head it stands at
// (classify's mergeAttemptSets): each name keeps its highest run id, so the head and the
// conclusion must be the ones of that run and never a mixture of two runs'. What they answer is
// which names are red (classify.ApplySettlement derives Failing and Cancelled from them), which
// names are green on the pull request's current head (classify.GreenContexts), and whether GitHub
// has reported a check run on that head itself (classify.ChecksConcludedOnHead). A skipped run
// answers each of them exactly as a succeeded one does (RunConclusion says why).
//
// Both are optional in the stored JSON, so a row written before dispatch://INFRA-714 added them
// still parses, and such a row carries neither. It fails closed on both readings: an empty Head
// is no head, so the run is never one on the current head, and an empty Conclusion is no
// conclusion, so it never makes its name red. The names of such a row come to what the stored
// Failing and Cancelled lists say of them, which is what they came to before.
//
// GitHubConclusion is the word GitHub gave the run (success, neutral, skipped, timed_out, or one
// GitHub adds later), as the listener's settlement carried it, and only once intake's decoder
// took it for a word (decodeChecks). It decides nothing: every decision reads Conclusion, so two
// runs that differ only in their word decide alike. It is kept so the texts the roles read name a
// run by GitHub's own word rather than by the coarser conclusion. It is optional in the stored
// JSON too: a row written before dispatch://INFRA-4135 added it carries no word and reads as it
// did, a run named by its conclusion, and a daemon of the release before this one ignores it.
type AttemptRun struct {
	Name             string        `json:"name"`
	ID               int64         `json:"id"`
	Head             string        `json:"head,omitempty"`
	Conclusion       RunConclusion `json:"conclusion,omitempty"`
	GitHubConclusion string        `json:"githubConclusion,omitempty"`
}

// RunConclusion is what one check run concluded, as the settlement reporting it said: the
// listener names a run that failed and a run that was cancelled, and a run it reports as neither
// succeeded, since it settles a commit only once every check it has seen there is terminal
// (classify.ApplySettlement, which reads a candidate's Failing and Cancelled lists for it). A run
// the settlement's skipped group names is skipped: GitHub concluded it skipped, so it ran nothing
// on that head. Every decision takes a skipped run exactly as a succeeded one
// (dispatch://INFRA-4135 R2): neither makes its name red, each is a run on the head GitHub
// reported it on, and each makes its name green there (classify.GreenContexts), since GitHub's
// branch protection takes a skipped required check as passing. Only the texts the roles read name
// it differently, so no role is told that a check which never ran passed. "" is a run recorded
// before the conclusion was kept beside the id.
type RunConclusion string

const (
	RunSucceeded RunConclusion = "succeeded"
	RunSkipped   RunConclusion = "skipped"
	RunFailed    RunConclusion = "failed"
	RunCancelled RunConclusion = "cancelled"
)

// CommitStatus is one commit status a CI settlement named for the head it was of: GitHub's
// context, the state the newest terminal status of that context came to, spelled as GitHub
// spells it (CommitStatusSuccess, CommitStatusFailure, CommitStatusError), and GitHub's
// created_at of that status. A status is an entry of its own kind, apart from the check runs, so
// a context that shares its name with a check run is never that run. CreatedAt is what orders two
// statuses of one context (classify.ClassifySettlement, ApplySettlement): a status has no id, and
// the listener numbers the settlements of a record the bucket's TTL removed and wrote again
// afresh, so its generation does not order them. It is a plain field, since every status a
// settlement names carries one (intake's decodeChecks). Head is the head whose settlement named
// the status: the pull request keeps the statuses of its checked head (PullRequest.Statuses),
// and each text names only those stamped with the head it is about (workflow's settledChecks and
// headChecks), since a daemon of an earlier release writes checked_head after a rollback and
// leaves this list as it was. A settlement's own list (Settlement.Statuses) carries no stamp: the
// settlement names its head, and the stamp is put on where the list is kept
// (classify.ApplySettlement).
type CommitStatus struct {
	Context   string            `json:"context"`
	State     CommitStatusState `json:"state"`
	CreatedAt time.Time         `json:"created_at"`
	Head      string            `json:"head,omitempty"`
}

// CommitStatusState is the state a settlement names a commit status in. GitHub's other states,
// pending and expected, are never recorded, so no settlement names one.
type CommitStatusState string

const (
	CommitStatusSuccess CommitStatusState = "success"
	CommitStatusFailure CommitStatusState = "failure"
	CommitStatusError   CommitStatusState = "error"
)

// Failed is whether the status is a failed one: in failure or in error.
func (s CommitStatus) Failed() bool {
	return s.State == CommitStatusFailure || s.State == CommitStatusError
}

// StampedWith is whether the status is one the pull request keeps for head: it carries head's
// stamp (PullRequest.Statuses). A status with no stamp, as a settlement names it, is kept for no
// head. It is the one place that test is written, and the classification of a settlement
// (classify's statusNews), the merge of its statuses (mergedStatuses) and each text that names
// them (workflow's keptStatuses) read it, so none of them can drift from another.
func (s CommitStatus) StampedWith(head string) bool {
	return s.Head != "" && s.Head == head
}

// ClassifiedPush is one branch push as the daemon records it: a fact about two commits, the head it
// replaced (Before) and the head it left (SHA), true whenever it is learned, and whose push it was.
type ClassifiedPush struct {
	SHA string `json:"sha"`
	// Before is the head the push replaced, empty when the push did not say.
	Before string `json:"before,omitempty"`
	// ByReviewApp is whether the push was the review App's (its pusher is the review App's bot login).
	ByReviewApp bool `json:"byReviewApp,omitempty"`
	// Sender is the login of the account that pushed (the webhook's sender), empty from a listener
	// that predates the field. A synchronize names its move's push by it (classify.pushOf).
	Sender string `json:"sender,omitempty"`
}

// NoCommit is the commit GitHub names for a ref that does not exist: a push webhook's `after`
// when the push deleted the branch, and its `before` when the push created it.
const NoCommit = "0000000000000000000000000000000000000000"

// Issue is one durable workflow record. Status is the issue's lifecycle status as the daemon holds
// it: set when the daemon queues a status write, and set again from each Dispatch event or boot
// listing that changes the status Dispatch shows, the daemon's own echoes included, except a
// session's write the daemon sets back (sessionStatusWrite), which leaves it. While a chain of
// writes is queued, it can briefly hold an earlier write's echo.
type Issue struct {
	Key             string
	Tree            string
	Project         string
	Title           string
	Parent          *string
	Phase           phase.Phase
	Generation      uint64
	Status          string
	Rank            string
	LingerUntil     *time.Time
	Hold            *Hold
	LastDispatchSeq int64
	// HandedOver is whether the issue carried LegionLabel when Dispatch last showed it: what hands
	// a root, or an orphan admitted as one, to Legion. A child running under its tree needs none.
	HandedOver bool
	// TakenBack is whether the issue's run has stood in a phase of its own — one that carries a run
	// (CarriesRun's rule: neither phase.Admitted nor phase.Done) — as part of the tree it now roots or
	// belongs to. It is a fact about the run, not about the issue's history. Promotion reads it
	// because the spec exempts a tree Legion takes back after it finished and lingered: both that the
	// issue ran and that the tree coming back is its own, since re-admission leaves such a root at
	// phase.Admitted carrying no run, the same shape as a waiting root that only left the line and
	// returned, or a child handed over from a finished tree as a root of its own, both of which are
	// checked (blockers.Exempt).
	//
	// The workflow's transition writes the mark as the issue moves into such a phase
	// (workflow.Engine.transition), the only way an issue first leaves phase.Admitted for one. It
	// lasts through that phase's end and its root's leave into a linger, and re-admission keeps it
	// when the root's own tree comes back, the work that earned it. Every other path that opens a run
	// starts the run clean: a child's re-entry into its tree records its new generation without it
	// (workflow.Engine.enterChild), and re-admission clears it when another tree's work reaches a root
	// of its own without its run (admit.Admission.readmit), what that child ran being its old tree's.
	// An orphan that carries its run keeps the mark with it, the run being its new tree's from then
	// on. So no issue is exempt from the blocker check unless the run it is exempt for is the run it
	// arrived with. Nothing else writes it.
	TakenBack bool
	// DispatchStatus is the status Dispatch showed at the newest event or boot listing applied to the
	// record (LastDispatchSeq's), whatever the daemon has queued since: every event carries the whole
	// issue, so only an event whose status differs from it writes a status.
	DispatchStatus string
	// Priority is the issue's own Dispatch priority (P0 to P3, or none) as the newest Dispatch
	// observation applied to the record showed it: a live event, the boot listing or a detail
	// read, each of which carries it, written wherever the record takes that observation's rank.
	// It never takes a priority from the delivery rank decision or from the tree root.
	Priority Priority
	// Resolved is the priority Dispatch resolves the issue to, with the issue it comes from, as the
	// same observation showed it (record's Resolved), taken wherever Priority is taken: admission
	// reads it (AdmissionPriority), the issue's own priority keeps its meaning.
	Resolved Resolved
	// Repo is the GitHub repository (owner/name) the issue targets, and DefaultBranch that
	// repository's default branch: Dispatch's resolved repository and GitHub's default branch when
	// the daemon first recorded the issue (a root's admission, a child's recording under its tree, an
	// orphan's admission), and Dispatch's own correction of it from then on
	// (Store.CorrectIssueRepository, the one writer that moves an issue onto another repository).
	// No ordinary record of the issue moves them: a carried child, a re-admission, a hand-over and
	// an observation prepared before a correction all keep what the record holds (Store.PutIssue
	// names none of the three in its update). This release has one more writer, beside that one:
	// its rename pass writes a configured rename's new name, in GitHub's spelling, over its old one
	// on Repo and GitHubRepo once GitHub shows the transfer, while no pod of the issue is live,
	// under tmux while no workspace directory of it is under the old name (RenameIssueRepository),
	// and dispatch://INFRA-3532's own change removes that pass. It is no correction: a pair's two
	// names are one repository (ghrepo.Renames.Same), so the issue stays where it is, and its
	// statement matches the old name it replaces, never a copy read earlier, so it writes no stale
	// repository back. Every repository-dependent action reads them. Repo is spelled as the issue's
	// workspace and shared clone are, which can be a clone's spelling that differs from GitHub's in
	// case.
	Repo          string
	DefaultBranch string
	// GitHubRepo is GitHub's own spelling of Repo, taken with it and changed only with it: by a
	// correction of the pair, or by this release's rename pass (RenameIssueRepository). It is what
	// Envoy's event subjects carry, which NATS matches case-sensitively, so GitHub intake hears the
	// issue's repository by it, read from the record at boot. Under a configured repository rename
	// (`repository_renames`) whose two names are Repo and the name GitHub holds the repository
	// under, it is the pair's spelling of Repo's own side instead, which GitHub publishes nothing
	// under after the transfer: the record's two repository columns must name one repository, and
	// a record keeps the name it was recorded under until the rename pass writes the pair's new
	// name, in GitHub's spelling, on both. Intake still hears the issue, because the daemon
	// subscribes to both names of a pair (heardRepositories), and every GitHub call the daemon
	// makes for the record addresses the repository GitHub serves it under now
	// (ghrepo.Renames.Serving) rather than this field.
	GitHubRepo string
	// RepoCorrection is the newest correction of the issue's repository, nil for a record no
	// correction has reached, which is every record written before the correction existed. Only
	// Store.CorrectIssueRepository writes it: what a worker's next task names beside the new
	// repository, and what says that work saved before that moment is of another repository.
	RepoCorrection *RepositoryCorrection
	// RepoChange is a repository Dispatch has named that the daemon has not applied to the record
	// yet, and why it has not, nil when nothing waits. Store.NoteIssueRepositoryChange writes it,
	// and the correction that applies the change clears it (Store.CorrectIssueRepository), so what
	// is here is always a change still to be made.
	RepoChange *RepositoryChange
	// Ancestry is the keys of a root's Dispatch parent chain, from its parent upward to the top,
	// stopping only at a repeated key or back at the root, as the newest Dispatch observation
	// applied to the record was prepared with (intake's DispatchIssue.Ancestry), or as the
	// preparation of an event of an issue on that chain read it again (intake's
	// DispatchIssue.Reread): kept for a labelled todo root under a parent unrecorded or recorded as
	// a root, such as a child of a live tree that tree's architect has not released. Such a root
	// is held under that unreleased child (the ancestry hold) and waits for no slot while any live
	// root is on its chain (Waiting), exactly while that root's release would reach it; it is not
	// the hold on Dispatch blocked-by links (blockers.WaitsOn). Empty for every other record, for a
	// root that ran as a tree of its own (workflow's RanAsRoot), which no release adopts, and
	// cleared when adoption takes the record into a tree.
	Ancestry []string
	// HandedOverFrom is the key of the tree the issue left when it became a root of its own, while
	// the tree of its own has still to be opened: re-admission (admit.Admission.readmit) writes it
	// whenever it moves a member of another tree into a tree of its own, a child its finished tree
	// handed over (carrying its run or not) or an orphan a person admitted, and the promotion that
	// opens that tree clears it (admit's promoteHolds), because the run the record carries is this
	// tree's own from then on and the waiting line reads the mark as a tree still to be opened
	// (QueuedRoot, ran). Such a root stays its own tree whether or not the mark is still set
	// (workflow's RanAsRoot, which reads the opened lifecycle too): no admission sweep or release
	// of children adopts it, into the tree it left or any other, and no ancestry hold holds it.
	// Empty for every other record.
	HandedOverFrom string
	// ToldParent is the Dispatch parent the issue was last told it stays its own tree under: a root
	// that ran as a tree of its own, which no release of children and no admission sweep adopts
	// (workflow's RanAsRoot), that a person has made a child of a live tree. The telling is one
	// message on the issue and one notice to that tree's architect, sent once per parent value
	// (workflow's tellReparented), so every later event under the same parent repeats nothing while
	// a move under another live tree is told anew. Empty for every other record and for one never
	// told.
	ToldParent string
	// Awaiting is what a root in phase awaiting_person waits on, nil in every other phase: the two
	// change together, as Hold and held do.
	Awaiting *Awaiting
	// HandoutSeq is the highest Dispatch sequence of the issue the record held when the daemon last
	// gave the root's architect work (Store.StartHandout, Store.TakeInThrough), 0 for never. It is
	// never lowered, and only those two write it: PutIssue keeps the stored value.
	HandoutSeq int64
	// DeclaredSeq is the newest Dispatch sequence of a hand-back the architect made to a person
	// since its last handout (Store.Declare), 0 when it made none or when nothing it handed back is
	// still with the person (Store.ClearDeclared), and DeclaredAt Dispatch's time of that hand-back
	// (zero when its event gave none). Only Declare, ClearDeclared, StartHandout and TakeInThrough
	// write them: PutIssue keeps the stored values.
	DeclaredSeq int64
	DeclaredAt  time.Time
	// ReleasedForWaitAt is when the daemon took the issue's admission slot away because the issue
	// waits on another issue — a Dispatch blocker of it that is not done, or an open child its own
	// first phase waits for — and nil for every other record. It is the mark that stands an issue
	// whose row was taken away for a wait in the waiting line at the moment it lost that row
	// (Waiting). The row and the mark are written together, so no pass reads a mark beside a row:
	// only Store.ReleaseSlotForWait writes it, with the delete of the row in one statement. These
	// writes clear it (Store.ClearReleasedForWait, Store.ReleaseTreeSlots), and this is the one
	// list of them: the grant of a slot, the ordinary release of a row for good, the issue's
	// departure from the workflow, which the release's own read of the live issues no longer
	// reaches (workflow's leave), and the re-admission of its tree's root, for every issue of the
	// tree (admit's releaseTreeSlots). PutIssue keeps the stored value.
	ReleasedForWaitAt *time.Time
	// SlotBinding records the effective review approval of this task. PutIssue keeps the stored
	// value; the binding is internal to admission and is not part of an API response.
	SlotBinding *SlotBinding `json:"-"`
	// MovedAt is when the daemon last saw the issue move: the time of the newest fact it recorded
	// that meant the issue's own record changed — a Dispatch event of the issue, a GitHub event of
	// its pull request, a phase change, a recorded handoff, a start or a completion (the write
	// sites in internal/workflow). It is never zero: the column that carries it is not null, and
	// the issue is stamped at the moment it is first recorded.
	//
	// Only Store.MarkIssueMoved writes it, and it writes it forwards alone, so a fact delivered
	// late moves nothing backwards. PutIssue keeps the stored value, as it does for handout_seq
	// and the declared pair: a copy of the issue read before a movement would
	// otherwise write that movement away, and every one of the write sites holds a copy read
	// before its own fact.
	MovedAt time.Time
	// TreeStalledToldAt is the movement the daemon has already told this tree's controller the
	// tree stopped for: the newest movement of anything in the tree (TreeQuiet.MovedAt) at the
	// moment the stalled-tree notice went into the outbox, nil for a tree no stall of which has
	// been told. It is written on the tree's root alone, since the stall is the tree's and the
	// notice names its root, and a child's row never carries one.
	//
	// It is what holds the daemon to one notice per stall: the rule tells a quiet tree only
	// where its newest movement stands after this mark, so a tree that has stopped is told once
	// however many passes read it, and a tree that moves and stops again is told anew
	// (admit's tellStalledTrees). Only Store.MarkTreeStalledTold writes it, in the transaction
	// that queues the notice, and PutIssue keeps the stored value as it does for moved_at: every
	// pass that records an issue holds a copy read before its own telling.
	TreeStalledToldAt *time.Time
	// ViewOf is the ancestor whose requirement blocks the issue's spec is a view on (the view
	// fact of dispatch://INFRA-3320 R4): the nearest reviewed ancestor that marks requirement
	// blocks, written at each registration of the issue's spec step, "" where there is none. It
	// belongs to the issue whose documents were read, so a step a hand-over carries to a child
	// carries none.
	ViewOf string
	// ChildrenWait is the phase start a parent held when it entered awaiting_children, nil in every
	// other phase: the two change together, as Awaiting and awaiting_person do.
	ChildrenWait *ChildrenWait
	// ChildrenWaitedAt is when the parent last moved into awaiting_children, nil for a parent that
	// never did. It outlives the phase, which the late-completion guard needs: it refuses a
	// completion of a phase whose entry was raised before this moment (workflow's leftItsPhase).
	ChildrenWaitedAt *time.Time
	// MembersOwed says that a re-admission started this root's generation and its tree has not yet
	// run in it, so the members that re-admission left mid-phase, and the members reopened at done,
	// are still to be brought back (dispatch://INFRA-5471). admit's readmit sets it. It is cleared
	// in three places. Two bring the members back in the same transaction (admit's
	// returnOwedMembers): the root's promotion from the waiting line, and the first admission pass
	// that finds its tree running before any promotion while the root is still handed to Legion
	// and its design gate has opened (admit's returnMembersOfRunningTrees, MembersReturnOwed). The
	// third is that same pass meeting a root a daemon of an earlier release promoted, which brought
	// the members back and never names the column (admit's promotedByEarlierRelease). It clears
	// that mark and starts nothing. A root whose label a person takes off while it waits stops
	// being a queued root and keeps the mark until the label returns. While the mark stands, a
	// tree whose lifecycle is not open under the workflow keeps
	// its root queued whatever the gate says (ran).
	// It is false on a child's row and on every root no re-admission started. Only Store.OweMembers
	// and Store.ClearMembersOwed write it, and PutIssue keeps the stored value, as it does for
	// released_for_wait_at: every write site that records the root holds a copy read before its own
	// fact, and a copy read before the clear would otherwise owe the members a second return.
	MembersOwed bool
	// TreeGeneration is the tree's run, read on a tree root: what fences each member's idle
	// release, its suspension and its design-news credits, and the run of the tree's architect.
	// A root's next change raises the root's Generation and leaves it, so the members and the
	// tree's architect run on. Only a rerun of the whole tree raises it (ClearTreeGeneration). A
	// record starts at its own generation where it gives none, and it is read through TreeRun,
	// which says so for a record built and not read back. PutIssue writes it when it records the
	// issue, and when a write moves the issue to another tree, at the issue's generation: a root a
	// hand-over made starts its tree's run at its own generation. It never writes it otherwise, so
	// a copy of the root read before a rerun never writes the tree's run back. On a child's row it
	// is the generation the child entered its tree at, and nothing reads it.
	TreeGeneration uint64
	// ReadmittedGeneration is the generation of the issue its newest re-admission opened — a
	// person's move of it back to todo: admission's re-admission of a root or an orphan (admit's
	// readmit), the workflow's re-entry of a child under its live tree (workflow's ReenterChild) —
	// and 0 for an issue no re-admission reopened. ReadmittedSeq is the sequence of that move in the
	// issue's Dispatch event log, which names the re-admission (Readmission): the starts of that
	// generation's first phase carry it (Readmitted, SuperviseRequest.Readmission), and they reset
	// the hour of each claim's failed launches once. Both are the issue's
	// own record, written whole by PutIssue from the copy as most fields are; a generation a next
	// change or an adoption raises later leaves them behind, which Readmitted reads as no
	// re-admission. A person's move back to todo that opens no generation, the release of a held
	// root (workflow's releaseHeldRoot), writes neither: its starts are written with the move, and
	// carry its re-admission themselves.
	ReadmittedGeneration uint64
	ReadmittedSeq        int64
	// Merge is the issue's newest merge, its merge snapshot: the pull request that merged, its final
	// reviewed head, the merge commit, the base it merged into, the repository the merge fact named
	// and GitHub's merged_at of that pull request. It is zero before the issue's first merge.
	// PutMergeSnapshot sets it, save a missing head, which FillMergeHead fills, and the fields an
	// incomplete snapshot lacks, which CompleteMergeSnapshot fills, and it replaces a snapshot only
	// with a later merge. PutIssue neither writes nor clears it, and no clear of a generation
	// touches it, so a copy of the issue read before a merge never writes that merge away, and a
	// next change keeps the merge it continues.
	Merge Merge
	// CloseWaitSince is since when the issue's close waits: GitHub's merged_at at an entry from a
	// merge, or the time the request applied for a change a request started. Nil for an issue
	// whose close waits for nothing.
	CloseWaitSince *time.Time
	// CloseWait is the stored wait, the record close-wait.md renders: each item the close waits for
	// with its state and since when it stands, the time of the issue's newest entry into
	// verifying, and the time of the close once it closed. It is the workflow's JSON, kept as the
	// workflow wrote it, and nil where no wait was stored.
	CloseWait json.RawMessage
	// ClosedOnChecksAt is when the issue closed because the checks of its goal passed, nil for
	// every issue that closed otherwise or has not closed. A failed result on a closed issue
	// tells the controller only where it is set.
	ClosedOnChecksAt *time.Time
	// NextChange is the generation of the next change of the issue that is open: one that started
	// and has neither merged nor ended with no pull request. It is 0 while none is open.
	NextChange uint64
	// NextChangeFollows is the number of the merged pull request the issue's newest next change
	// started from: Merge's number at that start (workflow's StartNextChange), 0 where none
	// started. It tells the change's own pull request from the merge it follows: Merge moves to
	// the change's pull request when that merges, whichever phase the change stands in, and this
	// does not.
	NextChangeFollows int
	// BranchStartedGeneration is the newest generation of the issue whose start of the working
	// copy at the issue's branch has run (StartAt, runtime's StartAtBranch), 0 for none. Every
	// start of a phase worker on a next change names that branch until it stands at the issue's
	// generation (workflow's started). Only Store.MarkBranchStarted writes it, and only raises it,
	// and PutIssue keeps the stored value, as it does for claim_left: the start runs on the
	// claim's own lane, and every write site that records the issue holds a copy read before its
	// own fact, which would otherwise write the mark away or write an older one back.
	BranchStartedGeneration uint64
	// NextChanges counts the next changes the issue has started, over its whole life.
	NextChanges int
	// MergerCompletionOwed says that the merger's completion of the generation that merged has not
	// landed yet. A next change waits for it, or for the hour after the merge.
	MergerCompletionOwed bool
	// StandingToldAt is when the owning architect was last told of the terms that still hold the
	// close (the daily notice), nil for never.
	StandingToldAt *time.Time
	// Running is the issue's running steps (RunningStep), read with the issue from its run's plan
	// rows (pods.RunningColumn, read as RunningOf reads it), in task id order. It is read only:
	// PutIssue writes nothing of it, and the workflow reads it again on the issue in hand where it
	// moves the issue's task (moveTask), and where it sets or clears a hold for children whose
	// steps are read at another phase than the hold is from (workflow's arrive, StartHeldRetro).
	Running []RunningStep
	// ViewTask is the task of the issue's plan this copy of the issue is read for, "" for the
	// issue itself: a copy read for one task of a plan with rows, whatever its count of tasks,
	// stands where StandingOfTask puts it (the workflow's scopeStanding), which starts from that
	// task's phase and hold (TaskStanding) and keeps the issue's own standing in the cases
	// StandingOfTask lists. It has no column, and PutIssue refuses a copy that names one, which the
	// workflow writes as the issue, in the phase each of its tasks derives (workflow's putScope).
	ViewTask string
	// ObservedStepRole is the step role the issue's last write recorded (issues.observed_step_role:
	// the role of the step the issue's task stands at where the issue stands at step, held or not,
	// whatever state the task is in, as pods.StepRoleSQL reads it from the plan rows; empty at every
	// other phase). It is read only: PutIssue writes the column from the plan rows and nothing of
	// this field. It is the step role a state event compares (scanObservedIssue), so the state route
	// serves it (ObservationOf), and the route and the events answer with one value.
	ObservedStepRole claim.Role
	// ClaimLeft is why the newest claim release that judged the issue's Dispatch holder left that
	// holder's claim (ClaimRelease, which the outbox's releaseClaim runs), nil for none: a release
	// that took the claim, or that found none, clears it. Only Store.RecordClaimLeft writes it, and
	// PutIssue keeps the stored value, as it does for members_owed: the release runs on a lane of
	// its own, and every write site that records the issue holds a copy read before its own fact,
	// which would otherwise write the entry away or write an older one back.
	ClaimLeft *ClaimLeft
}

// Merge is one merge of an issue's work as the record keeps it: the pull request's number, the
// final head that was reviewed (Head), the merge commit (SHA), the base branch the pull request
// merged into, the repository the merge fact named, and GitHub's merged_at of that pull request.
// A field that was not read is empty, and no reader invents it: an older issue's snapshot that a
// door saved from a retained row can know its number and not its commit, its base or its time.
type Merge struct {
	Number   int
	Head     string
	SHA      string
	Base     string
	Repo     string
	MergedAt time.Time
}

// Merged says whether the snapshot records a merge at all: it names the pull request that merged.
func (m Merge) Merged() bool { return m.Number > 0 }

// Complete says whether the snapshot names every field the close's reads of a merge need: the pull
// request, its final head, which the read of a check at the merge head takes
// (CloseFacts.checkAtMergeHead), and the merge commit, the base and the repository, which the
// basis of a check on the merge's branch takes (CloseFacts.mergeBranchBasis). A snapshot that
// lacks one leaves those reads uncounted, so the close of its issue never comes. MergedAt is not
// among them: a merge whose time is unknown is still read at its commit.
func (m Merge) Complete() bool {
	return m.Number > 0 && m.Head != "" && m.SHA != "" && m.Base != "" && m.Repo != ""
}

// TreeRun is the tree's run of the issue's record: TreeGeneration as the record holds it, and on a
// record that names none, one built and not read back, the issue's own generation, which is what
// PutIssue's insert writes for it. Every reader of the tree's run reads it here, so a root built in
// a transaction reads the run the record will hold.
func (i Issue) TreeRun() uint64 {
	if i.TreeGeneration == 0 {
		return i.Generation
	}
	return i.TreeGeneration
}

// Readmission names a person's re-admission of an issue, a move of it back to todo: the issue, a
// tree's root or a child, and the sequence of that move in the issue's Dispatch event log
// (intake.DispatchIssue.Seq). Dispatch numbers each issue's events from 1 in the order it appends
// them, so each move names a re-admission of its own, newer than every earlier move of that issue —
// the second move back to todo of a held root that opens no generation among them (workflow's
// releaseHeldRoot) — and an event the daemon applies again names the same one. The starts the
// re-admission produces carry it (SuperviseRequest.Readmission), and each claim they reach takes it
// once, where it is newer than every re-admission of its issue the claim took, which starts the hour
// of the claim's failed launches over once for each re-admission (supervise.Claim.Readmissions).
// A start the re-admission leaves to a later fact keeps it on the wait
// that holds it (ChildrenWait.Readmission, HeldStart.Readmission, WaitedStart.Readmission).
type Readmission struct {
	Issue string `json:"issue"`
	Seq   int64  `json:"seq"`
}

// readmissionColumn is r as a wait's jsonb column holds it (issues.children_wait_readmission,
// plan_tasks.children_wait_readmission and plan_tasks.start_readmission), SQL null for none. The
// encoding of a string and an integer does not fail.
func readmissionColumn(r *Readmission) []byte {
	if r == nil {
		return nil
	}
	encoded, _ := json.Marshal(r)
	return encoded
}

// readmissionFrom is the re-admission a wait's jsonb column holds (readmissionColumn), nil for SQL
// null.
func readmissionFrom(raw []byte) (*Readmission, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var r Readmission
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("decode a re-admission %s: %w", raw, err)
	}
	return &r, nil
}

// Readmitted is the re-admission that opened the issue's generation (ReadmittedGeneration,
// ReadmittedSeq), nil for a generation no re-admission opened: an issue never re-admitted, one
// admitted for the first time, and one whose generation a next change or an adoption has raised
// since.
func (i Issue) Readmitted() *Readmission {
	if i.ReadmittedGeneration == 0 || i.ReadmittedGeneration != i.Generation {
		return nil
	}
	return &Readmission{Issue: i.Key, Seq: i.ReadmittedSeq}
}

// ArchitectGeneration is the generation the issue's architect runs on, and its design gate's
// rows with it: the tree's run (TreeRun) on a tree root, whose architect is the tree's, and the
// issue's own generation on a child, whose own architect runs on the child's run. A root's next
// change raises its Generation alone, so it ends no run of its tree's architect.
func (i Issue) ArchitectGeneration() uint64 {
	return claim.StartGeneration(claim.RoleArchitect, i.Key, i.Tree, i.Generation, i.TreeGeneration)
}

// GenerationOf is the generation of the issue that a supervise row of op for role serves, the one
// the outbox's fence holds the row to (internal/daemon's supervise): a start of the architect
// serves the architect's run (ArchitectGeneration), which a tree root's next change leaves, and
// every other row serves the issue's own generation. The rule for a start is claim.StartGeneration,
// which the store reads too; every writer of a start, the fence and every reader of a role's run
// (RunKey) read it, so they agree.
func (i Issue) GenerationOf(op SuperviseOp, role claim.Role) uint64 {
	if op == "start" {
		return claim.StartGeneration(role, i.Key, i.Tree, i.Generation, i.TreeGeneration)
	}
	return i.Generation
}

// ClaimLeftReason is why a claim release left the issue's Dispatch claim where it stands: one word
// for each arm of the release that leaves a claim on purpose. ClaimLeftReasons lists them all.
type ClaimLeftReason string

const (
	// ClaimLeftUnread is a claim Dispatch shows with no actor named for it.
	ClaimLeftUnread ClaimLeftReason = "unread"
	// ClaimLeftPerson is a claim a person holds.
	ClaimLeftPerson ClaimLeftReason = "person"
	// ClaimLeftDaemon is a claim the daemon's own session holds.
	ClaimLeftDaemon ClaimLeftReason = "daemon"
	// ClaimLeftController is a claim a session the project controller's claim recorded holds.
	ClaimLeftController ClaimLeftReason = "controller"
	// ClaimLeftOtherTree is a claim a session a claim of another tree recorded holds: that claim's
	// current session, or one it left behind.
	ClaimLeftOtherTree ClaimLeftReason = "other-tree"
	// ClaimLeftUnattributed is a claim whose holder's name no claim of the daemon's project holds
	// in claim_sessions (Store.SessionClaim finds none), so the daemon cannot attribute it.
	ClaimLeftUnattributed ClaimLeftReason = "unattributed"
	// ClaimLeftOperatorTree is a claim on an issue whose tree the operator holds.
	ClaimLeftOperatorTree ClaimLeftReason = "operator-tree"
	// ClaimLeftIssueRuns is a move's row that ran after the issue was in the workflow again.
	ClaimLeftIssueRuns ClaimLeftReason = "issue-runs"
	// ClaimLeftWorksNow is a left session's row that found a claim of the issue's tree naming that
	// session as its current session again.
	ClaimLeftWorksNow ClaimLeftReason = "works-now"
	// ClaimLeftHeldAnHour is a release Dispatch kept refusing (409 ISSUE_CLAIMED) for an hour.
	ClaimLeftHeldAnHour ClaimLeftReason = "held-an-hour"
	// ClaimLeftRefused is a read or a release Dispatch refused with an answer no retry repairs.
	ClaimLeftRefused ClaimLeftReason = "refused"
)

// ClaimLeftReasons is every ClaimLeftReason, in the order they are declared: the values the API's
// enumerated row of claimLeft.reason names, which its tests iterate.
func ClaimLeftReasons() []ClaimLeftReason {
	return []ClaimLeftReason{ClaimLeftUnread, ClaimLeftPerson, ClaimLeftDaemon, ClaimLeftController, ClaimLeftOtherTree,
		ClaimLeftUnattributed, ClaimLeftOperatorTree, ClaimLeftIssueRuns, ClaimLeftWorksNow, ClaimLeftHeldAnHour, ClaimLeftRefused}
}

// ClaimLeft is the entry Issue.ClaimLeft holds, as issues.claim_left stores it in JSON: the holder a
// claim release left the claim with, why, and when.
type ClaimLeft struct {
	// Holder is the holder Dispatch named (dispatch.Claim.Holder, "<kind>:<id>"), empty where it
	// named none: a claim with no actor (ClaimLeftUnread) and a read Dispatch refused
	// (ClaimLeftRefused).
	Holder string          `json:"holder,omitempty"`
	Reason ClaimLeftReason `json:"reason"`
	// At is the executor's clock when its row left the claim.
	At time.Time `json:"at"`
}

// SessionClaim is the claim claim_sessions holds a session's name for (kind session), read with
// that claim's row (Store.SessionClaim). Session tells whether the claim names that session now or
// left it behind.
type SessionClaim struct {
	Token string
	// Tree and Issue are "" for the project controller's claim, which stands on no issue.
	Tree  string
	Issue string
	Role  claim.Role
	// Session is the claim's current session (claims.session): the asked name when the claim names
	// it now, and another name, or "", when the claim left it behind.
	Session string
}

// Repository is the repository the record names (Repo) in the spelling the record keeps: what
// every repository-dependent action of the issue works and mints for its owner.
func (i Issue) Repository() (ghrepo.Repository, error) {
	return ghrepo.Parse("the repository of "+i.Key, i.Repo)
}

// Unfilled says whether the record holds no repository: one written before records carried their
// repository, which the daemon's backfill has not filled yet (Store.UnfilledIssues). Nothing
// corrects such a record onto the repository Dispatch resolves it to (workflow's
// ApplyRepositoryChange), and no preparation reads GitHub for it, because a correction is no fill.
// The backfill fills it (the daemon's fillRepositories), and makes the checks a correction makes
// none of: what names the repository the issue worked in, and the spelling its workspace was made
// under.
func (i Issue) Unfilled() bool { return i.Repo == "" }

// SeqKind is what the Dispatch sequence a fact carries stands for, which decides whether a record
// at that same sequence already holds what the fact says (Issue.Outdates).
type SeqKind uint8

const (
	// EventSeq is a live Dispatch event's own sequence: the event is the issue as Dispatch held it
	// when the issue's log reached that sequence.
	EventSeq SeqKind = iota
	// ReadSeq is the sequence a read of Dispatch carried, a listing's summary or an issue's
	// detail (dispatch.IssueSummary.LastSeq, dispatch.Issue.LastSeq): how far the issue's log had
	// run when Dispatch answered. The read is the issue as Dispatch held it at that answer, which
	// is at or after the sequence it carries.
	ReadSeq
)

// Outdates says whether the record already holds what Dispatch said of the issue in a fact of
// kind at sequence seq, or something newer, so the fact is older than the record and moves
// nothing of it. A seq of 0 is a fact nothing read a sequence for, which is never older.
//
// The two kinds part at the record's own sequence. An event the record applied left its
// sequence on the record, so an event at that sequence is that event delivered again, through a
// second door to it (a route's own status write and its echo, intake.OwnStatusWrite): the record
// outdates it. Acting on it again would undo what was written since without moving the
// sequence, such as a follow's correction of the repository after the project's default
// repository moved, which Dispatch sends no event of the issue for (Store.CorrectIssueRepository
// writes no sequence). A read at the record's own sequence says only that the issue's log has
// run no further: what Dispatch resolves the issue's repository to can move with no event of the
// issue (an ancestor's repository or the project's default, dispatch.IssueSummary.ResolvedRepo),
// so the read carries that resolution as of the read, and the record does not outdate it. A read
// is older only below the record's sequence, where the record took a later event since.
func (i Issue) Outdates(kind SeqKind, seq int64) bool {
	if seq == 0 {
		return false
	}
	if kind == EventSeq {
		return seq <= i.LastDispatchSeq
	}
	return seq < i.LastDispatchSeq
}

// Behind says whether Dispatch's log of the issue had run past the record's sequence where a fact
// carries seq: the fact shows at least one event the record has not applied. It asks where the
// record stands against the log, not whether the fact moves the record (Outdates). For every seq
// but 0 it is the opposite of Outdates as of an event; a seq of 0, a fact nothing read a sequence
// for, is neither ahead of the record nor older than it.
func (i Issue) Behind(seq int64) bool { return seq > i.LastDispatchSeq }

// RepositoryCorrection is what a correction of an issue's repository left on its record: the
// repository the record held before it (Before) and the moment the daemon applied it (At). The
// two are one value because neither says anything alone, so a record holds a correction or nil.
type RepositoryCorrection struct {
	Before string
	At     time.Time
}

// RepositoryChange is a repository Dispatch has named for an issue that the daemon has not
// applied to the record (Pending), and why it has not (Reason). The two are one value because a
// change waits with its reason or not at all.
type RepositoryChange struct {
	Pending string
	Reason  string
}

// Assignment is what one unit ran one experiment under: the arm drawn for it, the mode in force
// when it was drawn and the instant, and how the issue drawn is done where the arm says so (Plan),
// recorded once for that unit and never changed
// (Store.PutAssignments). It is the declared experiments' record, and the only one: the four
// issues.memory_* columns the single hard-coded experiment was kept in are written by nothing
// from this release on, are read by nothing this release's daemon runs but the back-fill of
// 20261111045636_experiment_assignments, and by the copy by hand an operator runs on a roll
// forward (docs/kubernetes.md), and Issue carries none of them. A project declares as many
// experiments as it likes (config.Project.ExperimentsDeclared), so each answer is a row named by
// its experiment rather than a column named after it.
//
// The unit the row belongs to is the issue it is keyed by, read as that issue's tree where Unit is
// `tree` — the key is then the tree's root — and as that issue alone where Unit is `issue`.
type Assignment struct {
	// Experiment is the name the project declares the experiment under (config.Experiment.Name).
	Experiment string
	// Unit is what the draw covered, a config.ExperimentUnit word: `tree` or `issue`. It is taken
	// as a string because internal/config imports this package itself (the design gate's steps are
	// record.DesignStep), so an import of config here would close a cycle.
	Unit string
	// Variant is the arm drawn (config.Variant.Name), "" for no variant: an experiment at mode
	// off, which gives every new unit no arm, and the answer a hand-over settles a child at for
	// an experiment the tree it left held no row for.
	Variant string
	// Mode is the experiment's mode when the draw was made (a config.ExperimentMode word), "" where
	// a hand-over settled the row and the old tree held none, so no draw was ever made under any
	// mode.
	Mode string
	// DrawnAt is when the draw was made, nil where a hand-over settled the row with no draw.
	DrawnAt *time.Time
	// Carried marks a row a hand-over wrote rather than a draw: the answer this unit took from the
	// tree it left, whether that answer was an arm or no arm at all (Store.CarryAssignments).
	Carried bool
	// Plan is how the issue drawn is done, a config.PlanGroup word taken as a string for the
	// reason Unit is: `owner` or `default`, the `plan` of the arm drawn, and "" where the arm
	// names none, the draw was made under mode off, a hand-over wrote the row, or the row was
	// drawn before the column existed. The loader refuses `owner-alone`, so no draw writes it. An
	// issue keeps it for its whole life, whatever the project's file says later
	// (internal/experiment's GroupOf reads it).
	Plan string
}

// DeclaredExperiment is one experiment a hand-over settles a child at: the name the project
// declares it under and the unit it covers, which together are the whole of what the settling
// write records (Store.CarryAssignments). A settled row carries no arm, no mode and no instant
// by construction, so there is no field here to pass one in.
type DeclaredExperiment struct {
	Experiment string
	Unit       string
}

// HandedOff is an issue whose implementer recorded its handoff, with the commit the handoff
// recorded (PhaseRow.HandoffCommit) and the task of the issue's plan whose implementer's step
// recorded it: "" for a run with no plan rows and for a plan of one task, whose implementer's row
// now is read (Store.HandedOffWithoutOpenOrMergedPullRequest).
type HandedOff struct {
	Issue  Issue
	Commit string
	Task   string
}

// RepoNote is what the daemon last said on a Dispatch issue about its repository: the resolved
// repository the issue showed then ("" for none) and the note posted, so an event that resolves the
// same way posts nothing again.
type RepoNote struct {
	Issue        string
	ResolvedRepo string
	Note         string
	PostedAt     time.Time
}

// Hold is a held issue's hold: the phase it left, why it is held when the hold has a reason, and
// when it began where the record holds that (Since). An issue whose phase is not held has none, so
// ending a hold (Issue.Hold = nil) ends its reason.
//
// Since is read from issue_holds, which each of the engine's four moves into held writes
// (workflow's holdBegan, Store.MarkHoldBegan): a failed claim's hold, the stop of a task, a
// parent's hold before its retro and the move of a task that leaves the issue held for another
// task's hold. PutIssue never writes it: a hold that began before the release that keeps the time,
// and one a test writes by hand, carries none.
type Hold struct {
	From   phase.Phase
	Reason HoldReason
	Since  *time.Time
}

// HoldReason is why a held issue is held.
type HoldReason string

// HoldEscalated is a hold its architect sent to the controller.
const HoldEscalated HoldReason = "escalated"

// HoldTaskStopped is a hold whose issue's owner stopped the task it ran (workflow's taskStopped):
// the task keeps its place and the reason it was stopped for (PlanTask.StoppedReason, StopTask).
// A later version of the plan that changes the task, or a person's todo on a root, ends the hold:
// a task whose work ran starts again at its first step, and a task stopped before its first step
// (TaskPlace.Started) waits for that step again, as a task never stopped does.
const HoldTaskStopped HoldReason = "task-stopped"

// HoldForChildren is a hold that stands in place of the retro of an issue whose task's last step
// is not the owner's acceptance, while one of the three holds on its acceptance holds it: an
// issue beneath it whose work has still to happen (WorkBeneath), a root that rests on its approval
// still in the workflow, or an open Dispatch child of it (workflow's acceptanceHeld,
// dispatch://INFRA-3320 R8). From is the phase the pass of the last step moved into, the place its
// task stands at (PlacedAt), and the issue stands at its retro on every line (StandsAt), which
// holds no slot: the retro starts once none of them holds it.
const HoldForChildren HoldReason = "children"

// TaskStanding is where an issue stands for one task alone, whose place's phase is at (PhaseAt)
// and whose state is state: at itself, and for a held task held from at for its hold's reason
// (reason, PlanTask.HoldReason), or for a stopped task held from at for its stop
// (HoldTaskStopped). It is the one reading of a task's own standing: the copy of an issue read for
// one task (Issue.ViewTask) starts from it, and stands where StandingOfTask puts it, which keeps
// the issue's own standing in the cases StandingOfTask lists; and the derivation of an issue's
// phase from its tasks ranks it (workflow's issuePhaseOfTasks).
func TaskStanding(at phase.Phase, state TaskState, reason HoldReason) (phase.Phase, *Hold) {
	switch state {
	case TaskHeld:
		return phase.Held, &Hold{From: at, Reason: reason}
	case TaskStopped:
		return phase.Held, &Hold{From: at, Reason: HoldTaskStopped}
	}
	return at, nil
}

// StandingOfTask is where the copy of issue read for task alone, a task of stored, the plan of
// issue's run, stands, task's place on line, the line of phases it walks (Line), deriving its
// phase (PhaseAt): the task's own phase and hold (TaskStanding), with four readings of the issue's
// own standing kept over it. It reads task's state (PlanTask.State), place (PlanTask.Place), hold
// reason (PlanTask.HoldReason) and held start (PlanTask.HeldStart), whether line holds the merge
// (phase.Merging), and of the other tasks of stored their state alone.
//   - A running task whose issue stands at that task's phase (issueStandsAt) stands where the
//     issue does: held, with the issue's hold, where the release before wrote a hold on the issue
//     alone beside its running task, which RunningOf reads as that step held; and in
//     awaiting_children where the issue waits there holding the start of that phase of that task
//     (heldStartOf), its task at the place of that start (workflow's awaitChildren). Where the
//     tasks hold starts of their own, a running task that holds none stands at its own place while
//     its issue waits on another task's start.
//   - A root that waits on a person before its first step stands in awaiting_person over the
//     admitted of a task at no act.
//   - A task waiting at no act while no other task of the plan has started stands where the issue
//     stands: plan rows written while the issue already stood in a step, before any move named a
//     place (the workflow reads such a task's place off that phase, Walk.PlaceOf). A task that
//     waits while another task has run, done among them, stands at admitted, so no step of it
//     stands before its start: no run of it is opened (workflow's OpenUncountedRuns) or ended
//     before its first step.
//   - A done task whose line holds the merge stands in verifying, with no hold, while its issue
//     stands in verifying. Line adds the retro and the merge only to the line of the task that
//     merges (plan.Line), so this case reads that task alone. Verifying is the wait of that task's
//     merge for its close (workflow's enterVerifying and derivedStanding). Its readers read the
//     copy of that task: the merger's completion owed in verifying (workflow's leftItsPhase, api's
//     handoffPosition) and a pull request opened from its branch after the merge (workflow's
//     pullRequestOpened).
//
// A held or stopped task stands in its own hold (TaskStanding), whatever the issue's. A left task
// stands in done. A done task stands in done too, except the done task whose line holds the merge
// while its issue stands in verifying. It is the one rule of where a task stands: the workflow's
// copy of an issue read for one task (workflow's scopeStanding) and the completion route's
// position of a task of a plan of several (api's handoffPosition) each read it.
func StandingOfTask(issue Issue, stored *StoredPlan, task PlanTask, line []phase.Phase) (phase.Phase, *Hold) {
	at, hold := TaskStanding(PhaseAt(line, task.Place, task.State), task.State, task.HoldReason)
	switch {
	case task.State == TaskRunning && issueStandsAt(issue, task, stored) == at:
		return issue.Phase, issue.Hold
	case at == phase.Admitted && issue.Phase == phase.AwaitingPerson:
		return issue.Phase, issue.Hold
	case task.State == TaskWaiting && task.Place.Kind == "" && !otherTaskStarted(stored, task.Task):
		return issue.Phase, issue.Hold
	case task.State == TaskDone && issue.Phase == phase.Verifying && slices.Contains(line, phase.Merging):
		return issue.Phase, nil
	}
	return at, hold
}

// HeldTask is a task of an issue's plan whose copy stands held (HeldTasks): its id, the phase its
// hold is from, the role of its step there (roleAt over the step at its place, the role a retry
// of it starts, which is never the architect's at admitted: no hold is from admitted), and
// whether it is stopped, whose hold its stop is.
type HeldTask struct {
	Task    string
	From    phase.Phase
	Role    claim.Role
	Stopped bool
}

// HeldTasks is each task of stored, the plan of issue's run, in task id order, whose copy stands
// held (StandingOfTask, on Line): a held task, a running task whose issue the release
// before held from its phase, and a stopped task. It is the one rule of which tasks an owner's
// decision on a hold is of (the workflow's heldScope) and of which held task a retry of a claim is
// of (api's heldTaskOfClaim). None where stored is nil.
func HeldTasks(issue Issue, stored *StoredPlan) []HeldTask {
	if stored == nil {
		return nil
	}
	merging, _ := stored.MergingTask()
	var held []HeldTask
	for _, task := range stored.Tasks {
		steps := stored.Steps[task.Task]
		at, hold := StandingOfTask(issue, stored, task, Line(steps, task.Task == merging))
		if at != phase.Held || hold == nil {
			continue
		}
		var stepRole claim.Role
		if task.Place.Kind == PlaceStep && task.Place.Position >= 1 && task.Place.Position <= len(steps) {
			stepRole = claim.Role(steps[task.Place.Position-1].Role)
		}
		held = append(held, HeldTask{Task: task.Task, From: hold.From, Role: roleAt(hold.From, stepRole), Stopped: task.State == TaskStopped})
	}
	return held
}

// issueStandsAt is the phase of the step issue stands at for task, of stored: where it is held,
// the phase the hold is from (StandsAt), and where it waits in awaiting_children, the phase of the
// start the wait holds of that task (heldStartOf), where the task stands (workflow's
// awaitChildren), "" for a task whose start it holds none of.
func issueStandsAt(issue Issue, task PlanTask, stored *StoredPlan) phase.Phase {
	if issue.Phase == phase.AwaitingChildren && issue.ChildrenWait != nil {
		return heldStartOf(issue, task, stored)
	}
	return StandsAt(issue)
}

// heldStartOf is the phase of the start that issue's wait on its children holds of task, of
// stored, the plan of issue's run: the task's own start (PlanTask.HeldStart), "" for a task that
// holds none, where the plan's tasks hold starts of their own (StoredPlan.HoldsStarts), which a
// parent of several tasks writes (workflow's waitsByTask); and the issue's start
// (ChildrenWait.Start) where none does, which is the wait of a plan of one task and a wait the
// release before wrote, read as before tasks held starts of their own. issue waits in
// awaiting_children.
func heldStartOf(issue Issue, task PlanTask, stored *StoredPlan) phase.Phase {
	if stored.HoldsStarts() {
		return task.HeldStart.Start
	}
	return issue.ChildrenWait.Start
}

// StartHeldByChildren says whether the start of task of stored, the plan of issue's run, at at is
// held by issue's wait on its open Dispatch children: issue waits in awaiting_children holding a
// wait (the gate issueStandsAt uses), and the phase of the start that wait holds of task
// (heldStartOf) is at. Where stored is non-nil, only a running task of stored holds a start, as
// StandingOfTask reads it; a task the plan does not hold, a task that is not running and the empty
// phase are never held. Where stored is nil, a run with no plan rows, ChildrenWait.Start is held.
func StartHeldByChildren(issue Issue, stored *StoredPlan, task string, at phase.Phase) bool {
	if issue.Phase != phase.AwaitingChildren || issue.ChildrenWait == nil || at == "" {
		return false
	}
	var row PlanTask
	if stored != nil {
		var ok bool
		row, ok = stored.TaskOf(task)
		if !ok || row.State != TaskRunning {
			return false
		}
	}
	return heldStartOf(issue, row, stored) == at
}

// otherTaskStarted says whether a task of stored other than task has left its wait: running,
// held, stopped, done or left.
func otherTaskStarted(stored *StoredPlan, task string) bool {
	return slices.ContainsFunc(stored.Tasks, func(row PlanTask) bool {
		return row.Task != task && row.State != TaskWaiting
	})
}

// Awaiting is what a root in awaiting_person waits on: an ask its architect opened on the root
// (Ask, the ask's id), or the closed design gate at a spec version (GateVersion) on the document
// it registered (Artifact); when a person answered it (AnsweredAt, nil until then), with what
// (AnsweredBy) and that act's own detail (AnsweredDetail: the ask acted on, who closed it, or the
// version and reason of the review); for an act of a document, a person's review or a newer
// version, that document (AnsweredDocument), written beside the detail by the same answer; and
// where on Dispatch the wait began (Since): the newest hand-back the architect made since it was
// last given work (Issue.DeclaredSeq). It is a snapshot of the wait's subject; what else is still
// with the person is the root's asks (RootAsk). A person's act Dispatch recorded at or before
// Since never answers the wait. An answered root stands in the line's returned part (Waiting) and
// resumes on the slot it holds.
//
// AnsweredDocument is nil for every other answer and for every answer an earlier release wrote,
// but a changes request one wrote before this release's migration (20261112215432_delivery_resume),
// which that migration gives the version it read from the detail and no document or step. An
// answer that records no document is read as of the document the wait records (Artifact) and the
// step of the row that holds it, and where that is none too, as of the step the resume speaks of;
// a review that records no version is asked as a sender that knows no version asks, at the version
// the gate holds approved (workflow.SupersedingApproval).
type Awaiting struct {
	Ask              string
	GateVersion      int
	Artifact         string
	AnsweredAt       *time.Time
	AnsweredBy       Answer
	AnsweredDetail   string
	AnsweredDocument *AnsweredDocument `json:",omitempty"`
	Since            EventMark
}

// AnsweredDocument is what the act that answered a root's wait was of, where that act is a
// person's review or a newer version of a document: the Dispatch artifact id of the document
// (Artifact), the step whose gate row held it at the answer (Step), and for a review the version
// it was of (Version: the version a changes request reviewed or an approval approved). The answer
// writes the three together (workflow's answerWait), so the resume asks whether that review is
// still the person's word (workflow.SupersedingApproval) of a number, never of the detail, which is
// display text, and of the gate of that step, and names that document, which under a deployment
// that gates more than one step need not be the step it speaks of, while a wait on a question
// records no document of its own. The step is recorded because the document need not stay on any
// row: a registration of another document on that step starts a fresh row in its place
// (workflow's answeredStep).
//
// Version is 0 for a newer version, which is no review, and for an approval the gates.design: off
// rule gave (workflow's leaveGateOff). Artifact and Step are "" for a changes request the migration
// gave its version alone, Artifact also where the wait the act answered names no document, and Step
// also where no row held the document at the answer.
type AnsweredDocument struct {
	Version  int        `json:",omitempty"`
	Artifact string     `json:",omitempty"`
	Step     DesignStep `json:",omitempty"`
}

// Answer is the act that answered a root's wait, which the task resuming its architect names.
type Answer string

const (
	// AnsweredByAsk is a person's answer, resolution or reply on the ask the root waits on.
	AnsweredByAsk Answer = "ask"
	// AnsweredByRetraction is Dispatch's settlement retracting the last ask of the root's wait still
	// with the person, whose ask block left the spec: no person can answer it any more.
	AnsweredByRetraction Answer = "retracted"
	// AnsweredByClosed is a close, by anyone who is not a person, of the last ask of the root's wait
	// still with the person: the question is gone, so nobody will answer it.
	AnsweredByClosed Answer = "closed"
	// AnsweredByReply is a person's act on another ask of the root.
	AnsweredByReply Answer = "reply"
	// AnsweredByTurn is a session handing the last question of the root's wait still with the person
	// to the agent's turn: a progress note leaves no question with the person, so the architect
	// looks again.
	AnsweredByTurn Answer = "turn"
	// AnsweredByApproval is the root's design gate standing open: a person's approval of the
	// root's spec, or a registration under gates.design: off, where nobody approved it. A wait on
	// a closed gate that gates.design: off answered (workflow's leaveGateOff) is recorded as this
	// too, since the API's answeredBy has no value of its own for it; its AnsweredDetail marks it,
	// so the resume never says a person approved the spec.
	AnsweredByApproval Answer = "approved"
	// AnsweredByChanges is a person's changes request on the root's spec, which the gate records
	// as told with its reason.
	AnsweredByChanges Answer = "changes_requested"
	// AnsweredByVersion is a spec version newer than the one waited on, which hands the approval
	// request back to the architect.
	AnsweredByVersion Answer = "version"
	// AnsweredByDecline is a person's decline to answer an ask of the root, the one the wait
	// names or any other: they closed the question with no answer, so nobody will answer it, and
	// the detail is that ask. The resume prints what Dispatch wrote for the asking agent and the
	// person's own note, kept on the ask's mirror row (RootAsk.Decline).
	AnsweredByDecline Answer = "declined"
)

// ChildrenWait is the phase start a parent held when it entered awaiting_children because a
// Dispatch child of it was still open (Issue.ChildrenWait), nil in every other phase: the two
// change together, as Hold and held do. Start is the phase whose start was held — planning,
// implementing, testing, reviewing or accepting; Task the task its transition wrote and Reason
// that transition's reason, which the return names (dispatch://INFRA-3320 R12); Since when the
// wait on the children began; and Children the children that held the wait. The daemon resumes
// the parent from this when no open child is left (workflow's ReturnFromChildren): a held
// planning or implementing starts that phase, and a held testing, reviewing or accepting starts
// the first step of the issue's walk after the implementer's where that step stands at or before
// it (ReturnStep), testing on today's line, and the held start itself where the walk holds no such
// step or the pull request merged during the wait.
// Each task the return starts names every child of Children that merged during the wait.
type ChildrenWait struct {
	Start  phase.Phase
	Task   string
	Reason string
	Since  time.Time
	// Children is the key of every Dispatch child that held the parent while it waited: the open
	// children the move into the wait named, and each child a later admission pass found open
	// under the waiting parent (dispatch://INFRA-3320 R12).
	Children []string
	// Readmission is the person's re-admission the held start would have named, which the start
	// the return writes names in its place (workflow's ReturnFromChildren, start), nil for none
	// (issues.children_wait_readmission): the start of a held root's held phase that a person's todo
	// released (workflow's releaseHeldRoot, retryPhase), and the start of a member a re-admitted
	// tree's first run brought back (StartPromotedWorker), each held for the open children. So the
	// return launches the claim without waiting out the hour of its failed launches, as the held
	// start would have.
	Readmission *Readmission
}

// HeldStart is the start of one task that the open Dispatch children of its issue hold, where the
// issue's plan holds several tasks (PlanTask.HeldStart, plan_tasks.children_wait_start,
// children_wait_task, children_wait_reason and children_wait_readmission): Start, Task, Reason and
// Readmission as ChildrenWait names them, of that one task. The task stands running at the place of
// Start through the wait. The issue keeps its one ChildrenWait beside them, which the move into
// awaiting_children writes from them in the same transaction (workflow's awaitChildren), and the
// return out of awaiting_children sends each task's own start to that task's agent and clears it
// (workflow's ReturnFromChildren). A plan of one task and a run with no plan rows keep their start
// on the issue alone. The zero HeldStart holds none.
type HeldStart struct {
	Start       phase.Phase
	Task        string
	Reason      string
	Readmission *Readmission
}

// Wait is the wait of the task whose start h is, for a return that sends it (workflow's
// ReturnFromChildren): h's start, task, reason and re-admission, with the moment the issue's wait
// began and the children it was on, which issue, the issue's own wait, keeps for every task of it.
func (h HeldStart) Wait(issue ChildrenWait) ChildrenWait {
	return ChildrenWait{Start: h.Start, Task: h.Task, Reason: h.Reason, Since: issue.Since, Children: issue.Children, Readmission: h.Readmission}
}

// ReturnsPastImplementing says whether a held start of held comes back, once no open child is
// left and the pull request has not merged (workflow's ReturnFromChildren, dispatch://INFRA-3320
// R12), as the first step of the issue's walk after the implementer's rather than as itself
// (ReturnStep): a held testing, reviewing or accepting does, since each round of them before the
// wait ran on a base without the children's merges, and a held planning or implementing comes
// back as that phase.
func ReturnsPastImplementing(held phase.Phase) bool {
	return held == phase.Testing || held == phase.Reviewing || held == phase.Accepting
}

// ReturnStep is the phase a held start of held comes back as once no open child is left and the
// pull request has not merged, steps being the phases of the steps of the issue's walk in their
// order: for a held testing, reviewing or accepting (ReturnsPastImplementing), the first step
// after the implementer's in the walk's own order, where that step stands at or before held —
// testing on today's line, reviewing on a walk of an implementer, a reviewer and the owner's
// acceptance, and reviewing for a held testing on a walk that puts the reviewer before the tester;
// and held itself where no step does: where steps hold no implementer's step or no step of held,
// or hold held before the implementer's. Any other held start comes back as itself.
func ReturnStep(steps []phase.Phase, held phase.Phase) phase.Phase {
	if !ReturnsPastImplementing(held) {
		return held
	}
	implementing, at := slices.Index(steps, phase.Implementing), slices.Index(steps, held)
	if implementing < 0 || at <= implementing {
		return held
	}
	return steps[implementing+1]
}

// ParkedDecision is a person's decision on a tree nobody in it could hear, which the daemon
// relayed to the controller (a parked-decision notice) or kept for a root that waits for its slot
// (RelayParkedDecision). It is kept under the issue it was decided on, never under a root, so the
// tree it is owed to is read from the record whenever a start or a catch-up names it: an issue
// that changes trees takes its decisions with it with nothing to move. It stands until the one
// start task or catch-up that claimed it (ClaimedBy, the outbox row whose payload names it:
// workflow.Engine.ParkedDecisionTask names only rows nothing counting claims or holds) has told
// an architect of its issue's tree, and is deleted then — by that catch-up's publish
// (Store.ForgetKeptDecisions) or by the confirmation of the delivery that holds it (HeldBy). A
// claiming row that reached no architect hands it over instead (workflow.Engine.HandOverKept): it goes
// back to KEPT, and a fresh catch-up names it at once while its tree has an architect to tell, so
// a release never leaves it kept with nobody to name it again. A design decision that is no
// longer the person's word is deleted unnamed, by the task that asks it or by the clear of a
// generation, before it deletes the gate that records what took its place
// (workflow.ForgetSuperseded, the one forget, which Store.ClearGeneration is handed): nothing of
// it is left to tell.
type ParkedDecision struct {
	// Issue is where in Dispatch the decision was made: the issue of the ask, comment or spec it
	// was made on. It is the row's key with Ref, and what says whose debt the row is: the
	// architect of the tree this issue stands in now owes the person the answer, whatever tree it
	// stood in when the decision was made. It is empty for no row the daemon writes, since every
	// path that keeps one knows where it was made (RelayParkedDecision).
	Issue    string
	Ref      string
	Decision DecisionKind
	Actor    string
	// At and Seq place the decision: for a spec decision, where Dispatch recorded the person's
	// review (the notice's Review: Dispatch's time of it and its event's sequence, Seq 0 when
	// Dispatch gave none), so it is judged against the gate's approval mark by Dispatch's own order
	// (workflow.SupersedingApproval); the daemon's clock at keep time only where the notice carried
	// no time of the review. For an answer, resolution or reply on an ask, the daemon's clock at
	// keep time and no sequence: those are never judged against a gate. At is also the row's
	// identity with Ref (DecisionMark).
	At  time.Time
	Seq int64
	// Artifact is the Dispatch artifact id of the document a spec decision's review is of (the
	// notice's Artifact, which its relay to the controller carries too), so the kept decision is
	// asked of that document as its relay is (workflow.SupersedingApproval): a step's gate can
	// move to another document while Ref stays the step's, and the approval of that document
	// answers no review of this one. It is "" for an answer, resolution or reply on an ask, for a
	// notice that carried none, and for a row kept before the column was added, and such a
	// decision is asked of whichever document the gate holds (workflow's keptSuperseded).
	Artifact string
	// Version is the version of that document the review is of (the notice's Version, which its
	// relay carries too), so the kept decision is asked at the version the person reviewed as its
	// relay is (workflow.SupersedingApproval): an approval of a later version is the person's word
	// in the review's place, whichever of the two Dispatch marked first. It is 0 for an answer,
	// resolution or reply on an ask, for a notice that carried none, and for a row kept before the
	// column was added, and such a decision is asked at the version its gate holds approved.
	Version int
	// ClaimedBy is the outbox row claiming it, 0 when no row does; HeldBy is the claim and the
	// delivery id of the queued start task holding it, the zero value when none does.
	ClaimedBy int64
	HeldBy    DeliveryHold
}

// Mark is the mark a task names d by (DecisionMark): the row's identity, what the task says of
// it, and Dispatch's sequence of its review, the document reviewed and its version, which a send
// asks the gate with.
func (d ParkedDecision) Mark() DecisionMark {
	return DecisionMark{Ref: d.Ref, At: d.At, Issue: d.Issue, Decision: d.Decision, Actor: d.Actor, Seq: d.Seq,
		Artifact: d.Artifact, Version: d.Version}
}

// DeliveryHold is the claim token and delivery id of a start's task queued on an architect's
// claim, which holds what that task names until that delivery is confirmed (the rows are told),
// retired (the hold is cleared and the rows are KEPT again) or taken back under a new id (the
// hold moves to it). The zero value is no hold.
type DeliveryHold struct {
	Claim    string
	Delivery string
}

// AwaitingPerson says whether the issue is a root waiting on a person (phase awaiting_person).
func (i Issue) AwaitingPerson() bool { return i.Phase == phase.AwaitingPerson && i.Awaiting != nil }

// Answered says whether the issue is a root a person's answer released from awaiting_person, which
// waits in the line for the resume of its architect, on the row it held through the wait
// (KeepsSlot).
func (i Issue) Answered() bool { return i.AwaitingPerson() && i.Awaiting.AnsweredAt != nil }

// RunningStep is one running step of an issue (Issue.Running): the step at the place of one
// running task of its run whose start was delivered, so that it waits for nothing
// (PlanTask.StepWait), while the issue stands at a step (standsAtStep). A step whose start waits
// for its agent is no running step: the task is running and stands at that step, nothing of the
// step has started, and no reader that gives work reaches it.
//
// Task and Place are the task and where it stands. Phase is the phase of that place: at a step the
// phase its role runs as (plan.RunsAs, as the walk's line reads it, plan.Line), retro at the
// retro and merging at the merge. Role is the role that works the place: at a step the worker of
// the phase its role runs as (phase.RoleFor of that phase: the architect at the owner's
// acceptance), or the role itself where it runs as step, a role the deployment defines; the
// implementer at a retro and the merger at a merge. Whether a step is held is its issue's hold
// (Issue.Hold), which holds each step the issue runs, or its own task's: Held says the step's task
// is held (TaskHeld, the row's pods.RunningRow.Held), which holds that step alone.
//
// A step has two names of the agent that works it, which PlaceAgents gives from one plan step, so
// the two never name two steps. Agent is the plan's name of that agent (PlaceAgent), under which a
// keyed agent is one agent across the tasks of its key. RunsAsAgent is the name of the agent whose
// claim runs the step (PlanStep.RunsAsAgent, the name PlaceClaim's token ends in): a keyed agent that
// works a step of another role runs it on that role's own claim. The rule of the two names, stated
// here once, which each reader's doc points to: a read that goes from a claim to its step reads
// RunsAsAgent, through StepOfClaimAgent, since a claim is a session — the completion's task
// (workflow's completionScope, api's completingTask), a move back's (workflow's backwardScope,
// api's taskOfAgent), a failure's and a restart's (workflow's scopeOfRole), a retry's held task
// (api's heldTaskOfClaim), a merge forward's (workflow's agentTask) and a start's branch
// (workflow's nameStartBranch); a read that asks whether an agent is busy or waits for it
// reads Agent — workflow's waitForAgent, agentBusyIn and handOn, and the agent waiters
// (Store.AgentWaiters). The design news is kept under RunsAsAgent too (DesignTold.Agent), so it
// follows the claim and its session: the holder of an agent's news (PhaseHolder,
// NewsClaims.HoldsRecord), the records OwedNews weighs (newsRecords), the opening a gate's move
// settles (workflow's tellGateMoved and acceptingStepAgent) and the record a start writes
// (workflow's baselineTold, through agentOf) read it.
//
// A parent held for its children (HeldForChildren) reads the step of a task that stands at its
// merge as the step of its retro, where such a parent stands on every line (StandsAt, RunningOf):
// Place is the retro's, Phase retro, Role the implementer and Agent the retro's. Where its task
// stands is the plan rows' to say, and PlacedAt's.
//
// register_plan's answer names where each running task of a plan stands from it too
// (StoredPlan.Running), which fills Task, Place and Role, what that answer names, and leaves the
// rest zero: the plan is read there with no issue, before the issue's first step may have run.
type RunningStep struct {
	Task        string
	Place       TaskPlace
	Role        claim.Role
	Phase       phase.Phase
	Agent       claim.Agent
	RunsAsAgent claim.Agent
	Held        bool
}

// RunningOf is the running steps of issue (Issue.Running) from the read of its run's plan rows
// (pods.RunningColumn, pods.DecodeRunning): none where the issue stands at no step
// (standsAtStep: at admitted, awaiting_person, awaiting_children, verifying and done, whatever
// place its task keeps); where planned, one for each of rows, in their order, which is the tasks'
// id order, and which hold no step that waits for its agent (PlanTask.StepWait); and where the run
// has no plan rows, the one step of the task default it walks on today's line (plan.DefaultTask,
// phase.Order), at the phase it stands at (StandsAt: the phase its task's place derives, which is
// the phase its hold is from while it is held) and that phase's place on the line (PlaceOn), with
// the role of that phase. A step of plan rows is Held while its own task is held (TaskHeld): a held
// task stands at its place as the running task of a held issue does, so its step reads as that
// step read.
//
// A parent held for its children (HeldForChildren) stands at its retro on every line (StandsAt),
// whatever its hold is from, and its running steps are read there: the row of a task that stands
// at its merge, where the line of the retro beside the merge holds such a parent, is read as the
// row of its retro, where a run whose row of run_retros holds retro_beside_merge false holds it.
// That is the retro's place, the phase retro, the implementer, and the agent of the task's last
// step of the type implementation, which a merge row carries for this (pods.RunningRow). With no
// plan rows the one step is the retro's of today's line. It is the one place that reading is
// made, as StandsAt is for the phase, so each reader of a running step (RunningAt, RunsAt,
// RolesAt, WorkerAt, StepOfClaimAgent, WorkingRoles and the workflow's) answers for such a parent as
// it does on that line, with no case of its own. A read that holds no hold reason (IssueStanding)
// reads the merge row as it stands, and takes no open step from a held issue. A reader of the
// task's own place reads the plan rows (StoredPlan.Running, Store.StoppedStep) or PlacedAt.
func RunningOf(issue Issue, planned bool, rows []pods.RunningRow) []RunningStep {
	if !standsAtStep(PlacedAt(issue)) {
		return nil
	}
	if !planned {
		at := StandsAt(issue)
		role := phase.RoleFor(at)
		if role == "" {
			return nil
		}
		place, _ := PlaceOn(phase.Order, at)
		agent, claimAgent := PlaceAgents(PlanStep{}, false, at)
		return []RunningStep{{Task: plan.DefaultTask, Place: place, Role: role, Phase: at, Agent: agent, RunsAsAgent: claimAgent}}
	}
	beforeRetro := HeldForChildren(issue)
	var steps []RunningStep
	for _, row := range rows {
		if beforeRetro && row.Kind == PlaceMerge {
			row.Kind = PlaceRetro
		}
		step := stepOfRow(row)
		step.Held = row.Held
		steps = append(steps, step)
	}
	return steps
}

// standsAtStep says whether an issue whose task's place derives p (PlacedAt) stands at a step of
// its task, and so has running steps: p is one of stepPhases.
func standsAtStep(p phase.Phase) bool {
	return slices.Contains(stepPhases, p)
}

// stepPhases is every phase in which an issue whose task's place derives it (PlacedAt) stands at a
// step of its task (standsAtStep): a step phase of today's line, its retro or its merge
// (phase.Order), and a step of a role the deployment defines (phase.Step). An issue at admitted
// has not started its task, one at awaiting_person or awaiting_children waits with no step of its
// own under way, one at verifying waits for its close after its merge, a phase no role works
// (phase.RoleFor), and one at done has left its task. The one statement that cannot call
// standsAtStep, the start's list of the tasks handed off with no pull request (handedOffTasksSQL),
// reads this same list written into its text (issueStandsAtStepSQL), so the two cannot drift.
var stepPhases = append([]phase.Phase{phase.Step}, phase.Order...)

// stepOfRow is the step one row of the read of an issue's plan rows works (pods.RunningRow): its
// task and place, the phase and the role of that place and the two names of the agent that works
// it (PlaceAgents), as RunningStep says. A merge is the merger's own, so the plan step its row
// carries, the one that runs the task's retro, names no agent of it. It is the one reading of a
// row: the running steps (RunningOf), the step a stop ended (Postgres.StoppedStep) and the steps
// that wait for their agent (Postgres.AgentWaiters) each read it.
func stepOfRow(row pods.RunningRow) RunningStep {
	step := RunningStep{Task: row.Task, Place: TaskPlace{Kind: row.Kind, Position: row.Position}}
	switch row.Kind {
	case PlaceRetro:
		step.Phase = phase.Retro
	case PlaceMerge:
		step.Phase = phase.Merging
	default:
		step.Phase = plan.RunsAs(row.Role)
	}
	step.Role = roleAt(step.Phase, claim.Role(row.Role))
	step.Agent, step.RunsAsAgent = PlaceAgents(PlanStep{Task: row.Task, Position: row.At, Role: row.Role, AgentKey: row.Key, Agent: claim.Agent(row.Agent)},
		row.Role != "" && row.Kind != PlaceMerge, step.Phase)
	return step
}

// PlaceAgent is the plan's name of the agent that works a place of a task whose phase is at, as
// RunningStep.Agent names it: where a plan step works the place (planned), that step's agent
// (PlanStep.AgentName, "" for a step of the key owner, whose agent has no name on the issue); and
// otherwise — the merge, a retro no step of the type implementation runs, every place of a run
// with no plan rows — the name of the role of at (phase.RoleFor), as the role's own claim token
// names it.
func PlaceAgent(step PlanStep, planned bool, at phase.Phase) claim.Agent {
	if planned {
		return step.AgentName()
	}
	return claim.Agent(phase.RoleFor(at))
}

// PlaceAgents is the two names of the agent that works a place of a task whose phase is at, read
// from the one plan step step (planned says one works the place), so the two name one step's agent
// (RunningStep): agent is the plan's name of it (PlaceAgent), and claimAgent the name of the agent
// whose claim runs the place, under which the record of what that agent took of the design is kept
// (DesignTold.Agent). For a planned step that is not the key owner's claimAgent is the name
// RunsAsAgent gives the step; "" for a planned step of the key owner, so its record is the issue's
// own, which runs on the claim of the issue's own architect (OwnerClaim). The claim a planned
// step's worker runs on is built from claimAgent (PlaceClaim), so the claim and the record never
// drift. Every place no plan step works gives both names the role of at, as PlaceAgent names it,
// the accepting place among them, where that role is the architect (OwnerClaim).
func PlaceAgents(step PlanStep, planned bool, at phase.Phase) (agent, claimAgent claim.Agent) {
	agent = PlaceAgent(step, planned, at)
	switch {
	case !planned:
		return agent, agent
	case step.PlanAgent().Owner():
		return agent, ""
	}
	return agent, step.RunsAsAgent()
}

// IssueStanding is the issue key as a read of its pod gives it (pods.StepStanding):
// standing where s says, with its running steps read from s's plan rows (pods.RunningColumn) by
// the rule of the issue's own read (RunningOf). It holds nothing else of the issue, which such a
// read does not carry: with no hold reason, a parent held for its children reads its merge row as
// the merger's, where the issue's own read gives it its retro.
func IssueStanding(key string, s pods.StepStanding) Issue {
	issue := Issue{Key: key, Phase: s.Phase}
	if s.HeldFrom != "" {
		issue.Hold = &Hold{From: s.HeldFrom}
	}
	issue.Running = RunningOf(issue, s.Planned, s.Running)
	return issue
}

// RunningAt is each running step of the issue at p (RunningStep.Phase), in task id order: none
// where no step runs at p. A held step is among them, at the phase the issue stands at (StandsAt):
// the phase its place derives, which is the phase the issue's hold is from, and the retro for a
// parent held for its children (RunningOf).
func (i Issue) RunningAt(p phase.Phase) []RunningStep {
	var at []RunningStep
	for _, step := range i.Running {
		if step.Phase == p {
			at = append(at, step)
		}
	}
	return at
}

// RunsAt says whether a running step of role runs at p (RunningAt), with no slice built.
func (i Issue) RunsAt(p phase.Phase, role claim.Role) bool {
	for _, step := range i.Running {
		if step.Phase == p && step.Role == role {
			return true
		}
	}
	return false
}

// RolesAt is the role of each running step of the issue at p (RunningAt), in task id order, each
// role once: none where no step runs at p.
func (i Issue) RolesAt(p phase.Phase) []claim.Role {
	var roles []claim.Role
	for _, step := range i.Running {
		if step.Phase == p && !slices.Contains(roles, step.Role) {
			roles = append(roles, step.Role)
		}
	}
	return roles
}

// WorkerAt is the role that works the issue at p: the role of its first running step there
// (RunningAt, in task id order), held or not, and phase.RoleFor's role of p where no step runs
// there. Outside step that is phase.RoleFor's role of p either way, since a running step at any
// other phase is that phase's role's (RunningStep.Role), and at step it is the role of the step
// the plan names, or none.
func (i Issue) WorkerAt(p phase.Phase) claim.Role {
	for _, step := range i.Running {
		if step.Phase == p {
			return step.Role
		}
	}
	return phase.RoleFor(p)
}

// roleAt is the one rule for the role that works a task's place standing in the phase p, where
// stepRole is the role the plan names for the step at that place: stepRole at phase.Step, where
// every role the deployment defines runs, so the phase alone names none, and phase.RoleFor(p) at
// every other phase. stepOfRow reads it with the role of the row's step, for an issue's running
// steps (RunningStep.Role), and StoredPlan.Running with the role StepRoleAt reads at the running
// task's place, so the two name one role.
func roleAt(p phase.Phase, stepRole claim.Role) claim.Role {
	if p == phase.Step {
		return stepRole
	}
	return phase.RoleFor(p)
}

// StepOfClaimAgent is the running step whose claim ends in agent, by the name of the claim that
// runs each step (RunningStep.RunsAsAgent), false where none does: the read every reader that goes
// from a claim to its step takes, by the rule RunningStep states. No claim's agent is named "", so
// none is its step: a step of the key owner runs on the issue's own architect's claim. The first
// match is the step because at most one running step runs on a claim at a time, which holds while
// a plan holds one task (plan.Supported refuses a plan of more than one), so a change that lets two
// steps run on one claim must change this read too.
func (i Issue) StepOfClaimAgent(agent claim.Agent) (RunningStep, bool) {
	if agent == "" {
		return RunningStep{}, false
	}
	for _, step := range i.Running {
		if step.RunsAsAgent == agent {
			return step, true
		}
	}
	return RunningStep{}, false
}

// StepIsOf says whether the step the issue stands at is role's to report on, where the phase alone
// cannot say: at phase.Step, every role the deployment defines runs as the one phase, so only the
// role of a running step there (RunsAt) works it, and a report of another such role is of a step no
// task stands at. At every other phase it answers true, and the caller's own comparison of the
// phase decides there. It reads Issue.Phase, not StandsAt, so an issue held from step answers true
// for every role.
func (i Issue) StepIsOf(role claim.Role) bool {
	return i.Phase != phase.Step || i.RunsAt(phase.Step, role)
}

// TakesWork says whether step, a running step of the issue, takes work: no step does while the
// issue is held, whose hold holds each step it runs, and of the others each one that is not held
// by its own task (RunningStep.Held) and whose role is not the architect does, since the
// architect's steps (the owner's acceptance) are its own turn rather than a worker's.
func (i Issue) TakesWork(step RunningStep) bool {
	return i.Hold == nil && !step.Held && step.Role != claim.RoleArchitect
}

// FirstOpenStep is the first of the issue's steps that take work (TakesWork), in task id order,
// and false where none does, with no slice built.
func (i Issue) FirstOpenStep() (RunningStep, bool) {
	for _, step := range i.Running {
		if i.TakesWork(step) {
			return step, true
		}
	}
	return RunningStep{}, false
}

// EventMark places a Dispatch event in its issue's event log: its sequence on the issue (Seq) and
// Dispatch's time of it (At), each zero when unknown. Dispatch appends an issue's events under the
// issue's row lock, so their sequence is the order they commit in. The time is the start of the
// transaction that wrote the event, so an event can carry a time before that of an event that
// committed ahead of it: only the sequence orders two events for certain.
type EventMark struct {
	Seq int64
	At  time.Time
}

// After says whether m comes after start: by sequence when both carry one, otherwise by time when
// both carry one, strictly, so an event at start's own time is not after it. An m with no sequence
// against a start with one is ordered by their times when both carry a time: such an m comes from a
// read of a Dispatch that does not give the sequence (one older than its migration 0118, which a
// daemon deployed first, a rolling update or a Dispatch rollback can meet), even for a review whose
// row has one, so the times are what orders the two, as before Dispatch kept the sequence. That
// fallback is as blind as it was then: to two transactions that began at one instant, and to one
// that began before the other and committed after it. A start with a sequence and no time is a
// registration's read (its Since), which has no time of its own to compare with, so an m without a
// sequence is never after it. When neither is known on both sides, which comes first cannot be
// told, and m counts as after start, as it did before marks were recorded.
func (m EventMark) After(start EventMark) bool {
	switch {
	case m.Seq > 0 && start.Seq > 0:
		return m.Seq > start.Seq
	case !m.At.IsZero() && !start.At.IsZero():
		return m.At.After(start.At)
	case start.Seq > 0:
		return false
	}
	return true
}

// Same says whether m and other can mark the same event: equal sequences when both carry one,
// otherwise equal times when both carry one, otherwise true. A review that a read of Dispatch shows
// with no sequence (one Dispatch recorded before it kept the sequence, or a Dispatch that predates
// it) is still recognised by its time as the one its live event carried.
func (m EventMark) Same(other EventMark) bool {
	switch {
	case m.Seq > 0 && other.Seq > 0:
		return m.Seq == other.Seq
	case !m.At.IsZero() && !other.At.IsZero():
		return m.At.Equal(other.At)
	}
	return true
}

// Merged is m with each part it lacks taken from other. Two reads of one review (Same), one of
// which gave less of its mark, are kept as the fuller one, so a sequence the daemon once knew of a
// review is never lost to a read that did not give it.
func (m EventMark) Merged(other EventMark) EventMark {
	if m.Seq == 0 {
		m.Seq = other.Seq
	}
	if m.At.IsZero() {
		m.At = other.At
	}
	return m
}

// ID is the mark as one number for a fact's event id: the sequence, else the time in Unix
// nanoseconds, else 0.
func (m EventMark) ID() int64 {
	switch {
	case m.Seq > 0:
		return m.Seq
	case !m.At.IsZero():
		return m.At.UnixNano()
	}
	return 0
}

// PhaseRow is the durable part of a role's work on one place of an issue's task — a step, the
// retro or the merge (StepTask, StepPlace) — or on the issue where it has no plan rows; live claim
// facts are joined for state.
type PhaseRow struct {
	Issue string
	Role  claim.Role
	Claim claim.Token
	// HandoffCommit is the commit the role's completion of its current phase reported: for the
	// planner, the implementer's implementing round, the tester and the reviewer the head their
	// handoff record names, the commit their work was done against, which they report beside that
	// record and which the implementer's plugin holds to be its pushed @- on
	// legion/<issue>@origin; and the commit retro and merging stand on.
	HandoffCommit string
	// Pass counts the moves the issue has made back to an earlier step of its task (by the task's
	// order, workflow's Walk.MovesBack), each of which runs the task's steps again from the step it
	// went back to. It tells one pass through a phase from the last, which is what the handoff
	// completion key is built on (internal/api's handoffPosition), and so it is never reset while
	// the record of the work stands: a completion at a commit an earlier pass already reported has
	// to be a fact of its own.
	Pass int
	// HandoffRecord and HandoffVersion are the Dispatch handoff record the role's completion of its
	// current phase named, for a phase with a handoff (phase.Handoff), and that record's version
	// among its phase's records: the next worker reads that version with `dispatch handoff-read
	// --version <n>`, as its task's Handoff line says. Empty and zero for a phase that writes none.
	HandoffRecord  string
	HandoffVersion int
	// Rounds is how many review rounds the issue has had while this role held it, counted on the
	// implementer's row alone (workflow's recordRound): a review that requested changes ends one,
	// and nothing else opens one — a tester's fail and a worker's backward move each raise Pass
	// and leave this count where it stands. What review_round_cap bounds is Rounds less
	// ConflictRounds.
	Rounds int
	// ConflictRounds counts the review rounds with an open, unwithdrawn merge-forward request
	// at the current head. The cap compares Rounds - ConflictRounds with its limit.
	ConflictRounds int
	// BackwardMoves is how many times the issue moved back by each kind of move, keyed
	// "<from>-<to>" as phase.MovePairs() writes the pairs: "testing-implementing",
	// "reviewing-implementing", "merging-implementing" and the rest. It is counted on the
	// implementer's row alone, beside Pass and in the same place (workflow's recordPass), and the
	// two count the same moves to different ends: Pass rises on every move back, because a phase
	// completion's idempotency key is built from it (api's handoffPosition), while this
	// map says what kind each move was, which is what a hook reads. A move with an open,
	// unwithdrawn merge request raises Pass but counts under no pair and fires no hook.
	// The map starts empty when the migration lands and is never filled in from the past, so an
	// issue already in flight reads counts that add up to less than its Pass.
	BackwardMoves map[string]int
	// CapTold is the review_round_cap value this row last posted the cap's message and its
	// pr-blocked notice for, 0 for a row that has posted none. It is what makes that telling go
	// once for each value of the cap rather than on every round after the first that reaches it:
	// the round that tells writes the cap it read here, and a later round compares the two.
	// A new generation clears it (Store.ClearGeneration), so a tree sent back to the start
	// tells again from its own first crossing.
	CapTold int
	Verdict string
	// Summary is what the role reported with its completion, which the architect is told when the
	// phase ends.
	Summary string
	// LastHandoff is the handoff record the role last named for a file-backed phase (a commit, on a
	// row a daemon before the records last wrote, which no record id equals). Unlike HandoffRecord
	// it survives the next phase's start, so a completion naming it again is known to carry no
	// handoff written since.
	LastHandoff string
	// Decision is the review round's decision, on the reviewer's row: the newest review the
	// reviewer's own review-App session (told from any other review-App session's by its Legion
	// footer) or an account with write access to the repository submitted for the round that carried
	// one (workflow's DecidesRound), kept until the round ends, since the reviewer's completion can
	// come after the review it posted. Nil until a review decides.
	Decision *ReviewDecision
	// ReviewedHead is the commit the daemon last recorded as read by the reviewer's own deciding
	// review of the entry that stood: the head named in the Legion footer of a review that
	// approved or requested changes, submitted as the review App from the session the claims
	// record holds for the claim the daemon starts the reviewer under (workflow's review,
	// byReviewer and reviewersClaim), in the first round as in every later one. Only the
	// reviewer's row holds it. A person's review does not move it, since the reviewer did not read
	// that commit; neither does another review-App session's review or a review that decides
	// nothing, and while the reviewer's claim records no session no review-App review decides the
	// round or moves it (workflow's RefusedWhileNoSession). Unlike Decision it outlives its round:
	// no entry into a phase clears it (workflow's clearHandoff, whose list of fields does not hold
	// it), so the task of the reviewer's next round names it (workflow's namingTheReviewRound) and
	// the reviewer reads the difference from it to the head. Only a review of the entry that stands
	// moves it: the row holds the task of an entry (EntryTask), and the review's footer names that
	// entry (Entry, intake.PullRequestReview.LegionEntry). No time is compared. A review that names
	// no entry, or another one, decides its round and leaves the commit where it stands, so the
	// next round reads more: from an older commit, or the whole change. A new generation clears it
	// (Store.ClearGeneration), and the clear empties the entry's task until the next start raises
	// an entry, so the first review of a re-admitted root, of a child run again and of an adopted
	// member reads the whole change, and a review of an entry before the clear moves nothing,
	// however late it is applied; a carried hand-over keeps its rows, and the commit with them.
	// Empty until such a review, and on every row the release before the column wrote.
	ReviewedHead string
	// CompletedAt is when the workflow applied the role's completion of its current phase, zero until
	// then. The reviewer's orders the reviews its round receives against the completion (workflow's
	// reviewersAnswer and answerSkew), and is read only for a completed round (Completed). It can
	// be stale: a daemon older than migration 0026 writes a completion without it, and
	// Store.ClearGeneration resets the row without it. Behind a completion an old daemon wrote,
	// a stale time at worst makes a review read as the reviewer's answer: one extra review-stuck
	// notice.
	CompletedAt time.Time
	// Entry is the number of the phase entry this role's row is on: a transition's start of the
	// phase the issue has moved into, the start of a mid-phase worker a re-admitted tree's first run
	// brings back, and a root architect's start of work it was not on raise it by one and
	// write the three fields below beside it, in their own transaction (workflow's start,
	// StartPromotedWorker, StartArchitect and ResumeAwaitedRoot). It is the finer of the
	// two numbers a completion is held to: the issue's generation is the same for every entry of
	// one run, where the entry is new at each one, which is what tells one testing phase from the
	// testing phase after a move back (intake.EntryFence). A start that hands
	// the role no work it was not already on leaves it where it stands — the send of this entry's
	// own work to a claim behind it, the held phase's retry, and every start of no entry
	// (SuperviseRequest.Entry, which lists them) — and unlike HandoffCommit it is never reset:
	// Store.ClearGeneration leaves the entry and clears the task below. Zero on a row no
	// entry has been raised on: a role the issue's phases have not reached, and every row of a
	// daemon upgraded in place that the upgrade found with no work handed out, which the
	// completion route reads as nothing to compare. The reviewer's row has a second reader: each
	// task the reviewer is given in reviewing ends naming this number (reviewround.EntryLabel),
	// its review's footer names it back, and only a review that names the number the row holds
	// moves ReviewedHead. Because the number is never reset and each entry raises it, a review
	// of an earlier entry can never name the entry that stands.
	Entry int64
	// EntryTask is the work of that entry, the task text the role is told, written beside the
	// number in the same transaction. It is what makes the work a durable fact of the record
	// rather than of the one outbox row that carried it: a claim behind the entry is sent this
	// task again, however that row ended, except where a resume raised the entry, whose work is
	// rendered again at its send from the wait it answered (EntryAwaiting). Empty on a row no
	// entry has been raised on, and on one a new generation reset (Store.ClearGeneration),
	// whose re-admitted tree's promotion writes the task again. A retry of the entry leaves it as
	// it stands and writes its own task beside it (Given).
	//
	// The resume writes the text it rendered here all the same, though this release never sends
	// it for an entry that holds a wait: its one reader is a rollback to the release before this
	// change's entry, 20261125181104. The rollback block in docs/kubernetes.md (contract entry
	// 20261125181104) marks each entry that holds a wait (phases.entry_verbatim), and that release
	// sends a marked entry's task as this field holds it, as it did before this release. So the
	// write is no dead code: it goes only when that rollback block goes.
	EntryTask string
	// EntryAwaiting is the wait a person answered, as the resume of a root raised this entry on it
	// (workflow's ResumeAwaitedRoot), and nil on every entry anything else raised. It is what the
	// resume's start was built from, and the record keeps it rather than the text that start was
	// rendered into: the text names the person's review as the gate stood at the raise, and a
	// person can approve or review again before the work is sent. So the sweep's send of the entry
	// again (workflow's SendArchitectStart) builds the resume's own start from it, which the send
	// renders from the record as it stands then (workflow.ResumeAwaitedRootTask, through the
	// daemon's rootTask), and it never sends EntryTask for such an entry.
	//
	// Every other raise clears it (workflow's enter), and Store.ClearGeneration resets it with
	// the task. Nil is a task the derivation of a root architect's first task wrote, or no task at
	// all, which that send derives again from the record as it stands: a kept decision is claimed
	// by the outbox row that names it, so a text composed once and sent again could name one
	// another telling has claimed since. A phase worker's row carries nil and nothing reads it
	// there, since the send of a phase worker's entry sends its task as written in every case
	// (workflow's SendOwedEntry). An entry a release before this one raised by a resume holds the
	// empty wait (store migration 20261118073048_phase_entry_awaiting), since that release kept
	// only the text, and the resume renders it as a person's act on the root with no detail.
	EntryAwaiting *Awaiting
	// EntryRaisedAt is when the entry was raised, read from the transition's own clock. It is
	// what tells how long a role has been owed the work its entry names, for a reader weighing a
	// difference that has stood. Zero on a row no entry has been raised on.
	EntryRaisedAt time.Time
	// EntryMovedBack is whether the start that raised that entry was a move back to an earlier
	// phase, written beside the three fields above in the same transaction from the move the
	// transition already reads for its pass (workflow's transition, start and enter). True on
	// every row a daemon upgraded in place found, a row no entry has been raised on among them:
	// no row before the column said which move raised its entry, and true refuses a behind
	// completion as the release before did (store migration
	// 20261113090512_phase_entry_moved_back.up.sql), until the role's next entry writes what its
	// own move was. A row PutPhase writes reads what it was given: false on one this release
	// inserted before raising any entry on it, and after the start of a mid-phase worker a
	// re-admitted tree's first run brings back, which moves no phase back.
	//
	// One rule of the daemon reads it and no other: the entry fence (intake.EntryFence), which
	// the completion route judges and the workflow's handoff judges again under the fact's lock. It
	// takes a completion of an earlier entry when the commit it names is the head the record holds,
	// and refuses it however the heads read when the entry standing now was raised by a move back
	// (intake.BehindEntryClause). Such an entry asks for the phase's work to be done again, which
	// is what the earlier entry's verdict must not stand in for, and the heads cannot say so: the
	// move back that sends work back at a head that did not move leaves the two heads equal. The
	// counts beside it cannot say so either — Pass rises on every move back and a phase is never
	// re-entered without one, so a fence on the count would refuse the case the fence exists to
	// take.
	EntryMovedBack bool
	// EntryFrom is the phase the start that raised that entry moved the issue from, written beside
	// the four fields above in the same transaction (workflow's start and enter): the phase a
	// transition left, awaiting_children for the return from a wait on the children, and held for
	// the release of a hold that raises one (workflow's startAtFirstStep and StartHeldRetro). It is
	// "" where no move raised the entry: the promotion's start of a mid-phase worker a re-admitted
	// tree brings back, which hands the role the phase it already stands in, and every row a
	// daemon upgraded in place found. Like the entry it is never reset: ClearGeneration leaves it
	// with the number it belongs to.
	//
	// The admission pass and the release of a hold read it (workflow's acceptedEntry, through
	// StopForChildren and retryPhase): an entry raised by a move out of retro or merging — a role's
	// move back after the daemon accepted the issue — is no start the rule on a parent's open
	// children holds, since that rule holds only the starts each from a phase before retro
	// (dispatch://INFRA-3320 R9), so the pass leaves a parent standing on such an entry where it
	// stands, and a retry restarts the held phase on it. The role's next entry, raised by a move
	// from a phase before retro, ends that.
	EntryFrom phase.Phase
	// Given is the last task a phase worker was given for an entry, with that entry and the
	// issue's generation it was given in (GivenTask); its one reader reads it through GivenFor.
	Given GivenTask
	// StepTask and StepPlace are the step this row runs, for an issue with plan rows: the plan's
	// task (PlanTask.Task) and the step's place in it, from 1 for a step and 0 for the retro on the
	// implementer's row and for the merge on the merger's row, written by the start that raises the
	// entry (workflow's enter). With the issue and the role they are the row's key, so the run of
	// each step a role runs keeps a row of its own, the implementer's retro one beside its step's,
	// and each row's handoff, completion, entry and decision above are the facts of its step's run
	// (RoleRowAt reads the row of a step). An issue with no plan rows keeps "" and 0, one row for
	// each role, and so does every row the release before the column wrote. A new generation folds
	// the rows of each role into the one PhaseRowOf picks and clears both fields with the entry's
	// task (ClearGeneration), since the task ids belong to one generation's plan; a carried
	// hand-over keeps its rows, and the step with them.
	StepTask  string
	StepPlace int
}

// GivenTask is the last task a phase worker was given for an entry, as it was composed, with that
// entry and the issue's generation it was given in (PhaseRow.Given). The raise of a phase
// worker's entry writes the work it raises the entry with (workflow's enter), and a retry of the
// entry writes its own task, which names the retry's reason (workflow's restart): the architect's
// retry of a held phase, a todo on a held root and the operator's restart each hand the role the
// entry its row already names, and leave PhaseRow.EntryTask as the entry was raised with it, or
// empty where a generation's clear emptied it. Each writes the whole value, which the columns
// entry_given_task, entry_given_entry and entry_given_generation store (Store.PutPhase). They are
// written for phase workers alone: the architect's row keeps them at their defaults, since the one
// reader holds accepting, the architect's phase, with a task of its own.
type GivenTask struct {
	// Task is that task as it was composed, before the daemon decorated its send with the
	// base-merge sentence a testing task of a parent ends with and the reviewer's two sentences of
	// its review round, which PhaseRow.EntryTask carries (workflow's enter and
	// namingTheReviewRound).
	Task string
	// Entry is the entry Task was given for. It is 0, beside an empty task, on every row a daemon
	// upgraded in place found and on every row a generation's clear reset (ClearGeneration). An
	// earlier release names none of the three columns, so an entry it raises leaves this at an
	// entry before, which GivenFor passes over.
	Entry int64
	// Generation is the issue's generation (Issue.Generation) Task was given in, and 0 where no task
	// was given, beside an empty Task. A restart of a row that stands at entry 0 gives a task for
	// entry 0 (workflow's restart), so Entry 0 is written there beside the issue's generation. An
	// earlier release's generation clear empties PhaseRow.EntryTask and leaves the given task beside
	// the entry it keeps; where that clear gives the issue a generation of its own (its rerun, its
	// adoption, its re-admission as a root), the issue's generation passes this one, and GivenFor
	// passes the task over. A member of a tree whose root such a release re-admits keeps its own
	// generation, so its given task outlives that clear (docs/kubernetes.md, the rollback of the
	// release that holds a parent's start, says what that costs).
	Generation uint64
}

// GivenFor is the task p's worker was given for the entry p stands on, in the issue's generation
// generation, as it was composed, and false where p keeps none: where its given task is empty, or
// of another entry, or of another generation. Its one reader is the admission pass's stop of a
// parent whose start is written and not delivered or whose worker is in the middle of its phase
// (workflow's entryWork, StopForChildren): the hold keeps the task, after the turn that took it
// has ended too, and the return decorates it once (dispatch://INFRA-3320 R9 and R12). So what the
// hold keeps is a fact of the record and never a reading of the task's text.
func (p PhaseRow) GivenFor(generation uint64) (string, bool) {
	if p.Given.Task == "" || p.Given.Entry != p.Entry || p.Given.Generation != generation {
		return "", false
	}
	return p.Given.Task, true
}

// Completed says whether the role completed the phase of this row's run: its completion reported a
// commit or named a handoff record, both of which clearing the handoff when the role starts its
// next phase on this row (workflow's clearHandoff) and a new generation (Store.ClearGeneration)
// empty. A later step of the role starts on a row of its own, so this row keeps its step's report.
func (p PhaseRow) Completed() bool {
	return p.HandoffCommit != "" || p.HandoffRecord != ""
}

// PhaseRole names one role of an issue in the phases record: the row a batched read of many
// issues' rows answers for it (Store.PhaseEntries) is the role's row now, the one PhaseRowOf
// picks, since the run of each step a role runs keeps a row of its own.
type PhaseRole struct {
	Issue string
	Role  claim.Role
}

// PhaseEntry is what a batched read of many issues' phases rows answers for one of them
// (Store.PhaseEntries): the entry the row names, the moment the transition raised it and whether
// the resume of a root a person answered raised it, which are the three facts of PhaseRow a pass
// over every slot holder reads, and the claim the row names with the task of the step it runs,
// which WorkerClaimOf reads. RaisedAt is zero on a row no entry has been raised on, where Entry is
// zero too.
type PhaseEntry struct {
	Entry    int64
	RaisedAt time.Time
	// Resumed is whether the row carries PhaseRow.EntryAwaiting: the entry was raised by the
	// resume of a root a person answered, and its work is that answer. The sweep's reach over a
	// root's architect reads it (workflow.ArchitectAtWork): such an entry, while its claim has not
	// been given it, keeps a root the answer's own pass promoted past admitted in the reach, in
	// every phase that carries a run but awaiting_person, where the answer to the new wait raises
	// an entry of its own.
	Resumed bool
	// Claim and StepTask are the row's PhaseRow.Claim and PhaseRow.StepTask.
	Claim    claim.Token
	StepTask string
}

// EntryOfRow is the PhaseEntry of row, read from the row itself: its entry, the moment that entry
// was raised, whether a resume raised it, its claim and the task of its step. Of a role's row now
// (PhaseRowOf) it is what PhaseEntries answers for that role.
func EntryOfRow(row PhaseRow) PhaseEntry {
	return PhaseEntry{Entry: row.Entry, RaisedAt: row.EntryRaisedAt, Resumed: row.EntryAwaiting != nil, Claim: row.Claim, StepTask: row.StepTask}
}

// ReviewDecision is what one review decided: its state (changes_requested or approved), its body,
// handed to the next implementer, the head it was written on, whose code an approval approves,
// and whether a person wrote it.
//
// Person is whether the review came from an account with write access to the repository rather
// than from the reviewer's own session of the review App (workflow's DecidesRound), which are the
// only two kinds of review that decide a round. A person's approval ends the round only once the
// reviewer has completed it (workflow's reviewRound), since an agent can submit an approval on a
// person's account and nothing in the review says so. A decision an older daemon wrote holds no
// Person, and its approval ends the round as every approval did before.
//
// ToldStuckHead and ToldStuckState are the daemon's own mark beside it rather than anything the
// review said: the head and GitHub's merge state an approval of this decision was last reported
// stuck on, in the review-stuck notice an approval GitHub will not merge from writes (workflow's
// settleRound, stuckMergeState), which the state build shows. ToldStuck is every finding already
// told for ToldStuckHead: a state, or what held the head beside its state (a StuckHold). Together
// they make that notice once for each head and finding rather than once for each fact or for each
// turn findings take: GitHub answers one head `blocked`, then `unknown` while it recomputes, then
// `blocked` again, and a head held on a review request is held on a null `mergeable` for a while
// after each push to its base, then on the review request again - and the mark is the only thing
// that survives the answers in between. A mark that kept only the last finding would tell each
// finding again every time another came between. A decision an earlier release marked carries no
// list, and its ToldStuckState stands as the one finding told, for the check and for the next
// append alike (workflow's toldFindings), so the upgrade forgets no finding. They live with
// the decision because the notice is of the approval this decision is: a review that decides the
// round afresh replaces the decision and the mark with it, and the next head the new approval
// sticks on is told in its turn. Empty until a notice goes out.
//
// Refused is the daemon's explanation when a decision row holds no decision:
// why the daemon set aside a review that would otherwise have decided the round (workflow's
// refusesRound), which is what the stuck notice of a round nothing decided names
// (workflow's undecidedReason). It is written only on a row that holds no deciding decision -
// State empty - so a refusal that follows an approval cannot erase it, and the clear every entry
// into a phase makes of the role's row (workflow's clearHandoff) takes it with the decision, so
// no round inherits the refusal of the round before it. The decision column is jsonb, so a row
// an older daemon wrote simply has none.
// DeferredStuck likewise belongs to a row with no decision. It waits for a decisive read
// after a technical handoff, or for the entry sweep to reach its deadline.
type ReviewDecision struct {
	State          string               `json:"state"`
	Body           string               `json:"body,omitempty"`
	Head           string               `json:"head,omitempty"`
	Refused        string               `json:"refused,omitempty"`
	ToldStuckHead  string               `json:"toldStuckHead,omitempty"`
	ToldStuckState MergeState           `json:"toldStuckState,omitempty"`
	ToldStuck      []StuckTold          `json:"toldStuck,omitempty"`
	Person         bool                 `json:"person,omitempty"`
	DeferredStuck  *DeferredReviewStuck `json:"deferredStuck,omitempty"`
}

// DeferredReviewStuck identifies the completed handoff whose undecided-round notice is waiting
// for GitHub. The phase entry clears the decision and this wait together.
type DeferredReviewStuck struct {
	Repo           string `json:"repo"`
	Number         int    `json:"number"`
	Head           string `json:"head"`
	HandoffRecord  string `json:"handoffRecord"`
	HandoffVersion int    `json:"handoffVersion"`
}

// StuckTold is one finding a review-stuck notice told for a head (ReviewDecision.ToldStuck): what
// held the head when GitHub's merge state was beside a hold, or else the state itself.
type StuckTold struct {
	State MergeState `json:"state,omitempty"`
	Hold  StuckHold  `json:"hold,omitempty"`
}

// StuckHold is what holds a head GitHub answers `blocked` or `unknown` for, when the daemon can read
// it (classify.MergeOutcome.Hold): a finding of its own, whatever state GitHub gives beside it.
type StuckHold string

// The holds a review-stuck notice names: GitHub has not computed whether the head merges
// (`mergeable` null), or it holds a review request open on the pull request.
const (
	StuckHoldMergeableNull   StuckHold = "mergeable-null"
	StuckHoldReviewRequested StuckHold = "review-requested"
)

// ReviewOrder is where a review falls among the pull request's reviews: when it was submitted, then
// GitHub's review id. The id alone is not enough, since GitHub assigns it when a review is created
// and a draft keeps it when it is submitted later. SubmittedAt is zero for a review a listener that
// predates submitted_at carried, one whose time could not be read, and every mark recorded before
// the field. Among reviews that all carry a time the order does not depend on delivery; with an
// untimed review in play it is not transitive, so the outcome can depend on the order reviews are
// delivered in. No stored mark can recover a time it never had. The order decides a round only
// among reviews that arrive before it ends (workflow's review).
type ReviewOrder struct {
	SubmittedAt time.Time
	ID          int64
}

// After is whether o was submitted after other. Submission times decide when both reviews have one
// and they differ; otherwise the ids do, so a review without a time is ordered by id against any
// other, rather than losing to every review that has one.
func (o ReviewOrder) After(other ReviewOrder) bool {
	if !o.SubmittedAt.IsZero() && !other.SubmittedAt.IsZero() && !o.SubmittedAt.Equal(other.SubmittedAt) {
		return o.SubmittedAt.After(other.SubmittedAt)
	}
	return o.ID > other.ID
}

// PullRequest is the daemon's latest GitHub observation for one task's pull request.
type PullRequest struct {
	Issue string
	// Task is the task of Issue's plan at the issue's generation whose branch the pull request is on
	// (StoredPlan.TaskOfBranch), "" where it is no one task's, which every pull request of an issue
	// with no plan rows is. It is read, never stored: every read derives it from the plan's rows,
	// and PutPullRequest writes nothing of it, so no row holds a task the branch contradicts.
	Task string
	// merges says whether the pull request is a row of the issue's merge, read and never stored as
	// Task is: a row of the task of the plan at the issue's generation that merges
	// (StoredPlan.MergingTask), or any row of an issue with no plan rows there, whose rows are of
	// the task "". A plan that holds no task that merges has no such row. MergePullRequest and
	// PullRequestsOf read the first such row of the issue by branch.
	merges bool
	Repo   string
	Number int
	Branch string
	// Base is the branch the pull request's head merges into, as GitHub's pull-request webhook
	// names it (`base_ref`) and the daemon's own read of the pull request names it (`base.ref`);
	// "" is a pull request recorded before the daemon kept the base, which the next read fills. A
	// push to this branch is what tells the daemon the head may have gone behind or dirty, since
	// GitHub sends no event for the pull request when its base moves (workflow's basePush).
	Base string
	// BaseMoved is the commit the latest push onto Base left that branch at, "" when no such push
	// is recorded. It says which base the mergeability and merge state recorded below were read
	// against: while it is set, GitHub may have recomputed both, so the next read of the pull
	// request is known to be needed rather than waited for.
	BaseMoved string
	HeadSHA   string
	// HeadUpdatedAt is the latest updated_at among the lifecycle observations applied (opened,
	// reopened, synchronize or closed; one with no clock never lowers it): an older one is a late
	// redelivery and changes nothing (classify.LateLifecycle).
	HeadUpdatedAt time.Time
	// CheckedHead is the head whose CI settlement Failing, Cancelled, CheckRuns, Generation,
	// Snapshot and Statuses record, empty while none is recorded: the current head, or an earlier
	// head whose settlement no longer counts, since a settlement stands only for the head it names.
	// A settlement moves no issue (dispatch://INFRA-714/spec R1): what it names is told to the
	// roles that work the issue and judged by them (workflow's checks).
	CheckedHead string
	// CheckRuns is the latest run observed of each check name, and Failing and Cancelled the
	// checks that come to failed and to cancelled. All three stand for the checked head alone: a
	// settlement of another head is applied to the fence the pull request remembers for that head
	// (SettledHeads), or to an empty one where it remembers none (classify.SettlementFor). A run's
	// own conclusion is what puts its name in Failing, in Cancelled, or in neither
	// (classify.ApplySettlement), so a name whose newest run passed is in none of them however an
	// older run of it concluded. A name the settlements report no run for at all - a check GitHub
	// never started - keeps the conclusion the lists were given (classify.EffectiveOutcome), and a
	// check with no concluded run anywhere is in none of them.
	Failing    []string
	Cancelled  []string
	CheckRuns  []AttemptRun
	Generation int64
	Snapshot   string
	// Statuses are the commit statuses the settlements applied for the checked head named, the
	// newest of each context, in context order and each stamped with that head
	// (CommitStatus.Head). A settlement's list is the whole list the head's CI record holds, which
	// can be fewer than GitHub holds: pending statuses are not recorded, a token without Commit
	// statuses names none, the record's size bound can drop them, and a listener of an earlier
	// release names none. So each applied settlement of the checked head is merged into it per
	// context, the entry with the later created_at kept (classify.ApplySettlement): a context the
	// settlement leaves out stays as it is kept, and an older status never puts back a state a
	// newer one replaced. A settlement that names a newer status and whose check runs are older
	// than the kept ones, or the same at a generation no higher than the kept one, is applied to
	// this list alone, the kept entry standing on an equal created_at, and leaves the check runs,
	// Failing, Cancelled, Generation and Snapshot as they are (classify.SettlementStatusesOnly). A
	// settlement the daemon does not apply leaves it as it is. A reopen and a new generation clear
	// it with the check runs (the reopen step of a head run, Store.ClearGeneration), and a
	// settlement of a new checked head puts back the statuses remembered for that head with its
	// check runs (classify.SettlementFor). A move of the head leaves it stamped with the head it was
	// of, so no text names it for the new head (workflow's headChecks).
	Statuses []CommitStatus
	// SettledHeads is what the pull request remembers of each of the last heads a CI settlement
	// applied on: that head's fence as the last settlement applied on it left it, the head a
	// settlement applied on last at the end, at most classify.maxSettledHeads heads. Each entry is
	// a Settlement whose fields are the pull request's fields of the same name as they stood with
	// CheckedHead at the entry's Head (Settlement says what each holds). The fence above is one
	// head's: a reopen and a new generation's clear empty it, and a settlement of another head
	// moves it there. A settlement of a head the fence does not stand at is weighed against, and
	// applied to, that head's entry here, which is the fence it would have met had nothing moved
	// or emptied it (classify.SettlementFor): each check name keeps its run of highest id and each
	// context its status of latest created_at, so an earlier settlement of the head, delivered
	// late or replayed from a message the intake gave up on, however late, is stale as it is
	// against the fence, and never puts back a run or a status a newer one replaced. A reset
	// clears the fence and never this. A head run keeps it as it stood at the run's anchor
	// (HeadRun.Settled), and a reopen and a new generation keep it, as the pull request's row is.
	//
	// The store keeps it in a table of its own, pull_request_settled_heads, one row for each head
	// of the pull request's issue and branch (migration 20261120144241 says why, and
	// 20261202072700 keys it by the branch), which only the whole reads load: PullRequest,
	// PullRequestOfTask, MergePullRequest, TaskPullRequests, PullRequestOnBranch,
	// PullRequestByNumber and PullRequestByBranch. A list read and a row read (PullRequestRow,
	// MergePullRequestRow, TaskPullRequestRows, PullRequestRowOnBranch, PullRequestRowByNumber,
	// PullRequestRowByBranch) load none of it and mark their records (readBy), which PutPullRequest
	// refuses.
	SettledHeads []Settlement
	// readBy names the read that made the record with none of what it remembers - the list reads
	// OpenPullRequests, OpenPullRequestsOnBase and PullRequestsOf, and the row reads
	// PullRequestRow, MergePullRequestRow, TaskPullRequestRows, PullRequestRowOnBranch,
	// PullRequestRowByNumber and PullRequestRowByBranch - and is "" for a record one of the whole
	// reads made, or that no read made. Such a read loads neither SettledHeads nor HeadRun.Settled,
	// so a write of its record would delete every remembered head: PutPullRequest refuses it,
	// naming the read.
	readBy string
	// Pushes are the branch's pushes the daemon still reads: every push whose own move, its two
	// heads, the record has not made (Moves) - a push still on its way from the head, a link of a
	// chain still to complete, or one that returns the branch to a commit it held before
	// (classify.unspentPushes) - in the order they were delivered, two pushes of the same two heads
	// kept apart.
	Pushes []ClassifiedPush
	// Moves are the moves the record has made, newest last and at most the last 32, each pair of
	// heads once: each head's arrival from the head before it, and each push on the chain of pushes
	// it found between them. A push whose own move is among them is spent (classify.unspentPushes),
	// whenever it arrives: as the move's own push when the move has none recorded yet (Move.Pushed),
	// and otherwise queued on the move (Move.Repeats). A push for a move not made yet - one that
	// returns the branch to a commit it held before, say - is not spent.
	Moves []Move
	// Run is the head run: the pull request's judgement as it stood before the first head still
	// waiting for a push of its move, and every head, settlement and reopen applied since,
	// replayed at each step and each push (classify.ApplyPush). Nil when no head waits for a push,
	// and once a run is cut to its bound with none left waiting.
	Run *HeadRun
	// ReviewSeen is the newest deciding review (changes requested or approved, from the review App
	// or an account with write access to the repository) GitHub reported for the pull request: a
	// deciding review not after it was submitted before one already processed, and records nothing.
	// A comment, or anyone else's review, decides nothing and leaves it as it is. It lasts as long
	// as the pull request's record: across rounds, a reopen, and a new generation while the pull
	// request is open; a new generation deletes one that is not.
	ReviewSeen ReviewOrder
	State      PullRequestState
	// Mergeability is GitHub's lazily computed verdict for whether this head can be merged into
	// its base branch without a conflict, as the daemon's own read of
	// GitHub's /pulls/{number} last found it (daemon.readIssuePullRequest), decoding GitHub's
	// nullable `mergeable` field: MergeabilityUnknown while GitHub is still computing it (never a
	// transient conflict - GitHub reports no checks run on a mergeability GitHub has not computed
	// yet, either), MergeabilityMergeable once GitHub can merge the head automatically, and
	// MergeabilityConflicting once it cannot. "" means the record holds none for this head
	// (StateReadAt below says when that is).
	Mergeability Mergeability
	// MergeState is GitHub's own merge state for this head, read from `mergeable_state` on the
	// same /pulls/{number} answer Mergeability is decoded from (daemon.readIssuePullRequest), in
	// GitHub's lowercase spelling; "" means the record holds none for this head (StateReadAt below
	// says when that is). It is kept beside
	// Mergeability because the tri-state cannot tell a head GitHub holds on the repository's own
	// required checks or reviews (MergeStateBlocked) from one GitHub would merge now
	// (MergeStateClean): GitHub answers `mergeable: true` for both.
	MergeState MergeState
	// ReviewsRequested is how many review requests GitHub holds open on the pull request, people,
	// Apps and teams alike, as the read that recorded MergeState found them: a base's GraphQL batch
	// reads `reviewRequests { totalCount }` beside the merge state, a REST read of a `blocked`,
	// MERGEABLE head takes its whole answer from the same GraphQL query, and any other REST read
	// counts its `requested_reviewers` and `requested_teams`. Nil means no read has counted them:
	// a row written before migration 20261124130001, a head no read has answered for, or a GraphQL
	// answer that left the count null or named it in an error. It speaks of the read at
	// EvidenceReadAt alone. A review GitHub asked for and that is not given yet is the one cause of
	// a `blocked` head the daemon can read without a ruleset (classify.MergeOutcomeOf). GitHub does
	// not ask again after it dismisses an approval, so 0 does not say that no review is required;
	// the merger's merge names any review still required.
	ReviewsRequested *int
	// HeadChecks is whether a check or a commit status of this head was still running when the
	// read that recorded MergeState was made: GitHub's `statusCheckRollup` of the head commit,
	// counted by state, which that read carries (a base's GraphQL batch asks for it beside the
	// merge state, and a REST read that answers `blocked` and MERGEABLE takes its whole answer from
	// the same query). It is current evidence, where the head's settlement (ChecksConcludedOnHead)
	// is only the last one the daemon applied: a check re-run on the same head, a workflow queued
	// before it makes a run and a commit status set back to pending leave that settlement standing
	// while GitHub holds the head `blocked`. The unread value is a row written before migration
	// 20261124130001, or a read that gave no rollup for this head. It speaks of the read at
	// EvidenceReadAt alone.
	HeadChecks HeadChecks
	// NullMergeableReads is how many reads of this head in a row GitHub answered `mergeable` null,
	// the answer it gives while it computes whether the head merges, whatever merge state it gave
	// beside it (`blocked` or `unknown`), and NullMergeableSince is when the first of them was read
	// (its StateReadAt). The round waits quietly while the run is younger than
	// classify.NullMergeableFloor, read to read, which is routine after a push, and tells the
	// architect once a null read of the run comes at least that long after its first, or once the
	// first is classify.NullMergeableTellAfter old by the clock, whichever comes first
	// (classify.MergeOutcomeOf). A computed answer (MERGEABLE or CONFLICTING), another head, or a
	// reopen, sets both back to zero.
	NullMergeableReads int
	NullMergeableSince time.Time
	// EvidenceReadAt is the StateReadAt of the read that wrote ReviewsRequested, HeadChecks and the
	// null reads. They speak of that read alone, and classify reads them as unread unless
	// EvidenceReadAt equals StateReadAt (classify.EvidenceStands): a release before migration
	// 20261124130001 writes its own read time beside a new head or a new read of the same head and
	// leaves them where they stood, so after a rollback and a roll-forward they can be an older
	// read's. The zero time means no read wrote them.
	EvidenceReadAt time.Time
	// StateReadAt is the moment the daemon last got GitHub's answer about the merge state of the
	// head this record stands at, taken from the reader's own clock when that answer was in hand.
	// This is the one full account of the stamp; every other comment that needs part of it points
	// here.
	//
	// Who stamps it: both readers of the pull request, the per-issue read (daemon's
	// readIssuePullRequest) and the merge-state ladder (daemon's readMergeState), each through the
	// mergeability fact (workflow's mergeability). An answer about a head the record has moved past
	// is dropped with its time, and so is an answer read before the one the record holds: the
	// readers run apart, and the per-issue read dates its answer before it waits on the fact lock,
	// so an older answer can be applied after a newer one, and it would put back what GitHub has
	// answered otherwise since. So the stamp is the moment of the newest read the record holds of
	// its head. A read that only confirms what is recorded moves the stamp exactly as one that
	// changes something does: it is the age of the knowledge, not of the last change to it, and
	// that is what tells a head read a minute ago from one nothing has read for a day. No webhook
	// stamps it, and a fact with no read time behind it writes none, erases none and is never
	// dropped for its time.
	//
	// What clears it, always with MergeState and Mergeability: any fact that moves the head
	// (classify's advance: a synchronize, a reopen or a close at another head), because the stamp
	// would then be the time of a read about the head before; and a reopen at any head, which
	// builds the record afresh (workflow's pullRequestOpened).
	//
	// What carries it: a replay of the head run moves it with MergeState and Mergeability
	// (classify's replayRun and withJudgement), so a replay never pairs one read's state with
	// another read's time. withJudgement decides on MergeState and not on the stamp: wherever the
	// record holds no state, a replay puts in place of the record's pair the one the replayed run
	// ends with, which is the anchor's pair as the run's steps leave it, a head step among them
	// clearing it (advance). So a stamp held beside no state can go with no head move of the record
	// and no reopen. A run anchored before migration 20261112070503 holds a state with no stamp,
	// and a replay gives that pair back as it is.
	//
	// What the zero time means, after any of those: the record holds no read time for its head.
	// Beside a recorded MergeState it is a state whose read time the record does not hold, a row
	// written before migration 20261112070503 or a pair a replay gave back from an anchor that
	// predates it; beside MergeState's "" the record holds no read of its head at all. Neither says
	// when GitHub was last asked.
	StateReadAt time.Time
	// ConflictingHead is the head the daemon last judged conflicting with its base, written only
	// when a conflict is confirmed: a second CONFLICTING read of this head and the same base branch,
	// made at least a minute after the first read (ConflictRead below), in workflow's
	// mergeability. A read that finds the same head mergeable clears it; a read of
	// MergeabilityUnknown, GitHub's answer for a head sitting in the merge queue, neither writes
	// nor clears it. "" means no head is held conflicting.
	//
	// Mergeability cannot carry this fact, because GitHub can answer UNKNOWN after the daemon
	// confirms a conflict. A recorded conflict alone does not exempt a move from any counter.
	ConflictingHead string
	// ConflictRead is a first read of the record's head that found it conflicting with its base,
	// which no second read has confirmed or released yet (dispatch://INFRA-4374 R2), nil while the
	// record holds none. GitHub computes mergeability in a background job and can answer
	// CONFLICTING about a base it has not caught up with, so one read acts on nothing: the daemon
	// acts on a conflict only once a second CONFLICTING read of the same head and the same base
	// branch, made at least a minute after the first (ConflictRead.At), confirms it.
	//
	// Who writes and clears it: workflow's mergeability. A CONFLICTING read that finds no first
	// read of its head and base branch writes one, queues the conflict_confirm read that asks
	// GitHub again once the minute has passed, and acts on nothing: ConflictingHead above is
	// written only at the confirmation. A MERGEABLE read, from any reader, clears it, and so does
	// the confirmation, which hands the conflict to ConflictingHead and the act on it (R0). An
	// UNKNOWN read leaves it as it is, as it leaves ConflictingHead; when the conflict_confirm
	// row's last read still answers UNKNOWN, the fact that row applies
	// (intake.ConflictConfirmDone) clears it, but only while it is that row's first read, of the
	// row's head and made at the row's time (ConflictConfirm.FirstReadAt): a row of a first read
	// already released leaves a newer first read of the same head standing. After any of these
	// clears the next CONFLICTING read is a first read again. A read made before the one the record
	// holds (StateReadAt above) neither writes, confirms nor clears it: it is dropped whole with its
	// time, as one about a head the record has moved past is, so a MERGEABLE answer read before the
	// first read and applied after it leaves the first read standing.
	//
	// Who reads it: mergeability, to tell a confirming read from a first one; the conflict_confirm
	// row's executor in internal/daemon, which finishes without a read once the record no longer
	// holds the row's first read, of its head and made at its time; and the log line of the read
	// that releases it, which names both reads.
	//
	// It is GitHub's answer about a head and a base, as ConflictingHead is, not the issue's run's,
	// so a new generation keeps it (Store.ClearGeneration). It is no part of a head run's
	// judgement (Judgement), so a replay of the run leaves it as it is (classify's replayRun and
	// withJudgement), and so does a move of the head (classify's advance): it names its own head,
	// and a read of another head confirms nothing of it.
	ConflictRead *ConflictRead
	// MergeForward is the daemon's ask that a role merge the base forward onto a head whose
	// conflict was confirmed and acted on (dispatch://INFRA-4374 R1), nil while none stands. The
	// issue keeps its phase, and the ask is a message on the role's own topic rather than a phase
	// start: it names the head and the base branch of the conflict, the role asked, the phase the
	// issue stood in and stays in, why the act was needed, when it was asked, and, once a new head
	// arrives, that head (MergeForward.Landed). It also keeps every merge forward that landed
	// before it in the same stretch of work (MergeForward.Earlier).
	//
	// Who writes it: Engine.mergeForward, in the transaction that queues the merge_forward rows,
	// and pullRequestSynchronized, which sets Landed on the first head that moves off
	// MergeForward.Head. An ask that replaces the one the record holds - of a new head whose
	// conflict was confirmed, or of the same head asked again on a phase entry - carries that
	// ask's Earlier, and the ask itself, its head and the head that landed, once it landed.
	// What clears it: any transition into implementing, a move into awaiting_children, the issue
	// leaving the workflow, and a new generation (Store.ClearGeneration), since it is an ask of the
	// run before. That ends the stretch of work, Earlier with it.
	//
	// Who reads it: Engine.mergeForward, which asks once for each head, so a later confirmed
	// conflict or a transition at the head it names sends nothing (an ask made in implementing
	// covers implementing only); the merge_forward row's executor in internal/daemon, which
	// finishes undelivered once the record's ask no longer names the row's head; Engine.handoff,
	// which refuses a completion at MergeForward.Head once the record's head has moved off it, or
	// at the head of any merge forward of Earlier the record's head is not
	// (HANDOFF_HEAD_MERGED_FORWARD); and the merger's start task, which names the landed head as
	// the head to merge once the checks the repository requires pass.
	//
	// It is no part of a head run's judgement (Judgement), so a replay of the run and a move of
	// the head leave it as it is (classify's replayRun, withJudgement and advance): the arrival of
	// a new head is what Landed records, not a reason to drop the ask.
	MergeForward *MergeForward
	// ConflictNotice is the delivery state of the notice of a confirmed conflict that no merge
	// forward covers (workflow's tellConfirmedConflict), nil while no notice was assigned. It
	// names the head and the issue generation it is of, and stands for that head and generation
	// alone. A new issue generation leaves it ineligible.
	//
	// tellConfirmedConflict queues the first row and ConflictNoticeEnded records delivery.
	// putPullRequest clears it when the final head moves. A MERGEABLE read clears it if undelivered.
	// Reopening the same head keeps only a delivered assignment.
	// Who reads it: those two; the row's executor, whose fence delivers a row only to the owner it
	// names (workflow's ConflictNoticeAt); and the ready of a launch of that owner's claim
	// (workflow's conflictNoticesAtLaunch).
	ConflictNotice *ConflictNoticeState
	// MergeSHA is the merge commit GitHub reported for the pull request, which the production
	// check's agent looks for in production: empty until the merge, and for a pull request merged
	// before the column existed. Nothing fills it later — no compare is left to — so the check's
	// task says the commit is unknown and the agent reads it from GitHub (workflow.checkTask).
	MergeSHA string
	// MergedAt is GitHub's merge time, not the time the daemon received the observation.
	// It is zero when no merge time has been recorded.
	MergedAt time.Time
	// MergedIntoIssueBase records whether the merge went into another issue's pull request branch.
	// It is decided when the merge is recorded, not from the base's later state.
	MergedIntoIssueBase bool
}

// MergeSnapshot is the merge p records as a merged row, in the merge snapshot's fields (Merge):
// its number, its final head, its merge commit, its base, its repository and GitHub's merged_at,
// each empty where the row names none.
func (p PullRequest) MergeSnapshot() Merge {
	return Merge{Number: p.Number, Head: p.HeadSHA, SHA: p.MergeSHA, Base: p.Base, Repo: p.Repo, MergedAt: p.MergedAt}
}

// StackedCheckWait is a close whose check waits for the queried branch to merge after After, and
// the branch of the pull request of Issue that holds the wait, the row SetStackedCheckWait writes.
type StackedCheckWait struct {
	Issue  string
	Branch string
	After  time.Time
}

// ConflictRead is a first CONFLICTING read of a pull request's head (PullRequest.ConflictRead):
// the head GitHub answered about, the base branch it answered against, and when that read was
// made. Base is the branch's name, the one the read named (intake.PullRequestMergeability.Base)
// or else the recorded PullRequest.Base, and never a commit: GitHub's base.sha does not name the
// base commit its mergeability was computed against, and a conflict with a newer base is still a
// conflict, so a push to the base between the two reads does not start the two reads again. It
// is stored as the jsonb of pull_requests.conflict_read (migration 20261119003157), null for nil.
type ConflictRead struct {
	Head string    `json:"head"`
	Base string    `json:"base"`
	At   time.Time `json:"at"`
}

// MergeForward is the daemon's ask that a role merge Base forward onto Head
// (PullRequest.MergeForward). Role is the role asked: the implementer before merging, and the
// merger in merging (MergeForwardAsker, cybermonklabs/legion#4979); Asked reads it. Phase is the phase
// the issue stood in when the daemon asked, and stays in. Why is the first of R0's reasons that
// held (ConflictWhy). Checks is the required checks that had no pass on
// the head when the ask was made, each once and sorted (classify.RequiredWithNoPass), for why
// ConflictCheckNotGreen, and empty for every other why; the ask and the hold name them
// (MergeForwardMessage.Checks). AskedAt is when the ask was written. Landed is the
// first new head that arrived after the ask, "" until one does; a stored key `reviewAsked` is read
// as nothing. Earlier is every merge forward that landed
// before this ask in the same stretch of work, oldest first: a later ask replaces the one the
// record holds, so when the head a merge left conflicts in its turn and is merged forward again,
// Earlier is what still names the head the first merge replaced (PullRequest.MergeForward says how
// long the stretch lasts).
// Withdrawn is whether the implementer was told that the ask is no longer its work (workflow's
// MergeForwardWithdrawn): the merge of the head is owed to nobody then until a role is asked
// again. SentLaunch is the latest launch of the asked role's claim (intake.ClaimReady.Launch) a
// row of the ask was delivered to, 0 while none was; it is recorded only at a delivered end
// (workflow's MergeForwardAskEnded), and a delivery where the listener names no holder is credited
// to the launch the daemon read before the publish. The record keeps the latest of that launch and
// the launch the row was sent at. The ask is sent again to a later launch of that role while
// the merge of the head is still owed to it and no row of the ask is queued for it: at that
// launch's ready (workflow's askAgainAtLaunch); at the end of a row of the ask that did not reach
// it (workflow's MergeForwardAskEnded), since a claim that failed, that an operator stopped or
// whose agent reported its own exit takes no row of the ask queued after it ended; and, to the
// merger, at a move into merging (workflow's askMergerAtEntry), since a row of its ask that ended
// while the issue stood outside merging reached no launch. It is
// stored as the jsonb of pull_requests.merge_forward (migration
// 20261119003157), null for nil;
// the jsonb takes Earlier, Role, Withdrawn, SentLaunch and Checks with no migration of their own,
// and leaves each out while it is empty. scanPullRequest reads the jsonb with json.Unmarshal,
// which refuses no key it does not know, so a release before them reads the jsonb without them.
type MergeForward struct {
	Head       string               `json:"head"`
	Base       string               `json:"base"`
	Role       claim.Role           `json:"role,omitempty"`
	Phase      phase.Phase          `json:"phase"`
	Why        ConflictWhy          `json:"why"`
	Checks     []string             `json:"checks,omitempty"`
	AskedAt    time.Time            `json:"askedAt"`
	Landed     string               `json:"landed,omitempty"`
	Earlier    []LandedMergeForward `json:"earlier,omitempty"`
	Withdrawn  bool                 `json:"withdrawn,omitempty"`
	SentLaunch uint64               `json:"sentLaunch,omitempty"`
}

// Asked is the role the ask names: Role, or the implementer for an ask that names none, which a
// daemon before cybermonklabs/legion#4979 wrote, since it asked the implementer in every phase. So an
// implementer that daemon asked in merging still merges after the upgrade, and the merger is asked
// only by a new act (workflow's mergeForward).
func (m MergeForward) Asked() claim.Role {
	if m.Role == "" {
		return claim.RoleImplementer
	}
	return m.Role
}

// LandedMergeForward is a merge forward that landed before the ask the record holds
// (MergeForward.Earlier): Head is the head it was asked of, the one its merge replaced, and
// Landed the head the merge left.
type LandedMergeForward struct {
	Head   string `json:"head"`
	Landed string `json:"landed"`
}

// ConflictNoticeState is the notice of a confirmed conflict the record keeps
// (PullRequest.ConflictNotice). Head and Generation are the head and the issue generation it is
// of. Phase and Owner are the owner it is assigned to: the phase the issue stood at (StandsAt)
// and the claim token of that phase's role, or of the owning architect where the phase is the
// architect's or has no role. Delivered means a delivery credited a launch. A first publish
// with no named holder credits none, so the notice can be retried or passed to the next owner.
// Once a launch is credited, no other phase owner is assigned the notice. SentLaunch is the
// latest credited launch (workflow's launchReached), or 0 if none is known. A later launch
// can receive the notice once (workflow's tellConflictAgain). The state is stored as
// pull_requests.conflict_notice (migration 20261129140936), null for nil.
type ConflictNoticeState struct {
	Head       string      `json:"head"`
	Generation uint64      `json:"generation"`
	Phase      phase.Phase `json:"phase"`
	Owner      claim.Token `json:"owner"`
	Delivered  bool        `json:"delivered,omitempty"`
	SentLaunch uint64      `json:"sentLaunch,omitempty"`
}

// ConflictWhy is one of the reasons R0 acts on a confirmed conflict for (dispatch://INFRA-4374
// R0, classify.ConflictNeedsMerge, which reads them in this order), as the one word the daemon
// records the act's reason in (MergeForward.Why, MergeForwardMessage.Why) and logs it under. It is
// a string, so the JSON of a record or a row that carries one is the word itself. They are
// declared here, and classify's names are these, because record is what both the decision and
// the message that states it import.
type ConflictWhy string

const (
	// ConflictMergeNext: the issue stands in merging, or is held from it. A conflict where the
	// merge comes next before merging - retro, or accepting where no step of the task follows the
	// acceptance (classify.MergeComesNext) - waits for merging, where the merger merges the base
	// forward (cybermonklabs/legion#4979).
	ConflictMergeNext ConflictWhy = "merge-next"
	// ConflictRulesUnread: the daemon could not read the base branch's rules.
	ConflictRulesUnread ConflictWhy = "base-rules-unread"
	// ConflictRequiresCurrent: a ruleset of the base requires a pull request to be current with it.
	ConflictRequiresCurrent ConflictWhy = "base-requires-current"
	// ConflictCheckNotGreen: a required check was not green. After a technical review, it
	// means the required check has no result at the head. Where the base's rules decide, it is
	// answered only while no check of the head is running (classify.ConflictNeedsMerge), and the
	// ask names each required check with no pass on the head (MergeForwardMessage.Checks).
	ConflictCheckNotGreen ConflictWhy = "required-check-not-green"
)

// MergeForwardAsker is the role the daemon asks to merge the base forward while the issue stands
// in at (cybermonklabs/legion#4979): the merger in merging, where the merge is its own work, and
// the implementer in every earlier phase where a merge forward stands (classify.MergeForwardStands:
// the task at the implementer's place, or a place after it on the task's line). The ask's row goes to it
// (MergeForwardMessage), and the record's ask keeps it (MergeForward.Role).
func MergeForwardAsker(at phase.Phase) claim.Role {
	if at == phase.Merging {
		return claim.RoleMerger
	}
	return claim.RoleImplementer
}

// BaseRules is what the daemon read of the rules a pull request's base branch holds for its
// required status checks, on a read that found the head conflicting with that base
// (intake.PullRequestMergeability.Rules). It is what R0 decides a confirmed conflict on
// (dispatch://INFRA-4374 R0, classify.ConflictNeedsMerge): a base that requires a check which has
// not passed on the head, or that requires a pull request to be current with it, is a base the
// head cannot merge into until the base is merged forward. A head that conflicts with its base can
// still have checks running, and a merge pushed onto it cancels them, so a required check with no
// pass asks for the merge only once the read shows no check of the head running
// (HeadChecksRunning).
//
// Required is every required status-check context, each once and sorted: the contexts of each
// `required_status_checks` rule the base's rulesets apply, then a classic protection rule's
// `contexts` and `checks[].context`. Strict is whether a ruleset's rule sets
// `strict_required_status_checks_policy`; a classic rule is read as not strict, since the answer
// the daemon can read of it carries no such field, so its required contexts decide as a
// ruleset's do. Unread is "" when the read answered, and otherwise why it failed (the HTTP status
// or the error), which R0 reads as rules it cannot tell anything from. GitHub's 403 whose message
// contains `make this repository public to enable this feature` is no failure: it is the answer
// of a plan that holds neither rulesets nor classic protection, so it reads as no rules (Required
// empty, Unread "").
type BaseRules struct {
	Required []string
	Strict   bool
	Unread   string
}

// HeadRun is a pull request's head run (PullRequest.Run): Anchor, the judgement before the run's
// first step; Pushes, the anchor's pushes and every push recorded since, in delivery
// order, less those the record's bound let go; Names, the moves synchronizes that moved no head
// named while the run was open (classify.NameMove), less those an arrival spent; and Steps, in the
// order they were applied. Replaying the steps from the anchor with every push and every named
// move gives the judgement the facts would have given had every push and synchronize arrived
// before every head (classify.ApplyPush).
type HeadRun struct {
	Anchor Judgement        `json:"anchor"`
	Pushes []ClassifiedPush `json:"pushes"`
	Names  []Named          `json:"names,omitempty"`
	// Since is GitHub's clock of the anchor's head (PullRequest.HeadUpdatedAt when the run opened),
	// zero when unknown: a named move older than it is no arrival's of the run.
	Since time.Time `json:"since,omitzero"`
	// Settled is what the pull request remembered of its settled heads at the anchor
	// (PullRequest.SettledHeads), which the replay starts from: each settlement among the steps is
	// then weighed against what was settled before it, as it was when it arrived, never against a
	// later step of the same run. The pull request's own SettledHeads holds every step already, and
	// against it a step that was not stale when it arrived can be: one newer for some check names
	// and older for others than a later step, or one newer for its statuses alone. Such a step
	// shows a head again after its fence was reset (classify's settle) when it arrives, and would
	// show nothing in the replay.
	//
	// The head_run column's JSON leaves it out: the store keeps it in pull_request_settled_heads as
	// the rows of kind head_run, beside the pull request's own, and the whole reads of a pull
	// request (PullRequest.SettledHeads names them) load it while a run is open. A daemon of the
	// release before the table writes the run and never those rows, so after a roll forward an open
	// run reads the rows this release last wrote: those of the run open at the rollback, a memory
	// no newer than a later run's anchor, which fences no more than that anchor's would; or none,
	// where no run was open then, and the replay starts from nothing remembered.
	Settled []Settlement `json:"-"`
	Steps   []RunStep    `json:"steps"`
}

// Named is a move a synchronize named without moving the head: the move from Before to SHA, made by
// the push of Sender, at At by GitHub's clock (the pull request's updated_at).
type Named struct {
	Before string    `json:"before"`
	SHA    string    `json:"sha"`
	Sender string    `json:"sender"`
	At     time.Time `json:"at,omitzero"`
}

// Judgement is the part of a pull request a head run replays: its head, its CI settlement, the
// moves it has made, and GitHub's verdict on merging the head it stood at with the time that
// verdict was read.
//
// The verdict is the anchor's alone to give back, and only to a record that holds none: a move no
// push links yet takes the verdict with it (classify's advance), and the push that links the move
// replays the run, which is where a verdict the move turns out to have carried comes back. A read
// of GitHub made while the run was open answers for the head the run has reached, which is newer
// than the anchor's, so it stands and the anchor's is dropped (classify's withJudgement). A run
// recorded before these fields carries no verdict, and gives none back.
type Judgement struct {
	HeadSHA     string       `json:"headSha"`
	CheckedHead string       `json:"checkedHead,omitempty"`
	Failing     []string     `json:"failing"`
	Cancelled   []string     `json:"cancelled"`
	CheckRuns   []AttemptRun `json:"checkRuns"`
	Generation  int64        `json:"generation,omitempty"`
	Snapshot    string       `json:"snapshot,omitempty"`
	// omitempty, so a run anchored before the field reads as it did, and one anchored on a record
	// that keeps no status writes the same bytes as before it.
	Statuses     []CommitStatus `json:"statuses,omitempty"`
	Moves        []Move         `json:"moves,omitempty"`
	Mergeability Mergeability   `json:"mergeability,omitempty"`
	MergeState   MergeState     `json:"mergeState,omitempty"`
	// omitempty and omitzero, so a run anchored before any of these fields reads as it did, and a
	// nil count, no read of it, stays nil (PullRequest.ReviewsRequested, HeadChecks, the null reads
	// and EvidenceReadAt).
	ReviewsRequested   *int       `json:"reviewsRequested,omitempty"`
	HeadChecks         HeadChecks `json:"headChecks,omitempty"`
	NullMergeableReads int        `json:"nullMergeableReads,omitempty"`
	NullMergeableSince time.Time  `json:"nullMergeableSince,omitzero"`
	EvidenceReadAt     time.Time  `json:"evidenceReadAt,omitzero"`
	// omitzero, as HeadRun.Since and Named.At are: omitempty leaves a zero time in the JSON. A run
	// anchored before any read answered carries none, and so does one anchored before migration
	// 20261112070503 (PullRequest.StateReadAt says what that means).
	StateReadAt time.Time `json:"stateReadAt,omitzero"`
}

// Move is a move from the head Before to the head SHA, which a push with the same two heads makes.
// Pushed is whether that push is recorded: the move was made by it, it arrived after the move and
// the move spent it, or a chain of several recorded pushes made the move, for which GitHub sends no
// push of its own. Repeats are the pushes of the same two heads that arrived once the move was
// pushed, oldest first and at most 16: each is the push delivered again or the branch moving
// between the two heads again, which only a head's next arrival by that move tells apart.
// An arrival takes one of them for its push only through the head its synchronize says it moved
// from: its sender's when the synchronize names its sender, the oldest otherwise
// (classify.arrivalPushes). A move recorded before these fields existed reads as not
// pushed, with no repeats, so the next push of its two heads is taken as its own, as every such
// push was before.
type Move struct {
	Before  string           `json:"before"`
	SHA     string           `json:"sha"`
	Pushed  bool             `json:"pushed,omitempty"`
	Repeats []ClassifiedPush `json:"repeats,omitempty"`
}

// RunStep is one fact a head run replays: exactly one of a head's arrival (Head, with Before the
// head its synchronize says the branch moved from and Sender the account whose push moved it, each
// empty when the fact named none, and SyncedAt GitHub's clock of the synchronize), a CI settlement
// (Settlement), or a reopen, which starts the CI settlement afresh (Reopened). A step stored
// before Before, Sender or SyncedAt existed reads as naming none, and one a daemon before
// dispatch://INFRA-714 wrote for a read of what the base branch required, for the clearing of the
// head its workflow runs were read at, or for the arrival clock of a head whose red was held,
// reads as a step that replays as nothing: no required set and no held red is left to replay
// (classify.applyStep).
type RunStep struct {
	Head       string      `json:"head,omitempty"`
	Before     string      `json:"before,omitempty"`
	Sender     string      `json:"sender,omitempty"`
	SyncedAt   time.Time   `json:"syncedAt,omitzero"`
	Settlement *Settlement `json:"settlement,omitempty"`
	Reopened   bool        `json:"reopened,omitempty"`
}

// Settlement is a CI settlement of Head, in one of two uses. As a step of a head run (RunStep) it
// is one settlement as the listener reported it (classify.SettlementFor): Statuses are the commit
// statuses it named, in context order and with no stamp of their own (CommitStatus.Head);
// omitempty, so a step stored before the field reads as naming none, and a step of a settlement
// that names none is the same bytes as before it.
//
// As an entry of what a pull request remembers of its settled heads (PullRequest.SettledHeads,
// HeadRun.Settled) it is Head's check fence as the last settlement applied on it left it, the merge
// of every settlement applied on the head rather than one report of the listener's: CheckRuns is
// the run of highest id of each check name, stamped with the head and what it concluded; Failing
// and Cancelled are the names that came to failed and to cancelled, a check GitHub started no run
// of among them; Generation and Snapshot number the settlement in the listener's record; and
// Statuses is the status of latest created_at of each context, stamped with the head. CheckRuns
// is never nil on such an entry: a fence a settlement applied to holds a list
// (classify.ApplySettlement), and a nil one would read as a head never settled. The store keeps
// such an entry in a row of its own rather than as this JSON (settled_heads.go), and reads it back
// as it was put.
type Settlement struct {
	Head       string         `json:"head"`
	CheckRuns  []AttemptRun   `json:"checkRuns"`
	Generation int64          `json:"generation"`
	Snapshot   string         `json:"snapshot"`
	Failing    []string       `json:"failing"`
	Cancelled  []string       `json:"cancelled"`
	Statuses   []CommitStatus `json:"statuses,omitempty"`
}

// PullRequestState is whether a pull request is open, merged, or closed unmerged.
type PullRequestState string

const (
	PullRequestOpen   PullRequestState = "open"
	PullRequestMerged PullRequestState = "merged"
	PullRequestClosed PullRequestState = "closed"
)

// implementationMoveStates are the pull request states that let an issue's implementation move on:
// one open, whose work is still on its way, and one merged, whose work landed. A pull request that
// merged into another issue's branch (PullRequest.MergedIntoIssueBase) is no merge of the issue and
// lets nothing move, and every reader leaves it out with the list. Every place that asks the
// question reads it from here — LetsImplementationMove for the workflow's
// TriggerImplementationReady snapshot (workflow's transition), the notice that tells an architect
// no pull request is there (workflow's pullRequestMissing), the implementer's completion of
// implementing (api's implementationPullRequest) — and the one place that cannot call Go,
// HandedOffWithoutOpenOrMergedPullRequest's SQL, reads the same list as the parameter of its
// `state = any(...)` (implementationMoveSQLStates), beside the same guard on
// merged_into_issue_base, so the query and the predicate cannot drift.
var implementationMoveStates = []PullRequestState{PullRequestOpen, PullRequestMerged}

// implementationMoveSQLStates is implementationMoveStates as the text array
// HandedOffWithoutOpenOrMergedPullRequest passes its query, built once from that same list.
var implementationMoveSQLStates = func() []string {
	states := make([]string, len(implementationMoveStates))
	for i, state := range implementationMoveStates {
		states[i] = string(state)
	}
	return states
}()

// LetsImplementationMove reports whether pr lets an issue's implementation move on
// (implementationMoveStates), which a merge into another issue's branch never does. It is
// nil-safe: no pull request recorded lets nothing move.
func LetsImplementationMove(pr *PullRequest) bool {
	return pr != nil && slices.Contains(implementationMoveStates, pr.State) && !pr.MergedIntoIssueBase
}

// IssueMerged reports whether pr records the issue's own merge: merged, and not into another
// issue's branch (MergedIntoIssueBase), which is no merge of the issue. It is nil-safe: no pull
// request recorded is no merge. Every reader of a recorded PullRequest that asks whether the
// issue's work merged asks it. Three readers hold no PullRequest and spell the same rule over
// their own fields: the merge evidence over a MergeEvidencePullRequest's State and
// MergedIntoIssueBase (mergeEvidenceOf), and the store over the state and merged_into_issue_base
// columns it scans of a row (Postgres.PutPullRequest, clearPullRequests).
func IssueMerged(pr *PullRequest) bool {
	return pr != nil && pr.State == PullRequestMerged && !pr.MergedIntoIssueBase
}

// Mergeability is GitHub's lazily computed verdict for whether a pull request's head can be merged
// into its base without a conflict, decoded from GitHub's nullable `mergeable` field
// (daemon.readIssuePullRequest). "" (the zero value) means the record holds no verdict for its
// head; PullRequest.StateReadAt's doc says when that is.
type Mergeability string

const (
	MergeabilityUnknown     Mergeability = "UNKNOWN"
	MergeabilityMergeable   Mergeability = "MERGEABLE"
	MergeabilityConflicting Mergeability = "CONFLICTING"
)

// MergeState is GitHub's merge state for a pull request's head, read from `mergeable_state` on
// GitHub's /pulls/{number} answer (daemon.readIssuePullRequest). It is kept in GitHub's own
// lowercase spelling rather than one of the daemon's: the state is GitHub's judgement, weighing the
// repository's required checks and reviews, and the daemon only records what it read. "" (the zero
// value) means the record holds no merge state for its head; PullRequest.StateReadAt's doc says
// what that means beside a read time and beside none.
type MergeState string

// The eight states GitHub spells in `mergeable_state`: clean, which GitHub would merge now;
// unstable, where a check that the repository does not require failed; has_hooks, clean on a
// repository whose pre-receive hooks run on the merge; blocked, held by a check or review the
// repository requires; dirty, conflicting with the base; behind, whose base requires the head be
// up to date and it is not; draft; and unknown, which GitHub answers while it is still computing
// the merge.
const (
	MergeStateUnread   MergeState = ""
	MergeStateClean    MergeState = "clean"
	MergeStateUnstable MergeState = "unstable"
	MergeStateHasHooks MergeState = "has_hooks"
	MergeStateBlocked  MergeState = "blocked"
	MergeStateDirty    MergeState = "dirty"
	MergeStateBehind   MergeState = "behind"
	MergeStateDraft    MergeState = "draft"
	MergeStateUnknown  MergeState = "unknown"
)

// Mergeable says whether this is a merge state the issue may advance on. The spec's R1 reads:
// "Mergeable means GitHub's merge state for the head is CLEAN, UNSTABLE (only checks the
// repository does not require failed) or HAS_HOOKS" (dispatch://INFRA-714/spec). unstable counts
// because the only thing it says failed is a check the repository does not require, which is no
// reason to hold the work; has_hooks counts because it is clean on a repository whose pre-receive
// hooks run on the merge. blocked does not count: GitHub holds the head on a check or a review
// the repository itself requires, and GitHub weighs those rules, so this judgement reads no
// rulesets of the daemon's own. The daemon reads the base's rules for its required checks only on
// a read that finds the head conflicting with its base (BaseRules), which R0 decides a confirmed
// conflict on (dispatch://INFRA-4374 R0), not whether a head may advance. dirty, behind, draft and
// unknown are not states GitHub would merge from either.
func (m MergeState) Mergeable() bool {
	return m == MergeStateClean || m == MergeStateUnstable || m == MergeStateHasHooks
}

// HeadChecks is what the read that recorded a pull request's merge state found of its head's
// checks and commit statuses, from GitHub's `statusCheckRollup` of the head commit counted by
// state (PullRequest.HeadChecks): whether any of them was still running then. Unlike the head's
// settlement, which is the last one the daemon applied, it is GitHub's answer at the moment of the
// read. "" (the zero value) means no read gave it for the head the record stands at.
type HeadChecks string

// The three values of HeadChecks: unread; running, a check run of the head QUEUED, IN_PROGRESS,
// PENDING or WAITING, or a commit status PENDING, when GitHub answered; and concluded, none of
// them, or no rollup on a commit with no check or status at all. The rollup's own state is not
// enough: GitHub answers FAILURE as soon as one context fails, while others still run. A status
// GitHub counts EXPECTED, required and never reported, is not running: nothing is under way to
// report it, and the merger's merge names it.
const (
	HeadChecksUnread    HeadChecks = ""
	HeadChecksRunning   HeadChecks = "running"
	HeadChecksConcluded HeadChecks = "concluded"
)

// ProductionCheck is the check of an issue's merge. Its recorded role drives the merged change
// in production and reports what it saw. The record is keyed by issue and OpenedAt (ID).
// Checks of one generation can remain open together, and each counts its looks from one, so
// rows and reports name the check as well as the look. The check copies the repository, pull
// request number and merge commit. Its work is fenced on the check and look, not on the tree
// generation, so clearing the tree's pull requests does not remove the check or its identity.
// Looks counts the checking role's looks, each a wake of its session that ends with a report
// (pass, pending or fail) or at its bound. LookOpen says whether the latest look is running,
// and LookWakeAt says when it woke. Role is written once when the check opens (the project's
// production_check setting) and never read from the configuration again, so a setting changed
// mid-check leaves the open check with the role it started under. LastWakeKind and
// LastWakeDetail are what woke the latest look (the merge, the bound, the agent's own wake) and
// LastWakeAt when; WakeAt is when the check is next looked at — the time the checking agent
// named on a pending report, or the retry of a look nobody reported — and is nil when neither
// stands. Last marks the bound's look, after which no look starts. A closed check has ClosedAt
// and its Outcome. FailedLooks counts the looks in a row whose checking role's claim failed, in
// the look or after it ended, since the role last reported a look: what the next look's backoff
// doubles by (workflow.failedLookRetry), and 0 again once a look is reported.
type ProductionCheck struct {
	Issue   string
	Project string
	Tree    string
	Repo    string
	Number  int
	// MergeSHA is the merge commit the check's agent looks for in production, copied from the
	// pull request's record. It is empty for a pull request merged before the daemon recorded
	// merge commits, and nothing fills it later: the look's task says the commit is unknown and
	// the agent reads it from GitHub (workflow.checkTask).
	MergeSHA string
	OpenedAt time.Time
	// BoundAt is when the whole check is bound: the check's last look starts then
	// (config.Config.ProductionCheckBound after OpenedAt).
	BoundAt        time.Time
	Role           claim.Role
	Looks          int
	LookOpen       bool
	LookWakeAt     *time.Time
	LastWakeKind   string
	LastWakeDetail string
	LastWakeAt     *time.Time
	WakeAt         *time.Time
	Last           bool
	ClosedAt       *time.Time
	Outcome        CheckOutcome
	FailedLooks    int
	// RelookSeq is the Dispatch sequence of the event that opened the check's newest look after a
	// close not_run, 0 for none: a redelivered event of that sequence opens no second look.
	RelookSeq int64
	// Generation is the issue generation the check belongs to. A hand-over that carries the
	// run moves its checks to the new generation but preserves OpenedGeneration. Zero binds
	// no generation: a check opened before this column runs as it did then but never meets
	// the close's production term.
	Generation uint64
	// Task is the task whose merge opened the check, empty when no task is recorded.
	Task string
	// LookID is the secret id of the current look: only the look's own task gives it to the
	// checking role, and the role's report of the look gives it back (workflow's startLook makes
	// it with crypto/rand's Text). LookIDLook and LookIDOpenedAt are the look number and the check
	// instance (OpenedAt) the id was made for. An older binary writes none of the three, so its
	// write of a later look, or of the check a later merge opens, leaves them as they were: the id
	// names the current look only while both still name it (CurrentLookID).
	LookID         string
	LookIDLook     int
	LookIDOpenedAt time.Time
	// OpenedGeneration is the issue's generation when workflow.openCheck opened the check. It is
	// the fallback where Generation is 0: workflow's checkGeneration reads Generation first and
	// this field only for a check with none, so after a hand-over that carried the run it still
	// names the run the check opened in. It is zero for a check an older binary opened or wrote,
	// until RepairOpenChecks gives an open check one; a closed check of that binary keeps zero.
	OpenedGeneration uint64
}

// Open says whether the check is still open: no look has closed it.
func (c ProductionCheck) Open() bool { return c.ClosedAt == nil }

// OfMerge says whether the check is of merge. Legacy snapshots can omit the commit.
func (c ProductionCheck) OfMerge(merge Merge) bool {
	if c.MergeSHA != "" && merge.SHA != "" {
		return sameCommit(c.MergeSHA, merge.SHA)
	}
	return c.MergeSHA == merge.SHA && c.Number == merge.Number
}

// CountsFor says whether the check is the check of merge on run generation that the close's
// production term counts (productionTerm): one of that generation, never 0, which binds none, and
// of that merge (OfMerge). The workflow's opening of the check of an issue in verifying, whose
// close waits on that term, passes over only such a check (workflow's checkStands). The two read
// this one rule, so a check the opening passes over is one the term counts, and the close never
// waits on an opening that nothing makes.
func (c ProductionCheck) CountsFor(generation uint64, merge Merge) bool {
	return c.Generation != 0 && c.Generation == generation && c.OfMerge(merge)
}

// ID is the check instance's identity as an event id spells it: OpenedAt as microseconds since
// the Unix epoch. OpenedAt rather than a counter because the record has no other field a later
// merge of the same issue does not reuse (the looks start at one again, the pull request may be
// the same); microseconds because that is the precision Postgres keeps a timestamptz at, so the
// value the engine opened the check with (workflow.openCheck truncates its clock to it) and the
// one every later read returns spell the same id, whatever location either carries.
func (c ProductionCheck) ID() string { return strconv.FormatInt(c.OpenedAt.UnixMicro(), 10) }

// NamedBy reports whether openedAt identifies this check. A zero opening from an older look
// can identify only an unbound check, of generation zero.
func (c ProductionCheck) NamedBy(openedAt time.Time) bool {
	if openedAt.IsZero() {
		return c.Generation == 0
	}
	return openedAt.Equal(c.OpenedAt)
}

// CurrentLookID is the look id of the check's current look: LookID when it was made for this look
// of this check instance (LookIDLook is Looks, and LookIDOpenedAt is the instant OpenedAt is, as
// NamedBy compares them), and "" otherwise. An older binary writes none of the look id's columns,
// so after a rollback (docs/kubernetes.md, "Rolling back the release whose look report gives its
// look id") the record can hold the id of a look that a later look replaced, or of the check that
// a later merge replaced. Such an id names no look (R6 of dispatch://INFRA-3518): the look has no
// id of its own, and workflow.Engine.RepairOpenChecks says when the boot gives it one.
func (c ProductionCheck) CurrentLookID() string {
	if c.LookID == "" || c.LookIDLook != c.Looks || !c.LookIDOpenedAt.Equal(c.OpenedAt) {
		return ""
	}
	return c.LookID
}

// CheckOutcome is how a production check closed; "" while it is open.
type CheckOutcome string

const (
	// CheckRecorded is a look's pass: the check's own role drove the change in production and
	// recorded it on the pull request.
	CheckRecorded CheckOutcome = "recorded"
	// CheckDefect is a look's fail: the change misbehaved in production, asked about in a Dispatch ask.
	CheckDefect CheckOutcome = "defect"
	// CheckNotRun is a check that closed with no look that could see the change in production:
	// the last look reported pending, or a look could not run.
	CheckNotRun CheckOutcome = "not_run"
)

// DesignStep names one document of the root issue, and a deployment's design gate is the list of
// steps it holds the tree's work on. DesignStepCriteria names the issue's Verification document,
// and DesignStepSpec its primary document. The record keeps one DesignGate for each step a root
// registers, keyed by the issue and the step: each step the deployment gates, and criteria where
// its architect registers the Verification document beside a deployment that gates spec alone of
// the two (TreeSteps).
//
// The type lives in this package rather than beside the `gates.design` list that declares it,
// because internal/classify answers the questions the steps raise and may import no package of
// this module but this one (TestClassifyImportsArePure in internal/textcheck, which reads
// internal/classify's source).
type DesignStep string

const (
	// DesignStepCriteria is the root issue's Verification document.
	DesignStepCriteria DesignStep = "criteria"
	// DesignStepSpec is the root issue's primary document, the one document the gate held before a
	// deployment could name a list of steps.
	DesignStepSpec DesignStep = "spec"
)

// DesignSteps is every step, in the order a deployment that gates both takes them: the criteria
// first, then the spec they judge. The `decisions` step is gone, since a person's decisions are
// nodes of the spec (`gates.design` refuses it by name, config's readDesignSteps).
var DesignSteps = []DesignStep{DesignStepCriteria, DesignStepSpec}

// OrSpec is step itself, and DesignStepSpec when step is empty. A fact, a request or a row built
// with no step is of the spec step: spec is the step every deployment requires — `root-issues`
// resolves to it alone, and a deployment that gates nothing still holds its row — so a reader
// that defaults asks for the row the writers write (Postgres.PutGate, which defaults the same
// way). Every place that reads a step which may be empty asks this, so the rule is written once.
func (step DesignStep) OrSpec() DesignStep {
	if step == "" {
		return DesignStepSpec
	}
	return step
}

// Valid says whether step is one of DesignSteps. The stored columns admit `decisions` as well, a
// step this refuses: the store keeps the rows an earlier release wrote of it and hands none of them
// to a reader (Postgres.GatesOf).
func (step DesignStep) Valid() bool {
	return slices.Contains(DesignSteps, step)
}

// Document is the document of its issue the step records, as a refusal or a task names it: the
// words the architect's own guide uses for the steps (skill://legion-architect/references/
// design-gate.md, "Which steps are gated"). The caller supplies the possessive it needs - the
// issue's, or the architect's own.
func (step DesignStep) Document() string {
	if step == DesignStepCriteria {
		return "Verification document"
	}
	return "primary document"
}

// StepNames is the names of steps, in their order, for a caller that joins them into a sentence or
// hands them to Dispatch. It is never nil, so a hand-off that writes JSON writes an empty list
// rather than null.
func StepNames(steps []DesignStep) []string {
	names := make([]string, len(steps))
	for i, step := range steps {
		names[i] = string(step)
	}
	return names
}

// StepWords is the step names as a refusal spells them: each quoted, the last after "or".
// Every refusal of a value that is not one of them - the `gates.design` list a config file names,
// the step list a daemon answers the controller with - says this, so no refusal spells the names
// of its own.
func StepWords() string {
	quoted := StepNames(DesignSteps)
	for i, name := range quoted {
		quoted[i] = "'" + name + "'"
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " or " + quoted[len(quoted)-1]
}

// DesignGate records the current document version, the version a human approved, if any, with
// where Dispatch recorded that approval (ApprovedMark, zero when the read that carried it gave
// none), and the changes request the architect has been told of, if any: its document version, the
// reviewer's reason and the review's place in the issue's Dispatch event log (ToldChangesMark,
// zero the same way). A re-read of that same changes request, by a later registration or the gate
// seed, tells the architect nothing new; another review does, even at that version with that
// reason. An approval clears the told record and a changes request clears the approval, so the two
// marks never stand together: the one that is set is the gate's newest applied review
// (classify.LatestReview).
//
// A step can also stand open on an ancestor's approval rather than on a person's approval of the
// issue's own document (dispatch://INFRA-3320, R1 to R3), or wait, closed, on an ancestor's open
// approval request: Basis records either. While a basis stands, ApprovedVersion is the version the
// root registered and ApprovedMark is empty, so every reader of whether the step is open
// (GateOpen) reads it open with no rule of its own; a person's approval of an earlier version of
// the issue's own document is held apart in KeptPerson, and every reader that names a person's
// approval reads ApprovedByPerson rather than ApprovedVersion. The transitions are written once,
// in gate_basis.go (OpenOnBasis, PendOnBasis, OpenPendingBasis, CloseBasis, EndPendingBasis) and
// in classify.ApplyDesignGateEvent, and no caller sets the three fields itself.
//
// A row also records Dispatch's verdict on whether the approval of its document stands
// (dispatch://INFRA-6065, R2). It is in hash mode while Verdict is set and in version mode while
// Verdict is nil, which is every row the daemon wrote before that migration and every row a
// Dispatch that sends no digest leaves. In version mode the gate opens on an approval of its
// latest version, as above; in hash mode it opens on Dispatch's verdict for the latest version
// whatever version the approval is of, and reads closed while a newer version owes its digest
// (GateOpen, DigestOwed). ToldOpen keeps, in hash mode, the standing the daemon last told, which
// such a version leaves as it was (ToldStanding).
type DesignGate struct {
	Issue string
	// Step is the document of Issue this gate holds, and the second half of the record's key: one
	// issue holds one gate for each step its deployment gates.
	Step               DesignStep
	ArtifactID         string
	LatestVersion      int
	ApprovedVersion    *int
	ApprovedMark       EventMark
	ToldChangesVersion *int
	ToldChangesReason  string
	ToldChangesMark    EventMark
	// EverOpened records that the step has not held the tree's first release in this generation
	// of the issue: the gate's document version was approved at some point, by a human or by the
	// ancestor's approval a basis opened it on, whether or not the gate stands open now, or the
	// step joined the tree after that release — a Verification document its architect registered
	// as criteria once the spec had opened the tree (workflow's gateRegistered), which that
	// release never waited on. Nothing else remembers it: classify.DesignGateOpen is
	// point-in-time, reading the approval against LatestVersion as both stand, and a changes
	// request clears ApprovedVersion, so a gate that opened and was sent back reads exactly like
	// one that never opened. Under the children-first rule a root stays at admitted while its
	// children run, which is the state the later rule must tell from a root still waiting for its
	// first approval. It lives on the gate row rather than on the issue because a re-admission's
	// clear deletes the gate (Store.ClearTreeGeneration), and a re-admitted root's architect
	// writes its spec again: the mark belongs to the generation whose release it records.
	EverOpened bool
	// Basis is the ancestor's approval the step stands open on (OnBasis), or, while its Pending is
	// set, the ancestor's approval request the step waits on with the step closed
	// (PendingOnBasis). It is nil for a step no basis opened or waits on, which is every step
	// registered without one, and for a step whose basis has ended.
	Basis *GateBasis
	// KeptPerson is a person's approval of an earlier version of the issue's own document, held
	// apart while a basis stands, so no reader shows that person's review beside a version they
	// did not approve. It is what the step falls back to when the basis ends (CloseBasis), and nil
	// whenever no basis stands.
	KeptPerson *PersonApproval
	// RestsOn is every ancestor a basis has opened this step on in this generation, in the order
	// the bases first opened it, nil for a step no basis has opened: each ancestor's sign-off waits
	// on the issue from then until the generation ends, whether the step is open or closed later
	// (R8), so a root that rests on a far ancestor and then registers on a nearer one rests on
	// both. Only a re-admission takes them away, by clearing the generation's rows, and
	// Store.PutGate keeps each one written. A step pending on an ancestor rests on that ancestor
	// through its basis instead, and stops resting on it when the wait ends without opening
	// (RestsOnIssue).
	RestsOn []string
	// BasisMoves is how many times the step's basis has moved in this generation: a basis set on a
	// step that had none, a change of the ancestor, its document, the version or the request a
	// pending basis waits on (an opening on the person's answer included), and the end of a basis.
	// Store.PutGate counts each write that makes such a move and no other, and a write never sets
	// it; a re-admission clears it with the generation's rows. It is the row's own reading of
	// whether its basis has moved, which a register_gate fact's id names (api's gateRegister), so a
	// call made again over a step whose basis a registration moved since is a fact of its own, and
	// one made again over a step whose basis its first attempt left as it was is not. It is no count
	// of changes requests: a person's changes request on the basis document moves no basis (R3).
	BasisMoves int
	// Verdict is Dispatch's verdict on the approval of the document (GateVerdict): nil while the
	// row is in version mode, set while it is in hash mode. The transition function moves a row
	// between the two modes on what each fact carries.
	Verdict *GateVerdict
	// ApprovedDigest is the approved_sha256 an artifact.digest named for the approval the row
	// holds, "" where none did. It is for a reader only: the daemon decides nothing from it, and
	// Store.PutGate writes it only with an approval.
	ApprovedDigest string
	// ToldOpen is, in hash mode, whether the step read open when the daemon last told the tree's
	// standing (Departure D1 of dispatch://INFRA-6065): a version that owes its digest leaves it
	// as it was, so a fill window tells nothing. It is nil in version mode, where the told
	// standing is GateOpen, and Store.PutGate writes it only with a verdict (ToldStanding).
	ToldOpen *bool
	// Carried says the row is a copy the re-admission's carry brought from an old root's gate
	// (admit's carriedGate, Departure D3), on the old root's document, whose events arrive keyed
	// by that root; false on every step registered on the issue's own document. The migration
	// that added it marked each copy it found by the hand-over that carried it.
	Carried bool
}

// GateVerdict is Dispatch's verdict on whether the approval of a gate's document stands for one
// version of it (dispatch://INFRA-6065, R2), as the newest fact that gave one carried it: an
// artifact.digest, a review at or above the gate's latest version in hash mode, or a read of
// Dispatch whose approval carried digest_owed false.
type GateVerdict struct {
	// Version is the newest version of the document Dispatch gave a verdict for
	// (design_gates.latest_digest_version). Below the gate's LatestVersion, the newer version
	// owes its digest (DigestOwed).
	Version int
	// Current is that verdict: whether the approval stands for Version
	// (design_gates.approval_current).
	Current bool
	// Digest is Version's content_sha256 where the fact named it, "" otherwise
	// (design_gates.latest_digest). It is for a reader only: the daemon decides nothing from it.
	Digest string
	// Mark is where the fact that gave the verdict stands in Dispatch's order
	// (design_gates.latest_digest_seq and latest_digest_at): the digest event's own mark, the
	// review's, or a read's verdict mark.
	Mark EventMark
}

// GateBasis is an ancestor's approval that a step of a root stands open on, or the ancestor's
// approval request the step waits on while Pending is set: what the root's architect registered
// (register_gate's basis) and the daemon's own time of that registration.
type GateBasis struct {
	// Issue is the ancestor, and ArtifactID its primary document.
	Issue      string
	ArtifactID string
	// Version is the ancestor's latest version when the root registered, whose approval by a
	// person Dispatch reported standing for it (dispatch.Approval.Stands): the version that person
	// approved, or, with a Dispatch that sends a digest verdict, a later version Dispatch reported
	// that approval current for (dispatch://INFRA-6065, R5), so it names no version a person
	// approved. While pending, it is the version the open request asks a person to approve.
	Version int
	// Approval is where Dispatch recorded the person's approval that stands for Version in the
	// ancestor's own event log, and Approver who gave it as Dispatch names an actor
	// (`user:<login>`). Both are zero while the basis is pending. The mark is a place in another
	// issue's log than the root's own reviews, so no rule compares the two (classify.LatestReview
	// reads KeptPerson instead).
	Approval EventMark
	Approver string
	// Serves is the ancestor's requirement references the root's checks serve, as the
	// registration named them (`dispatch://<KEY>/spec#b-<id>@v<N>`); nil for none.
	Serves []string
	// Reason is the architect's reason for the registration, and Session the architect session
	// that made it.
	Reason  string
	Session string
	// RegisteredAt is the daemon's own time of the registration: the moment the waiting line
	// takes for a step a basis opened (TreeGate.OpenedAt). A registration of the same step again on
	// the same basis, standing open or pending on the same request at the same version, keeps the
	// first one's time, so that moment does not move (workflow's registeredBasis). It is never zero
	// (Store.PutGate refuses a basis without it).
	RegisteredAt time.Time
	// RootVersion is the version of the issue's own document the registration stood at
	// (Departure D2 of dispatch://INFRA-6065): the latest version the gate held when the basis
	// was set (OpenOnBasis, PendOnBasis), or, for a pending basis a person's approval of the
	// request opened (OpenPendingBasis), the version that pending registration stood at. A
	// version of that document that owes its digest raises the gate's LatestVersion and leaves
	// the basis, so nothing else on a pending row keeps it; a step open on the basis keeps it as
	// its ApprovedVersion too, which is where RegisteredRootVersion reads it for such a
	// step. It is 0 on a basis written before the migration that added it.
	RootVersion int
	// Pending is the open approval request the step waits on, nil for a basis that stands.
	Pending *PendingBasis
}

// PendingBasis is the ancestor's open approval request a step waits on: Ask is its id, which the
// request's close finds the step by (Store.GatesByPendingAsk).
type PendingBasis struct {
	Ask string
}

// PersonApproval is a person's approval of one version of an issue's own document and where
// Dispatch recorded it in that issue's event log (DesignGate.ApprovedByPerson,
// DesignGate.KeptPerson).
type PersonApproval struct {
	Version int
	Mark    EventMark
}

// SpecGate is the DesignStepSpec row of gates, nil when the issue holds none. Every reader that
// still asks one question of one gate takes this entry: a deployment resolves `root-issues` to the
// single step spec, so that row is the gate those readers mean.
func SpecGate(gates map[DesignStep]DesignGate) *DesignGate {
	gate, ok := gates[DesignStepSpec]
	if !ok {
		return nil
	}
	return &gate
}

// RootAsk is the daemon's mirror of Dispatch's state of one ask of a root, written from the ask's
// own events alone. Each part has a fence of its own, the issue's event sequence of the newest
// event that gave it, so an older event changes none of that part and the same events in any order
// leave the same row: Open is fenced by Seq (0 while no event has said whether the ask is open),
// WaitingOn by WaitingOnSeq, and ClosedBy by ClosedSeq.
//
// WaitingOn is the turn Dispatch's own rule gives the ask after its newest event that names one
// ("" when none has, which on an open ask is the person's: an ask opens on it): a reply's turn, the
// person's for a reply on a closed ask (Dispatch takes the newest reply's turn, and a reply on a
// closed ask records none, so the person's), the person's for a hand-back, and the agent's for a
// version that moved an approval request past the version handed to the person. A close names no
// turn, so a closed ask keeps it, and an ask Dispatch's settlement restores reopens on it. ClosedBy
// is who made the ask's newest close, at ClosedSeq, kept when the ask reopens: a reply on a closed
// ask says it is closed but not who closed it, so a closed row whose close has not arrived yet has
// no ClosedBy, and one reopened and closed again by such a reply shows the earlier close until the
// later one arrives. Kind (AskQuestion, AskApproval, "" until an event names a kind this daemon
// knows), Artifact (the document an approval request asks a person to approve, "" for a question)
// and ByTree (a session of the root's tree opened it) are facts of the ask, kept whatever order its
// events arrive in. A design gate's approval request is an approval row whose Artifact is the
// gate's document: the mirror needs no binding to know it. PersonAnswerSeq is the newest answer of
// the ask by a person, and PersonSeq the newest other act of a person that would answer a root
// waiting on that person (workflow's personAct); PersonActSeq is the newest of the two that does.
//
// Decline is a person's decline to answer the ask, nil where nobody declined it: the resume
// prints Dispatch's own words and the person's note from it (workflow's resumeTask), so the
// daemon keeps no copy of those words and the two packages cannot drift apart. A decline is a
// fact of the ask, kept whatever order its events arrive in, and nothing takes it off the row:
// the question was closed with no answer, and no later event of that ask says otherwise, since
// Dispatch refuses every transition of a resolved ask and its settlement restores a retracted
// ask alone.
type RootAsk struct {
	Issue           string
	Ask             string
	Kind            string
	Artifact        string
	Open            bool
	Seq             int64
	WaitingOn       string
	WaitingOnSeq    int64
	ClosedBy        string
	ClosedSeq       int64
	ByTree          bool
	PersonSeq       int64
	PersonAnswerSeq int64
	Decline         *AskDecline
}

// AskDecline is a person's decline to answer an ask, which Dispatch records as the resolution
// kind `declined`: Note is the person's own note ("" where they wrote none) and Words the
// sentences Dispatch wrote beside it for the asking agent (Dispatch's model.DeclineDispatchWords),
// each as Dispatch recorded it. The two are one value because they are one act: a reader asks
// whether a decline is there, not whether three fields agree. It travels whole, from the
// Dispatch event (intake's DispatchAskClosed) through the mirror row (RootAsk.Decline) to the
// task the root's architect resumes with.
type AskDecline struct {
	Note  string
	Words string
}

// The ask kinds the mirror knows (RootAsk.Kind): an ordinary question, and the approval request
// of a document (a design gate's request among them).
const (
	AskQuestion = "question"
	AskApproval = "approval"
)

// Who closed an ask (RootAsk.ClosedBy).
const (
	ClosedByPerson     = "person"
	ClosedByTree       = "tree"
	ClosedBySettlement = "settlement"
	ClosedByOther      = "other"
)

// WithHuman says whether the ask is open and waits on the person.
func (a RootAsk) WithHuman() bool { return a.Open && a.WaitingOn != "agent" }

// GateRequestOf says whether the ask is an approval request of one of gateArtifacts, the
// documents design gates of the root are registered on. A root holds one gate for each step its
// deployment gates, so a caller that means one step passes that step's document alone.
func (a RootAsk) GateRequestOf(gateArtifacts ...string) bool {
	if a.Kind != AskApproval || a.Artifact == "" {
		return false
	}
	return slices.Contains(gateArtifacts, a.Artifact)
}

// PersonActSeq is the newest act of a person on the ask that would answer a root waiting on that
// person, 0 for none: every act PersonSeq records, and an answer of the ask unless it is an
// approval request of one of gateArtifacts, the documents the root's design gates are registered
// on (none for a root with no gate), whose answer is a review that answers through its own
// artifact.* event. It reads the row's own facts and those documents as they stand, so it gives
// the same whatever order the ask's events, the gates' registrations and their reviews arrive in.
func (a RootAsk) PersonActSeq(gateArtifacts ...string) int64 {
	if a.GateRequestOf(gateArtifacts...) {
		return a.PersonSeq
	}
	return max(a.PersonSeq, a.PersonAnswerSeq)
}

// Question says whether the ask is an ordinary question (AskQuestion): an approval request, and
// an ask no event has named a kind this daemon knows of, are not.
func (a RootAsk) Question() bool { return a.Kind == AskQuestion }

// Slot is an active admission slot.
type Slot struct {
	Issue      string
	Index      int
	AdmittedAt time.Time
	// WaitsSince is when the holder began to wait on another issue while it keeps the slot
	// (blockers.KeptWaits), and nil while it waits on none or where the record holds no such
	// time. The admission pass writes it when the holder's waits go from none to some and clears
	// it when they end (Store.MarkSlotWait), on a row of slot_waits that goes with the slot's.
	// PutSlot never writes it.
	WaitsSince *time.Time
}

// OutboxRow is one effect that has not yet been completed. A claimed row carries a non-empty
// lease token and its expiry; callers must present that exact token to finish or retry it.
type OutboxRow struct {
	ID   int64
	Kind OutboxKind
	// Issue is the issue the effect belongs to. A project-level row carries the bare project key
	// instead — the deployment's gated-steps publish, which belongs to no issue, and a project
	// pause's stop of a claim of another project's issue (SuperviseRequest.Issue) — and the same
	// split_part(issue, '-', 1) that scopes an issue's row to its own daemon answers that key
	// itself, since a project key holds no hyphen.
	Issue      string
	Payload    json.RawMessage
	Attempts   int
	NextAt     time.Time
	LastError  string
	CreatedAt  time.Time
	LeaseToken string
	LeaseUntil *time.Time
	// HeldByPause is the id of the project pause that held the row, and 0 for a row no pause
	// held. The resume writes it, in its own transaction, on every row the pause it ends holds
	// (Postgres.MarkPauseHeldRows), whatever the row's kind or due time, and nothing else writes it:
	// a row that runs after the resume carries it, so the wake the row takes of a released role
	// is that pause's held wake (internal/daemon's wakeForDelivery, store.Store.TakePodWake).
	HeldByPause int64
	// AwaitsPodSince is the row's awaits_pod_since: where the row's last try ended in a wait for
	// the issue's pod, the moment the first try of that wait ended, and nil otherwise
	// (Postgres.RetryOutbox writes it, pods.StartWaitsForPodSQL reads it).
	AwaitsPodSince *time.Time
	// StateSeq, StateAt and StateTx are a state row's sequence, time and transaction (LaneState),
	// which the row takes when the transaction that inserted it commits (the commit trigger of
	// migration 20261126163320_state_events): the project's next sequence, the time every state
	// row of that transaction shares, and that transaction's id. They are zero on a row of any
	// other kind, and on a state row read inside the transaction that inserted it.
	StateSeq int64
	StateAt  time.Time
	StateTx  int64
}

// StatePublication is a project's counter of its state events (state_publication, migration
// 20261126163320_state_events): Seq, the sequence of the newest state row the project's daemon
// committed, and StateID, the id of the store those events are counted in. The commit trigger
// makes StateID once, at the project's first state row, and nothing changes it after; a reader
// applies only the messages that carry its starting point's id (api.DaemonInfo.StateID). Seq is 0
// and StateID empty while the project has no state row.
type StatePublication struct {
	Seq     int64
	StateID string
}

// Handover is a root linger's pending move of one child to an independent tree. It persists from
// the decision until the daemon-authored Dispatch event consumes or rejects it.
type Handover struct {
	Issue      string
	Tree       string
	Generation uint64
	Cancelled  bool
}

// HandOverHolds says whether a hand-over's status write (HandOverStatusRow, write) still holds its
// fence over the records read in one transaction: the child issue still in the tree its hand-over
// record names, that record (handover) uncancelled and of the tree and linger the write names, and
// the tree's root lingering at that generation. A record the read found none of (nil) holds
// nothing. The daemon's executor reads it before the write; intake enforces the durable fence
// again when the write's event arrives.
func HandOverHolds(issue, root *Issue, handover *Handover, write StatusWrite) bool {
	return issue != nil && handover != nil && !handover.Cancelled && root != nil && issue.Tree == handover.Tree &&
		handover.Tree == write.HandOverTree && handover.Generation == write.HandOverLinger && root.LingersAt(handover.Generation)
}

// ReleaseRetry is the bounded wait for a released todo child whose parent event has not reached the
// daemon yet. A changed Dispatch sequence begins a fresh bounded attempt.
type ReleaseRetry struct {
	Issue     string
	Sequence  int64
	Attempts  int
	NextAt    time.Time
	Exhausted bool
}

// HandedOverRoot is a root a hand-over created: the generation at which the child became a root of
// its own, carrying its phase, phase rows and pull request, and whether its old root's gate came
// with them.
type HandedOverRoot struct {
	Issue       string
	Generation  uint64
	GateCarried bool
}

// DispatchIssueRow is one row of the daemon's copy of Dispatch's issues: what the readings of
// Dispatch said about an issue of the project, whether or not the daemon records the issue itself.
// Each of its five values, Status, Parent, Blockers, Labels and Rank, is the one shown by the
// reading of the highest sequence that carried it, the first such reading where two share that
// sequence, and keeps that reading's sequence beside it in the table (PutDispatchIssue); Seq is
// the highest sequence of any reading the row took. Blockers are the keys the issue waits on, in
// Dispatch's own order, Parent the key of its Dispatch parent ("" for none), Labels its labels and
// Rank its board rank. A value no reading has written holds its column's default: "", no parent,
// or no keys or labels. ClaimedBy is who Dispatch showed holding the issue's claim, `<kind>:<id>`
// ("" for nobody), and ClaimSeq the sequence of the reading that showed it, 0 when none has. The
// claim is kept apart from the row, with a fence of its own, since a claim event says nothing of
// the issue's values and may arrive before the issue's first reading (PutDispatchClaim).
type DispatchIssueRow struct {
	Key       string
	Project   string
	Status    string
	Blockers  []string
	Seq       int64
	ClaimedBy string
	ClaimSeq  int64
	Parent    string
	Labels    []string
	Rank      string
}

// Carried is one value a reading of Dispatch carries; its zero value is a value the reading does
// not carry, which the write leaves as the copy holds it.
type Carried[T any] struct {
	Value   T
	Carried bool
}

// Carry is value, carried.
func Carry[T any](value T) Carried[T] { return Carried[T]{Value: value, Carried: true} }

// DispatchReading is one reading of a Dispatch issue at Seq, the sequence Dispatch had run to when
// it was read: the values it carries, and the claim it showed (ClaimSeq above zero). Applied says
// the reading is an issue fact the daemon applies through its handlers — an issue event, or a view
// intake let through — rather than a reading that decides nothing: a listing, the periodic turn's
// re-read, or the release's read of the children it adopts.
type DispatchReading struct {
	Key, Project string
	Seq          int64
	Status       Carried[string]
	Parent       Carried[string] // Value "" is Dispatch showing no parent
	Blockers     Carried[[]string]
	Labels       Carried[[]string]
	Rank         Carried[string]
	ClaimedBy    string
	ClaimSeq     int64
	Applied      bool
}

// Store contains only transactional operations. The caller owns each transaction so intake can
// atomically deduplicate an event, update the record, and enqueue all of its effects.
type Store interface {
	MarkProcessed(ctx context.Context, tx pgx.Tx, source, eventID string) (fresh bool, err error)
	// Processed reports whether source's event eventID is already marked (MarkProcessed), for a
	// caller that must read the mark rather than take it: a catch-up that finds itself superseded
	// reads whether it published what it named before deciding to forget it or hand it over.
	Processed(ctx context.Context, tx pgx.Tx, source, eventID string) (bool, error)
	Issue(ctx context.Context, tx pgx.Tx, key string) (*Issue, error)
	Issues(ctx context.Context, tx pgx.Tx) ([]Issue, error)
	// LiveIssues is every record of project that is not finished, by key: each not in phase done,
	// each set back to todo, and each done one that still holds a slot. It is what admission and
	// every per-fact read take, so a fact's cost does not grow with the done records a project
	// keeps; a done record is read only by key (Issue, IssuesOf) or by tree (TreeIssues).
	LiveIssues(ctx context.Context, tx pgx.Tx, project string) ([]Issue, error)
	// IssuesOf is the record of each of keys that is an issue of project, by key, leaving out a key
	// with no record; no keys read nothing.
	IssuesOf(ctx context.Context, tx pgx.Tx, project string, keys []string) ([]Issue, error)
	// IssuesByKey is the record of each of keys, whatever its project, by key, leaving out a key
	// with no record; no keys read nothing. It is Issue for many keys in one query.
	IssuesByKey(ctx context.Context, tx pgx.Tx, keys []string) ([]Issue, error)
	// AncestorsOf is the record of each of keys and of every issue above it on the chain of
	// recorded parents, by key, for the issues of project; it walks the chain in one query
	// whatever its depth. It is what the waiting line's pass reads of the issues its live read
	// leaves out, so the one chain walk (Ancestors) crosses a parent already done. No keys read
	// nothing.
	AncestorsOf(ctx context.Context, tx pgx.Tx, project string, keys []string) ([]Issue, error)
	// QueuedRootsUnder is every labelled todo root whose Ancestry holds key, by key: the roots the
	// waiting line may hold under a live root on a chain key is on (Waiting), whose Ancestry an
	// event of key reads again.
	QueuedRootsUnder(ctx context.Context, tx pgx.Tx, key string) ([]Issue, error)
	// QueuedMergeForwardAsk says whether the outbox still holds a merge-forward ask of head to role
	// on issue (MergeForwardMessage, MergeForwardAsk): a row whose end has not landed, which the
	// ready of a launch leaves the ask to, since that end tells a later launch the row did not
	// reach (workflow's MergeForwardAskEnded).
	QueuedMergeForwardAsk(ctx context.Context, tx pgx.Tx, issue string, role claim.Role, head string) (bool, error)
	// QueuedConflictNotice says whether a row of the conflict notice to owner about the conflict
	// queued for issue is still in the outbox: a role_message row carrying conflict, compared by its
	// named fields - owner, generation, phase, repository, number and head - and not by its
	// launch, so a row any launch was sent leaves a later send to that row (workflow's
	// tellConflictAgain), as QueuedMergeForwardAsk does for an ask.
	QueuedConflictNotice(ctx context.Context, tx pgx.Tx, issue string, owner claim.Token, conflict ConflictDelivery) (bool, error)
	// PutConflictNotice writes the delivery state on issue's pull request numbered number at the
	// recorded head under the fact lock, without reading or replacing the rest of the pull request
	// or writing any other pull request of the issue. The number names the row, since two task rows
	// of an issue can stand at the same head.
	PutConflictNotice(ctx context.Context, tx pgx.Tx, issue string, number int, notice ConflictNoticeState) error
	// SlottedIssues is the record of each issue of project that holds an admission slot, in slot
	// order, in one read: another project's slot in the shared table, and every issue holding no
	// slot, are left out of the read rather than of the caller's loop.
	SlottedIssues(ctx context.Context, tx pgx.Tx, project string) ([]Issue, error)
	// PutIssue writes issue, refusing one without its repository, default branch or GitHub's
	// spelling of the repository, and one whose GitHub spelling names another repository. It never
	// moves those three on a recorded issue, whatever the copy it is given holds: an observation
	// prepared before a correction writes no old repository back. CorrectIssueRepository is what
	// moves an issue onto another repository, and this release's rename pass writes a configured
	// rename's new name on a recorded issue through RenameIssueRepository beside it, which
	// dispatch://INFRA-3532's own change removes. It refuses a copy read for one task of the
	// issue's plan (Issue.ViewTask), whose phase is that task's: the workflow writes such a copy
	// as the issue (workflow's putScope).
	// It neither writes nor clears the merge snapshot (Issue.Merge): a whole new record of the
	// issue keeps it.
	PutIssue(ctx context.Context, tx pgx.Tx, issue Issue) error
	// BindSlot records an effective approval, or marks that approval as owing a slot again.
	BindSlot(ctx context.Context, tx pgx.Tx, issue string, binding SlotBinding) error
	// ClearSlotBinding ends the approval's claim to a slot.
	ClearSlotBinding(ctx context.Context, tx pgx.Tx, issue string) error
	// ClearSlotOwed marks an approval whose slot has been accounted for.
	ClearSlotOwed(ctx context.Context, tx pgx.Tx, issue string) error
	// MarkIssueMoved records at as when the daemon last saw key move (Issue.MovedAt), the one
	// writer of that column: the write sites hand it the fact's own moment, and PutIssue names the
	// column nowhere, so no stale copy of an issue can write a movement away.
	//
	// It is monotone — a time at or before the recorded one writes nothing — because the facts
	// that move an issue are not delivered in the order they were made: a GitHub webhook held up
	// behind a redelivery, or a boot that applies a listing beside live events, would otherwise
	// take the record back to an older moment and make a tree read as quieter than it is. An
	// unrecorded key matches no row and writes nothing, which is what a fact of an issue the
	// daemon does not run must do.
	MarkIssueMoved(ctx context.Context, tx pgx.Tx, key string, at time.Time) error
	// MarkHoldBegan records at as when key's hold began (Hold.Since), on its row of issue_holds,
	// replacing the time of any hold before it. It is the one writer of that row, and its callers
	// are the engine's four moves into held (workflow's holdBegan): a failed claim's hold
	// (claimFailed), the stop of a task (stopTask), a parent's hold before its retro
	// (holdBeforeRetro) and the move of a task that leaves the issue held for another task's hold
	// (arrive), each in the transaction that writes the hold. A write that keeps an issue already
	// held in held does not call it, so the hold keeps the moment it began. PutIssue names the row
	// nowhere, so no copy of an issue read before the hold can write its time away.
	MarkHoldBegan(ctx context.Context, tx pgx.Tx, key string, at time.Time) error
	// MarkTreeStalledTold records at as the movement the daemon has told root's tree stopped
	// for (Issue.TreeStalledToldAt), the one writer of that column: the admission pass hands it
	// the tree's newest movement in the transaction that queues the notice, and PutIssue names
	// the column nowhere, so no stale copy of a root can write the mark away.
	//
	// It is not monotone, because it is not a movement of its own: it is the movement that was
	// told about. The rule only ever tells a tree whose newest movement stands after the mark
	// (admit's tellStalledTrees), so each write carries the row forwards anyway, and a key with
	// no record matches no row and writes nothing.
	MarkTreeStalledTold(ctx context.Context, tx pgx.Tx, root string, at time.Time) error
	// UnfilledIssues is every record of the Dispatch project key project written before the record
	// carried its repository, by key; FillIssueRepository fills one such record, once.
	UnfilledIssues(ctx context.Context, tx pgx.Tx, project string) ([]Issue, error)
	FillIssueRepository(ctx context.Context, tx pgx.Tx, key, repo, defaultBranch, githubRepo string) error
	// UnnamedIssues is every record of the Dispatch project key project that carries its repository
	// but was written before the record carried GitHub's spelling of it, by key; NameIssueRepository
	// names one such record on repo, once, with a spelling of that repository, refusing another as
	// FillIssueRepository does.
	UnnamedIssues(ctx context.Context, tx pgx.Tx, project string) ([]Issue, error)
	NameIssueRepository(ctx context.Context, tx pgx.Tx, key, repo, githubRepo string) error
	// CorrectIssueRepository moves a recorded issue onto repo, defaultBranch and githubRepo,
	// keeping the repository the record held and at as Issue.RepoCorrection, and clearing
	// whatever change NoteIssueRepositoryChange noted. It answers whether it wrote the
	// record: false, and nothing written, for a record already on repo, so a pass that reads one
	// correction twice corrects once and the repository the issue left is kept as it was, and for
	// a record that holds no repository (Issue.Unfilled), which FillIssueRepository fills. It
	// refuses an empty repository, default branch or GitHub spelling, and a GitHub spelling that
	// names another repository, as FillIssueRepository does. Those two are a different act:
	// FillIssueRepository and NameIssueRepository fill in what an older record never carried, and
	// each refuses a record that carries it, while this one corrects a record that has a
	// repository, because the repository is Dispatch's fact and the daemon's record follows it.
	// This release's rename pass writes beside it (RenameIssueRepository), and is a third act: it
	// writes a configured pair's new name over its old one, which name one repository, so it
	// keeps no repository the issue left and clears no waiting change, and its statement matches
	// the old name rather than a copy read earlier. The two cannot undo each other: an issue
	// Dispatch still resolves to the pair's old name after the pass is on the same repository,
	// which the correction reads as no change (workflow's sameRepository).
	CorrectIssueRepository(ctx context.Context, tx pgx.Tx, key, repo, defaultBranch, githubRepo string, at time.Time) (bool, error)
	// NoteIssueRepositoryChange records change, the repository Dispatch names for the issue that
	// the daemon has not applied and why it has not, as Issue.RepoChange; it writes that and
	// nothing else, and nil clears it. So what the record holds here is always a change still to
	// be made: applying it clears the change through CorrectIssueRepository, which is the act this
	// note belongs to rather than FillIssueRepository or NameIssueRepository, whose records carry
	// no repository to change.
	NoteIssueRepositoryChange(ctx context.Context, tx pgx.Tx, key string, change *RepositoryChange) error
	// HandedOffWithoutOpenOrMergedPullRequest is every record of the Dispatch project key project,
	// named on its repository as GitHub spells it, whose implementer has recorded its handoff while
	// its work waits in implementing with no open or merged pull request recorded for it, by key and
	// then by task, each with its implementer's handoff commit: an issue, or a task of it, whose
	// completion waits for an open pull request record, which the daemon's start reads GitHub for and
	// tells the architect of when GitHub lists none on its branch. A merged record waits for none: a
	// completion moves on it, and its merge told the architect. A record merged into another issue's
	// branch (PullRequest.MergedIntoIssueBase) is no merge of the issue and waits as no record does
	// (LetsImplementationMove). For a run with no plan rows and a plan of one task, the issue stands
	// in implementing and is listed once, with no task, at the commit of the implementer's row now, as
	// PhaseRowOf picks it (the highest entry, then the later step), with every pull request of the
	// issue. For a plan of several tasks, each task that runs unheld at its implementer's step, which
	// waits for no agent, while the issue stands at a step (standsAtStep: an issue in
	// awaiting_children has no running step), is listed with its id, at the commit of that step's row
	// (StepRowOf: the row of the task's step, else the role's row of no step), with the pull requests
	// of its branch, or every pull request of the issue for a task that holds no branch of its own:
	// another task's implementer's row can stand above that row, where that task's implementer started
	// since, so the row now would list the task at another task's commit, or not at all.
	HandedOffWithoutOpenOrMergedPullRequest(ctx context.Context, tx pgx.Tx, project string) ([]HandedOff, error)
	// RepoNote is what the daemon last said on issue about its repository, nil for nothing;
	// PutRepoNote records a note it posts.
	RepoNote(ctx context.Context, tx pgx.Tx, issue string) (*RepoNote, error)
	PutRepoNote(ctx context.Context, tx pgx.Tx, note RepoNote) error
	// PutDispatchIssue writes reading into the copy of Dispatch's issues. A reading writes only the
	// values it carries, and each value keeps the sequence of the reading that wrote it: a reading
	// changes a value only at a higher sequence than that value's own, or where no reading has
	// written it (sequence 0), so a reading at a value's own sequence replaces and removes nothing,
	// and an older one changes nothing at all. A value the reading does not carry stays as the copy
	// holds it, and on a new row takes its column's default at sequence 0, written by no reading.
	// A parent of "" is Dispatch showing no parent, a value written like any other. The row's Seq
	// becomes the highest sequence of any reading it took. An applied reading (Applied) also raises
	// the row's applied sequence to its own where that stands lower, whatever its values did, and
	// any other reading leaves it (DispatchIssueApplied). The claim is fenced apart, on ClaimSeq,
	// whatever the values did: a reading carrying a claim (ClaimSeq above zero) writes it only over
	// an older claim, and one carrying none leaves the stored claim as it stands. A reading whose
	// Seq is zero — a fact the daemon minted from its own record, which Dispatch never said — writes
	// nothing at all, and one that carries no value is refused, as a fault of its caller.
	PutDispatchIssue(ctx context.Context, tx pgx.Tx, reading DispatchReading) error
	// TakeDispatchRefill takes project's refill mark (a dispatch_issue_refills row whose
	// refilled_at is null): it stamps refilled_at, deletes every dispatch_issues row of project, and
	// answers the keys it deleted and true. With no mark it changes nothing and answers false.
	TakeDispatchRefill(ctx context.Context, tx pgx.Tx, project string) (removed []string, refilled bool, err error)
	// PutDispatchClaim writes holder (`<kind>:<id>`, "" for nobody) as key's claim at seq, over an
	// older claim only, and touches nothing of the status or the blockers. It is kept whether or not
	// the mirror has a row of key yet: an event carries the claim as of its own sequence, so a claim
	// event applied before an older issue event (one nak'd and redelivered) must outlast that
	// event's older claim. A claim of a key with no row is read by nothing until the key's row
	// arrives (DispatchIssues lists rows alone), so admission never sees an issue without its
	// status and blockers. A seq of zero writes nothing.
	PutDispatchClaim(ctx context.Context, tx pgx.Tx, key, holder string, seq int64) error
	// DispatchIssues is every mirrored row of the Dispatch project key project, by key.
	DispatchIssues(ctx context.Context, tx pgx.Tx, project string) ([]DispatchIssueRow, error)
	// DispatchIssuesOf is the mirrored row of each of keys and the row of each issue those rows
	// say they wait on, by key, read by primary key: what a judgement of keys reads
	// (blockers.Load), whatever the number of rows the project's mirror holds. No keys read
	// nothing. It names no project: a key is read whatever project it is in, since an issue may
	// wait on an issue of another project and a blocker whose row the judgement cannot read
	// counts as unfinished for ever.
	DispatchIssuesOf(ctx context.Context, tx pgx.Tx, keys []string) ([]DispatchIssueRow, error)
	// DispatchChildren is every mirrored issue, of any Dispatch project, whose parent is one of
	// parents, grouped by parent and in key order within each group; a parent with no children has
	// no entry, and no parents reads nothing. A later step reads it to decide whether a parent's
	// own first phase waits for a child of its own that is still open.
	DispatchChildren(ctx context.Context, tx pgx.Tx, parents []string) (map[string][]DispatchIssueRow, error)
	// HasDispatchChildren is whether the mirror holds an issue, of any Dispatch project, whose
	// parent is parent, of any status: one row's existence, read without the rows themselves
	// (DispatchChildren reads them).
	HasDispatchChildren(ctx context.Context, tx pgx.Tx, parent string) (bool, error)
	// DispatchClaim is who the claims mirror shows holding key's claim (`<kind>:<id>`, "" for
	// nobody), "" when it holds no claim of key. It reads the claim alone (PutDispatchClaim), with
	// or without a mirrored row of the issue: a claim event applied before the issue's first row is
	// the newest claim Dispatch showed.
	DispatchClaim(ctx context.Context, tx pgx.Tx, key string) (string, error)
	// DispatchIssueApplied is the highest sequence of an issue fact of key the daemon applied (a
	// reading PutDispatchIssue took as Applied), 0 when it applied none or the copy holds no row of
	// key: blockers.Mirror writes every issue fact the daemon applies first, in the fact's own
	// transaction, whether or not the daemon records the issue, and no listing or turn's re-read
	// moves it.
	DispatchIssueApplied(ctx context.Context, tx pgx.Tx, key string) (int64, error)
	Phases(ctx context.Context, tx pgx.Tx, issue string) ([]PhaseRow, error)
	// DeferredReviewRows lists, of this project's reviewing issues, each reviewer's row now
	// (PhaseRowOf) that holds an outstanding notice and a completion no later than completedBy, by
	// issue. A notice outstanding on another row of the reviewer is not read.
	DeferredReviewRows(ctx context.Context, tx pgx.Tx, project string, completedBy time.Time) ([]PhaseRow, error)
	// HasDeferredReviewRows checks the same deadline on the same rows, each reviewer's row now,
	// without returning them.
	HasDeferredReviewRows(ctx context.Context, tx pgx.Tx, project string, completedBy time.Time) (bool, error)
	// AllPhases is the phases rows of project's issues, by issue, read in one statement: each
	// issue's rows are what Phases answers for it, in the same order, with only the columns the
	// state route reads (Postgres.AllPhases names them; every other field is zero), and an issue
	// with no row has no entry. A row of another project's issue is not read. The state route
	// reads it in place of a Phases read for each issue it lists (projection.Project,
	// projection.Observe).
	AllPhases(ctx context.Context, tx pgx.Tx, project string) (map[string][]PhaseRow, error)
	// PhaseEntries is the entry each role's phases row now of issues names (PhaseRowOf), the moment
	// that entry was raised and whether a resume raised it (PhaseRow.Entry, PhaseRow.EntryRaisedAt,
	// whether PhaseRow.EntryAwaiting is set), by issue and role, read in one statement. Admission's
	// sweep weighs every role it holds against that number (admit's owedEntryRoles), reads whether
	// a resume raised it to tell which roots past admitted its architect reach keeps
	// (workflow.ArchitectAtWork), and reads the moment beside them to tell how long a role has
	// been owed the work the number names (admit's architectStalls), and a read an issue would
	// cost one round trip a slot on every pass of the project (the pass rule on admit's
	// Admission.Apply), which a project running hundreds of trees pays hundreds of times over. A
	// row the record does not hold is absent from the answer, which reads as the zero entry: a
	// role no transition has ever handed work on.
	PhaseEntries(ctx context.Context, tx pgx.Tx, issues []string) (map[PhaseRole]PhaseEntry, error)
	// PhasesOf is every phases row of each of issues, by issue, read in one statement whatever the
	// number of issues: each issue's rows are what Phases answers for it, in the same order, and an
	// issue with no row has no entry. Admission's repairs over phase workers name the worker of each
	// open step from them (admit's phaseWorkers and readSlotHolders, through
	// workflow.OpenStepWorkers), where a read an issue would cost a round trip a candidate on every
	// pass.
	PhasesOf(ctx context.Context, tx pgx.Tx, issues []string) (map[string][]PhaseRow, error)
	// PutPhase writes phase as the row of its issue, its role and its step (StepTask, StepPlace).
	PutPhase(ctx context.Context, tx pgx.Tx, phase PhaseRow) error
	// MovePhaseToStep writes the step task and place on role's row of no step on issue (StepTask
	// ""), the row a new generation cleared or the release before wrote, so the step's entry raises
	// that row rather than a second row beside it. A row of that step standing beside the row of no
	// step fails the move on the primary key.
	MovePhaseToStep(ctx context.Context, tx pgx.Tx, issue string, role claim.Role, task string, place int) error
	// PullRequest, PullRequestOfTask, MergePullRequest, TaskPullRequests, PullRequestOnBranch,
	// PullRequestByBranch and PullRequestByNumber read pull requests whole, what each remembers of
	// its settled heads with it, for a fact's handling that may write the record back or weighs a
	// settlement against that memory.
	//
	// PullRequest is the issue's own pull request, its row on the issue's branch
	// (claim.IssueBranch): the one pull request of an issue of one task. It is the read of each
	// reader that a later part moves to the pull request of the task it must read
	// (internal/textcheck's TestEveryReaderOfAnIssuesPullRequestNamesWhichTasksItReads).
	PullRequest(ctx context.Context, tx pgx.Tx, issue string) (*PullRequest, error)
	// PullRequestOfTask is the pull request of task of issue, the one on the branch task holds
	// (PullRequest.Task), nil for none ("" is the task of an issue with no plan rows).
	PullRequestOfTask(ctx context.Context, tx pgx.Tx, issue, task string) (*PullRequest, error)
	// MergePullRequest is the pull request of the task of issue that merges: the task of the plan
	// at the issue's generation that merges (StoredPlan.MergingTask), or task "" where the issue
	// has no plan rows at its generation; nil where that task has none, and where the plan holds no
	// task that merges.
	MergePullRequest(ctx context.Context, tx pgx.Tx, issue string) (*PullRequest, error)
	// TaskPullRequests is each pull request of issue, by task (PullRequest.Task), those of one task
	// by branch.
	TaskPullRequests(ctx context.Context, tx pgx.Tx, issue string) ([]PullRequest, error)
	// PullRequestOnBranch is the pull request of issue on branch, the table's key: the row a write
	// of that branch's pull request replaces (PutPullRequest), nil for none.
	PullRequestOnBranch(ctx context.Context, tx pgx.Tx, issue, branch string) (*PullRequest, error)
	PullRequestByBranch(ctx context.Context, tx pgx.Tx, repo, branch string) (*PullRequest, error)
	PullRequestByNumber(ctx context.Context, tx pgx.Tx, repo string, number int) (*PullRequest, error)
	// PullRequestRow, MergePullRequestRow, TaskPullRequestRows, PullRequestRowOnBranch,
	// PullRequestRowByBranch and PullRequestRowByNumber read what PullRequest, MergePullRequest,
	// TaskPullRequests, PullRequestOnBranch, PullRequestByBranch and PullRequestByNumber read, by
	// the same query, as each pull request's row alone: none of what it remembers of its settled
	// heads, and a record PutPullRequest refuses, naming the read. They are the reads of every
	// reader that never writes the record back.
	PullRequestRow(ctx context.Context, tx pgx.Tx, issue string) (*PullRequest, error)
	MergePullRequestRow(ctx context.Context, tx pgx.Tx, issue string) (*PullRequest, error)
	TaskPullRequestRows(ctx context.Context, tx pgx.Tx, issue string) ([]PullRequest, error)
	PullRequestRowOnBranch(ctx context.Context, tx pgx.Tx, issue, branch string) (*PullRequest, error)
	PullRequestRowByBranch(ctx context.Context, tx pgx.Tx, repo, branch string) (*PullRequest, error)
	PullRequestRowByNumber(ctx context.Context, tx pgx.Tx, repo string, number int) (*PullRequest, error)
	// ClearedPullRequestClock is the clock (updated_at) of the newest lifecycle event pull request
	// number of repo had applied when a new generation's clear deleted its row (ClearGeneration),
	// repo compared without case as PullRequestByNumber compares it, and the zero time when no clear
	// deleted it or its row held no clock.
	ClearedPullRequestClock(ctx context.Context, tx pgx.Tx, repo string, number int) (time.Time, error)
	// OpenPullRequests is every open pull request of the Dispatch project key project's issues.
	OpenPullRequests(ctx context.Context, tx pgx.Tx, project string) ([]PullRequest, error)
	// OpenPullRequestsOnBase is every open pull request of repo recorded on the base branch base,
	// by issue: the pull requests one push onto that branch may have taken behind or dirty.
	OpenPullRequestsOnBase(ctx context.Context, tx pgx.Tx, repo, base string) ([]PullRequest, error)
	// PullRequestsOf is the pull request of each of issues' merge (MergePullRequest), by issue key;
	// an issue the record holds no such pull request for has no entry, and no issues reads nothing.
	// It is one query whatever the number of issues, for a caller that must name the pull request
	// of every issue of a tree and may make no read per issue (admit's tellStalledTrees). It
	// answers a merged and a closed pull request as well as an open one, which OpenPullRequests
	// cannot: a tree that has stopped with its work merged is exactly the tree such a caller
	// reports. It loads no settled heads, and PutPullRequest refuses its records.
	PullRequestsOf(ctx context.Context, tx pgx.Tx, issues []string) (map[string]PullRequest, error)
	// PutPullRequest writes pr as the pull request of its issue's branch pr.Branch, in place of the
	// row the record holds for that branch and leaving every other branch's row as it was, what it
	// remembers of its settled heads with it; pr.Task is read and never written (PullRequest.Task).
	// It refuses a record that a list read or a row read made, which loads none of that memory
	// (PullRequest.SettledHeads says why).
	PutPullRequest(ctx context.Context, tx pgx.Tx, pr PullRequest) error
	// SetPullRequestBaseMoved writes the BaseMoved of issue's pull request on branch, the table's
	// key, after, and no other field, so it leaves the pull request of each other task of the issue
	// as it was: the one write a list read's record calls for (workflow's basePush), which
	// PutPullRequest refuses.
	SetPullRequestBaseMoved(ctx context.Context, tx pgx.Tx, issue, branch, after string) error
	// SetStackedCheckWait records on issue's pull request on branch, the table's key, the next base
	// branch its close waits for, and the merge time that branch must follow, so the pull request of
	// each other task of the issue is left as it was: the wait is the merged row's alone, which
	// pull_requests_stacked_check_shape (20261130100000) refuses on a row that has not merged. An
	// empty base clears that row's wait. Replacing the pull request clears it too.
	SetStackedCheckWait(ctx context.Context, tx pgx.Tx, issue, branch, base string, after time.Time) error
	// ClearStackedCheckWaits clears the wait of each of issue's pull requests, whichever task's row
	// holds it: an issue that leaves at a status other than done owes no production check.
	ClearStackedCheckWaits(ctx context.Context, tx pgx.Tx, issue string) error
	// StackedCheckWaits reads only closes in this project waiting for this repository and branch,
	// each with the branch of the row that holds it.
	StackedCheckWaits(ctx context.Context, tx pgx.Tx, project, repo, branch string) ([]StackedCheckWait, error)
	// ProductionCheckAt reads the check of issue opened at openedAt, nil for none. A zero time
	// is a legacy look fence and can name only the newest check, and only at generation zero.
	ProductionCheckAt(ctx context.Context, tx pgx.Tx, issue string, openedAt time.Time) (*ProductionCheck, error)
	// NewestProductionCheck reads the newest row, nil for none. It serves replay of facts that
	// carried no check identity, and the zero-time branch of ProductionCheckAt.
	NewestProductionCheck(ctx context.Context, tx pgx.Tx, issue string) (*ProductionCheck, error)
	// NewestOpenProductionCheck reads the newest open row for a refusal that names no open check.
	NewestOpenProductionCheck(ctx context.Context, tx pgx.Tx, issue string) (*ProductionCheck, error)
	// ProductionChecksOf reads every check of the generation, oldest first.
	ProductionChecksOf(ctx context.Context, tx pgx.Tx, issue string, generation uint64) ([]ProductionCheck, error)
	// ProductionChecksOfIssue reads all checks of the issue, oldest first, including closed rows.
	ProductionChecksOfIssue(ctx context.Context, tx pgx.Tx, issue string) ([]ProductionCheck, error)
	// OpenProductionChecksOfIssue reads the issue's open checks across generations, oldest first.
	OpenProductionChecksOfIssue(ctx context.Context, tx pgx.Tx, issue string) ([]ProductionCheck, error)
	PutProductionCheck(ctx context.Context, tx pgx.Tx, check ProductionCheck) error
	// CarryProductionChecks moves every check of the carried run, open or closed, to its
	// new generation and tree. Its opening, outcome, look and queued work do not change.
	CarryProductionChecks(ctx context.Context, tx pgx.Tx, issue, tree string, from, to uint64) error
	// OpenProductionChecks is every open check, oldest opened first, then by issue;
	// OpenProductionChecksOfTree those of tree's issues, in the same order.
	OpenProductionChecks(ctx context.Context, tx pgx.Tx) ([]ProductionCheck, error)
	OpenProductionChecksOfTree(ctx context.Context, tx pgx.Tx, tree string) ([]ProductionCheck, error)
	// MarkRunStarted records that the run (issue, generation) of tree started at at, keeping the
	// earliest start the row holds: the one write of RunRetro.StartedAt, made where an issue's
	// first phase starts and for each issue above it. MarkRetroStarted records the start of a
	// retro step of the run in the transaction that writes the step's start, keeping the first
	// (RunRetro.RetroStartedAt). Both are what the close reads to decide whether a retro is owed.
	MarkRunStarted(ctx context.Context, tx pgx.Tx, issue string, generation uint64, tree string, at time.Time) error
	MarkRetroStarted(ctx context.Context, tx pgx.Tx, issue string, generation uint64, tree string, at time.Time) error
	// OpenRetroAfterClose opens the retro Legion runs after the issue's close or beside its merge
	// on the run's row (openedAt, the bound it ends at, its agent's claim token, and the entry of a
	// retro already running at the close), and refuses a run with no row or one whose retro of no
	// phase was opened already. EndRetroAfterClose ends it with an outcome and its cause, and
	// answers the row and true, or the zero row and false where the retro is not open.
	// DropRetroQueued deletes queued retro_bound and retro start rows of the run from the outbox.
	OpenRetroAfterClose(ctx context.Context, tx pgx.Tx, issue string, generation uint64, tree string,
		openedAt, boundAt time.Time, agent claim.Token, entry int64) error
	EndRetroAfterClose(ctx context.Context, tx pgx.Tx, issue string, generation uint64,
		endedAt time.Time, outcome RetroOutcome, cause RetroEndCause) (RunRetro, bool, error)
	DropRetroQueued(ctx context.Context, tx pgx.Tx, issue string, generation uint64) error
	// RunRetro is the row of the issue's run generation, NewestRunRetro the row of its newest run,
	// and NewestRetroAfterClose the row of its newest run that holds a retro after a close; each
	// nil for none.
	RunRetro(ctx context.Context, tx pgx.Tx, issue string, generation uint64) (*RunRetro, error)
	NewestRunRetro(ctx context.Context, tx pgx.Tx, issue string) (*RunRetro, error)
	NewestRetroAfterClose(ctx context.Context, tx pgx.Tx, issue string) (*RunRetro, error)
	// OpenRetroOfIssue is the issue's open retro after a close, nil for none; OpenRetrosOfTree
	// those of tree's issues, by bound, then by issue.
	OpenRetroOfIssue(ctx context.Context, tx pgx.Tx, issue string) (*RunRetro, error)
	OpenRetrosOfTree(ctx context.Context, tx pgx.Tx, tree string) ([]RunRetro, error)
	// TreeTakesRetroWake is whether the architect of tree's root takes the wake of a retro's
	// finding at now: a retro after a close of the tree is open, or the last one ended within
	// pods.RetroWakeWindow of now, whatever the tree's linger. RetrosOfTreeEndedSince is every
	// retro after a close of tree's issues that ended at since or later, by its end.
	TreeTakesRetroWake(ctx context.Context, tx pgx.Tx, tree string, now time.Time) (bool, error)
	RetrosOfTreeEndedSince(ctx context.Context, tx pgx.Tx, tree string, since time.Time) ([]RunRetro, error)
	// CarryRunRetro copies the run's start and its retro's start from generation fromGen to toGen
	// of the same issue, in toTree, for an orphan carried into a tree of its own.
	CarryRunRetro(ctx context.Context, tx pgx.Tx, issue string, fromGen, toGen uint64, toTree string) error
	// SessionClaimsTree says whether the agent session holds a claim in the tree.
	SessionClaimsTree(ctx context.Context, tx pgx.Tx, tree, session string) (bool, error)
	// ArchitectIssueOfSession is the issue of the architect claim that the agent session holds in
	// the tree, and whether it holds one. It reads the claim in any state, as SessionClaimsTree
	// does: a suspended architect's session is still the session of its claim, and a write in
	// Dispatch names that session.
	ArchitectIssueOfSession(ctx context.Context, tx pgx.Tx, tree, session string) (string, bool, error)
	// SessionOfTree says whether a claim of the tree recorded the agent session: as its session now,
	// or as one it left behind, which claim_sessions still holds for that claim (kind session) while
	// the claim names another. Every name a claim records as its session is held for it in
	// claim_sessions first (supervise's holdRecorded), so the claim the hold names is the only claim
	// that can name the session now. A name held for no claim (claim = '', a conflict the boot logs)
	// is a session of the tree only where a claim of the tree names it as its session now: the
	// statement reads that off claims, whatever claim_sessions holds, and a hold of no claim is no
	// claim's left session. It reads a claim's hold under that claim's own project, so it takes no
	// project, in one statement that reads by claims_tree, claim_sessions' primary key and claims'
	// own. An empty session answers false.
	//
	// It answers whose claim stands on an issue, and two readers ask that: the claim release
	// executor, which may release a left session's claim as the tree's own leftover, and
	// workflow.Unresumable, which keeps a waiting root whose claim such a session holds. A reader
	// that asks whether an act carries the tree's authority (sessionStatusWrite,
	// owningArchitectsMove, the ask mirror's dispatchAskOpened, closer and replyToAsk) reads
	// SessionClaimsTree instead: a left session works no claim of the tree now, and the session that
	// replaced it holds that authority, so a status write or an ask of a left session is an
	// outsider's (dispatch://INFRA-3144/comment/5e38193d-eb7b-4eef-b740-e4b42c1f96ed).
	SessionOfTree(ctx context.Context, tx pgx.Tx, tree, session string) (bool, error)
	// SessionClaim is the claim of project that claim_sessions holds the agent session's name for
	// (kind session), with that claim's tree, role and current session, and whether there is one:
	// what tells the project controller's claim from another tree's, and a current session from a
	// left one. project is the spelling claims.project holds, the claim project token, which the
	// outbox carries as its project. A name held for no claim (claim = ''), a name not held, a hold
	// whose claim has no row and an empty session answer false. It reads the hold by
	// claim_sessions' primary key and the claim by claims' own.
	SessionClaim(ctx context.Context, tx pgx.Tx, project, session string) (SessionClaim, bool, error)
	// ProjectClaims is every claim of the project that stands on an issue, as the quiet measure
	// reads one (TreeClaim): the issue, the claim's state and its two step times, in no order. It
	// is what the admission pass's own measure reads (admit's quietTrees) — one read of what the
	// agents of every tree are doing, for a pass that judges every tree of the project and may
	// make no read per tree.
	//
	// It exists because no read of this shape does. The claims of a whole project are read in
	// exactly one other place, the claim store's ClaimsTx (internal/store), which reads every
	// claim of the database with no `where` clause at all and decodes every column of each,
	// locators included — the state report's read, shared with it by the daemon alone. Every
	// other claim read of this record is by token (RoleClaims) or by issue, and a pass that asked
	// one of them per issue would make a query per issue of the project.
	//
	// project is the claim project token (claim.ProjectToken): `claims.project` holds the token,
	// lowercased and alphanumeric, not the Dispatch project key the issue records carry (the
	// claim store's IssueRunsElsewhere reads the same column the same way), so the caller
	// converts. A claim on no issue — the project's own controller holds one — is left out by the
	// query, since it stands in no tree and the measure could place it nowhere.
	ProjectClaims(ctx context.Context, tx pgx.Tx, project string) ([]TreeClaim, error)
	// HolderClaims is every role of the project's issues holding a slot, as a slot holder's
	// state reads one (HolderClaim), in no order and never nil: each claim of the project on
	// such an issue, with the oldest start of its role the outbox holds and the wake of a
	// released pod coming back for it, and each role of such an issue the outbox holds a start
	// of that no claim of the project is on. It is what the admission pass reads for the slots
	// reading of the tick notice, and what the daemon's state source reads for its projection,
	// so the two read a holder's roles through one statement. The slots are the ones the
	// caller's transaction holds. project is the claim project token (claim.ProjectToken), as
	// ProjectClaims takes it.
	HolderClaims(ctx context.Context, tx pgx.Tx, project string) ([]HolderClaim, error)
	// AddParkedDecision keeps a relayed decision under the issue it was decided on, for the next
	// start or catch-up of the tree that issue stands in. A ref that issue already keeps keeps its
	// newest decision: a later one, by At, replaces it, KEPT again, so a changes request the
	// person has since followed with an approval of the same spec is not what the start names.
	AddParkedDecision(ctx context.Context, tx pgx.Tx, decision ParkedDecision) error
	// ParkedDecisions is every decision owed to tree — every row whose issue stands in tree now,
	// in any state — newest first, ties by ref. It is what the close of a tree reads: the tree
	// ends owing each of them (workflow's warnKeptDecisionsOfAClosedTree).
	ParkedDecisions(ctx context.Context, tx pgx.Tx, tree string) ([]ParkedDecision, error)
	// UnclaimedKept is what a start or catch-up of tree may name: every row whose issue stands in
	// tree now and that no counting claim or hold holds — a claim counts only while the claiming
	// outbox row's issue stands in the same tree, and a hold only while the holding claim's tree
	// is that tree — newest first, ties by ref, and tree's own readmitted approval on the same
	// rule, the zero KeptApproval when there is none to name
	// (workflow.Engine.ParkedDecisionTask).
	UnclaimedKept(ctx context.Context, tx pgx.Tx, tree string) ([]ParkedDecision, KeptApproval, error)
	// ClaimKeptDecisions claims for outbox row what kept names of what tree is owed and nothing
	// counting claims or holds yet, in the transaction that enqueues row: from then on no other
	// start or catch-up of that tree names it until that row settles what it named. A published
	// catch-up tells it (ForgetKeptDecisions); a start whose task the claim queued leaves it to
	// that delivery, which holds it until its confirmation tells it; either lets go of a kept
	// approval that the told standing alone withholds from the text the architect is given, and
	// leaves it KEPT (workflow.KeptApprovalWithheld, ReleaseKeptClaims, ReleaseHeldApproval); a
	// start or catch-up that reached no architect hands it over (ReleaseKeptClaims,
	// workflow.Engine.HandOverKept), and a row's deletion releases it as a last resort (claimed_by
	// is set null with the row), for the next start or catch-up to name.
	ClaimKeptDecisions(ctx context.Context, tx pgx.Tx, tree string, kept KeptDecisions, row int64) error
	// MoveKeptClaims moves every claim of outbox row from to row to: the re-hold's copy of a catch-up
	// carries the claims of the row it copies, which then finishes.
	MoveKeptClaims(ctx context.Context, tx pgx.Tx, from, to int64) error
	// ReleaseKeptClaims unclaims every parked decision and readmitted approval outbox row holds,
	// and reports the tree each released row is owed to now, by key: the hand-over's first step,
	// since the row told no architect what it named, and what says which trees' architects the
	// hand-over must write a fresh catch-up to (workflow.Engine.HandOverKept). It is also the last
	// step of the settle of a catch-up whose key is marked as withholding the kept approval
	// (KeptApprovalWithheldSource): what the row still claims after the forget of the rest is that
	// approval, which the release leaves KEPT (the daemon's settleTold).
	ReleaseKeptClaims(ctx context.Context, tx pgx.Tx, row int64) ([]string, error)
	// ReleaseHeldDecisions clears the hold the delivery of claim token holds on the rows marks
	// names, and reports the tree each released row is owed to now, by key: the send-time drop of
	// what a held task names of another tree leaves those rows KEPT for that tree to name
	// (workflow's RootTask). A retired delivery's holds go the same way, in the write that retires
	// it (the claim store's RetireDelivery).
	ReleaseHeldDecisions(ctx context.Context, tx pgx.Tx, token claim.Token, delivery string, marks []DecisionMark) ([]string, error)
	// ReleaseHeldApproval clears the hold the delivery of claim token holds on the approval tree
	// keeps, the pair approval names, and leaves that row KEPT for the next start or ready of
	// tree to name: the send-time drop of a kept approval that the told standing alone withholds
	// from a held task (workflow.KeptApprovalWithheld, workflow's RootTask). It queues nothing,
	// and a row that delivery does not hold is left as it is.
	ReleaseHeldApproval(ctx context.Context, tx pgx.Tx, token claim.Token, delivery, tree string, approval KeptApproval) error
	// HeldKeptRefs is the reference of every decision the delivery of claim token still holds: what
	// a held task may still name when it is about to be sent (workflow's RootTask). A reference it
	// named that is gone from here was told by something else, or replaced by a newer decision on
	// the same reference, and this task names it no longer.
	HeldKeptRefs(ctx context.Context, tx pgx.Tx, token claim.Token, delivery string) ([]string, error)
	// ArchitectLaunches is the launch each tree's root architect claim stands at now, by tree, for
	// the trees that have one: what a catch-up queued to another tree's architect is written for
	// (record.CatchUp.Launch), so a failed forward of an older one is not queued again behind it.
	ArchitectLaunches(ctx context.Context, tx pgx.Tx, trees []string) (map[string]uint64, error)
	// ArchitectServed is what the root architect claim of tree has served: the issue generation
	// of the last confirmed delivery carrying one that the claim retired, and the phase entry of
	// the last confirmed delivery carrying one (supervise.Claim.ServingGeneration and
	// ServedEntry), each zero where the tree has no architect claim or its claim has retired no
	// confirmed task carrying one. It is what tells a tree whose architect ran before
	// (workflow.ArchitectStartTask's fourth rule). The launch ArchitectLaunches reads cannot tell
	// it: claims.generation counts the claim's launches, and the claim is kept from one run to
	// the next.
	ArchitectServed(ctx context.Context, tx pgx.Tx, tree string) (uint64, int64, error)
	// TreeMembersRun is whether an issue of tree other than its root stands past
	// phase.Admitted in the workflow (InWorkflow): its status is none of OutOfWorkflowStatuses
	// and its phase is neither admitted nor done. Those are the members a re-admitted tree's first
	// run starts again, its promotion or the admission pass that finds it running first (admit's
	// startMidPhaseMembers, which passes over a
	// member at admitted and one out of the workflow), and a member a person set todo once its
	// own first phase has started. It is what says a root architect's tree has work under way
	// whatever its claim has served (workflow.ArchitectStart.MembersRun). It answers one bool
	// from an exists over the tree's own issues (issues_tree), where TreeIssues would read every
	// member's whole record, done ones included.
	TreeMembersRun(ctx context.Context, tx pgx.Tx, tree string) (bool, error)
	// KeepReadmittedApproval keeps, for root's next architect start, the step whose document a
	// person approved, that document, the version they approved and that document's latest
	// version, which its re-admission found above the approved one before it cleared the old
	// generation's gate; a later keep replaces it, KEPT again. The step is what the start task
	// names the document by, so an architect told to request approval again is sent to the
	// document the person reviewed, and the document is what the start asks the approval of
	// (KeptApproval.Artifact).
	KeepReadmittedApproval(ctx context.Context, tx pgx.Tx, root string, approval KeptApproval) error
	// DropReadmittedApproval deletes the pair root keeps, if any: a re-admission whose gate holds no
	// stale approval, or under gates.design off, leaves nothing an earlier one kept.
	DropReadmittedApproval(ctx context.Context, tx pgx.Tx, root string) error
	// ReadmittedApproval is the pair root keeps, in any state, zeros when it keeps none.
	ReadmittedApproval(ctx context.Context, tx pgx.Tx, root string) (approved, latest int, err error)
	// TellChildrenFirst marks that the architect that owns issue has been told, for the run
	// generation of tree, that the issue's own first phase waits for the Dispatch children under
	// it, and reports whether this call is the telling. That architect is the root's own for a
	// root. For a child it is the architect above it, since the child's own starts only with that
	// first phase, unless a person set the child back to todo while it ran or was held: that
	// re-entry starts and stops nothing (workflow's ReenterChild), so a child's own architect that
	// held its role still holds it and is the one told. The wait itself is never stored, so that a
	// stale mirror row costs one pass; the telling is, so that the next pass (the pass rule on
	// admit's Admission.Apply, and the boot's) does not tell it again. A re-admission opens a new
	// generation of the tree and so tells it anew, and so does a hand-over, which gives the issue a
	// tree of its own.
	TellChildrenFirst(ctx context.Context, tx pgx.Tx, issue, tree string, generation uint64, at time.Time) (bool, error)
	// TellArchitectsStalled marks that the project's controller has been told each of stalls,
	// for the run its generation names of its tree, and answers, at each index of stalls,
	// whether this call is the telling of that one: a stall already marked, or one an earlier
	// index of the same call marked, answers false, so the one row decides who tells. Each arm has
	// a mark of its own, so a root two arms read wakes the controller twice and one arm hides no
	// other. Each arm is told once, because the pass that raises them runs again and again (the
	// pass rule on admit's Admission.Apply), and a wake that pass repeats would bury the
	// controller's topic. A re-admission opens a new generation and tells it anew, as
	// TellChildrenFirst does, and the tree is in the key for the same reason: a generation names a
	// run within one tree alone. It is one statement however many stalls it marks, and none for no
	// stall, since every pass of the project calls it
	// (admit's TestAFactAsksAsManyStatementsWhateverNumberOfSlotsIsHeld).
	TellArchitectsStalled(ctx context.Context, tx pgx.Tx, stalls []ArchitectStall) ([]bool, error)
	// ArchitectStallsUntold says whether any of stalls holds no mark yet, which is whether the
	// pass TellArchitectsStalled is called from would tell the controller anything. It writes
	// nothing, so the entry sweep's gate asks it in its read-only transaction (admit's
	// OwesEntryWork), in one statement, and in none for no stall.
	ArchitectStallsUntold(ctx context.Context, tx pgx.Tx, stalls []ArchitectStall) (bool, error)
	// ForgetKeptDecisions tells what outbox row's published catch-up named of what tree is owed
	// (KeptDecisions), of the rows row claims or nothing claims: every parked decision still
	// standing at the reference and time it named — a newer decision on the same reference, kept
	// since and unclaimed, survives — and the readmitted approval still standing at the pair of
	// versions it named. One whose issue has left tree since the row was composed is told nothing:
	// its claim and hold are cleared instead, so the tree it stands in now names it. A row whose
	// task reached no architect tells nothing and hands over instead (ReleaseKeptClaims).
	ForgetKeptDecisions(ctx context.Context, tx pgx.Tx, tree string, kept KeptDecisions, row int64) error
	// ClaimSession is the session claims records for token, "" and no error when the token holds
	// no row. The workflow reads it for the claim of the worker on the reviewer's step (workflow's
	// reviewersClaim), in the reviewer's first round as in every later one, to tell the reviewer's
	// own review from another review-App session's by the Legion footer each carries
	// (PullRequestReview.LegionSession). The session is recorded there when the reviewer's agent
	// registers; the claim the outbox makes holds none until then.
	ClaimSession(ctx context.Context, tx pgx.Tx, token claim.Token) (string, error)
	// IssueClaims is every stored claim of issue in project (the claims' project token), in any
	// state, with its stored role, ordered by token: what a walk over every claim of an issue
	// reads (workflow's claimTargets), so each row it writes names one stored claim.
	IssueClaims(ctx context.Context, tx pgx.Tx, project, issue string) ([]IssueClaim, error)
	// ClearGeneration empties the facts one generation of issue owns: a merged or closed pull
	// request, the last generation's reading of a still-open one (the next generation runs on the
	// same branch and pull request), its design gates with what their holders took of them
	// (DesignTold), each role's handoff, review rounds, verdict and summary, and the step each of
	// its phases rows ran, a step of the last generation's plan, the rows of a role folded first
	// into its row now (PhaseRowOf). Each role keeps its claim and the handoff it last named, so a
	// commit an earlier generation reported is never new again. It answers each issue whose gate
	// rows it deleted, once, in key order, and queues nothing: the set Dispatch holds for such an
	// issue is the one those rows recorded, so the caller queues the empty set's publication for
	// each, in tx, through its own store, which is the one that wakes the issue's board lane on
	// commit (workflow.Engine.ClearGeneration, the daemon's projectRecords). issue is the record as
	// tx holds it.
	//
	// Before it clears, it runs forget over every decision the tree keeps on a cleared issue, and
	// every changes request the outbox holds on one (QueuedChanges), while that issue's gates
	// stand, and forget deletes each one that is no longer the person's word. The clear deletes
	// those gates, and a gate is the only record of what took a decision's place: a start or
	// catch-up that names a kept decision after the clear, or the delivery of a queued request or
	// the publish of its relay, asks a gate that is gone or new, and the decision would read as the
	// person's word again. A person who requested changes and then approved the latest version as
	// their hand-over would send the new architect, or the controller, to revise the spec they
	// approved. Which rows forget deletes, and which it leaves, is the forget's own rule
	// (workflow.ForgetSuperseded, ForgetKeptDecisions, DropOutboxRows). forget is required, so
	// no clear can skip it: a nil forget is refused before anything is written. The workflow
	// passes a forget that asks what every start, catch-up and delivery asks, through
	// workflow.Engine.ClearGeneration, the only caller, so the clear asks its one rule.
	ClearGeneration(ctx context.Context, tx pgx.Tx, issue Issue, forget KeptForget) ([]string, error)
	// ClearTreeGeneration empties them for every issue of tree, and runs forget over every
	// decision the tree keeps and every changes request the outbox holds on its issues first, as
	// ClearGeneration does, answering the issues whose gates it emptied in the same way
	// (workflow.Engine.ClearTreeGeneration, the only caller). generation is the generation the
	// root leaves, which a re-admission, writing the root's next one first, passes as the one
	// before; every other issue of the tree leaves its current one (Postgres.clearPullRequests).
	// It raises the tree's own run as it clears: the root's tree_generation takes the root's
	// generation, which the re-admission beside it raised.
	ClearTreeGeneration(ctx context.Context, tx pgx.Tx, tree string, generation uint64, forget KeptForget) ([]string, error)
	// ClearChangeGeneration drops the facts generation, the generation of issue a next change
	// leaves, owns when that change starts, and keeps the design gate: ClearGeneration's
	// statements but the gate's and what its holders took of it. The merged pull request goes,
	// with its clock kept in cleared_pull_requests and its merge saved as the issue's snapshot, and
	// each role's handoff, review rounds, verdict and summary go, with the step each of its phases
	// rows ran, the rows of a role folded first into its row now (PhaseRowOf), as ClearGeneration
	// folds them. For a tree root the tree's architect's phases rows stay whole as well, each with
	// its step, since the tree's architect runs on the tree's generation, which a next change does
	// not raise. No other issue's row is touched, nothing of the gate is published, and no forget
	// runs: the clear drops nothing of the person's word, so it empties no gate and answers no
	// issue.
	ClearChangeGeneration(ctx context.Context, tx pgx.Tx, issue string, generation uint64) error
	// PutMergeSnapshot records merge as issue's newest merge (Issue.Merge), in this transaction. It
	// is the one writer that replaces a snapshot: FillMergeHead fills a missing head alone, and
	// CompleteMergeSnapshot only the fields that name nothing, the whole merge where no snapshot
	// stands. Where one stands, merge replaces it if its merged_at is known and later than the
	// stored one, or the stored one is unknown, and also, whatever its time, where merge is of one
	// of the issue's pull request rows, the one its number names, in state merged, and the stored
	// snapshot is of another pull request (Postgres.PutMergeSnapshot says why). It answers whether
	// the snapshot was written: false leaves the snapshot as it stands, while a standing
	// never-merged confirmation is taken all the same. A merge that names no pull request is
	// refused.
	PutMergeSnapshot(ctx context.Context, tx pgx.Tx, issue string, merge Merge) (bool, error)
	// FillMergeHead writes head, the final head a read of pull request number answered, as the
	// head of issue's merge snapshot (Issue.Merge.Head), in this transaction, and answers whether
	// it wrote. It writes the head alone, and only where the snapshot names number and no head: a
	// snapshot whose number changed since the read is of another pull request, and one that names
	// a head already holds what its merge gave, so either is left as it is
	// (Postgres.FillMergeHead). An empty head or a number below 1 is refused, and nothing is
	// written. The outbox's start of a next change writes the head GitHub answered with it
	// (internal/daemon's startMergedHead), so the record names that head from then on.
	FillMergeHead(ctx context.Context, tx pgx.Tx, issue string, number int, head string) (bool, error)
	// CompleteMergeSnapshot fills each field of issue's merge snapshot (Issue.Merge) that names
	// nothing with merge's value of it, in this transaction, and answers the snapshot as the record
	// holds it after the write and whether it wrote. It never replaces a field the snapshot names,
	// and writes only where the snapshot names no pull request or names merge's: merge is one pull
	// request's merge, read from its merged row or from GitHub, so its fields are of that pull
	// request alone (Postgres.CompleteMergeSnapshot). A write takes a standing never-merged
	// confirmation, as PutMergeSnapshot does; false writes nothing and answers the zero Merge, and
	// is the answer for an issue with no record too. A merge whose number is below 1 is refused,
	// and nothing is written. The workflow completes a snapshot from its merged row at an entry
	// into verifying from a merge and at the boot (workflow's completeSnapshotFromRow), and from
	// GitHub's answer that the close read carries (internal/daemon's closeRead, workflow's
	// mergeSnapshotRead), so the close's reads of the merge count (Merge.Complete).
	CompleteMergeSnapshot(ctx context.Context, tx pgx.Tx, issue string, merge Merge) (Merge, bool, error)
	// MergeHistoryOf is issue key's merge history as its rows show it now (MergeHistoryRow): its
	// evidence and the class derived from it, read through the one evidence projection. It writes
	// nothing, and refuses a key the record holds no issue of. The merge read reads it before it
	// chooses its next request (internal/daemon's mergeRead).
	MergeHistoryOf(ctx context.Context, tx pgx.Tx, key string) (MergeHistoryRow, error)
	// MergeHistoryRows is the merge history of each recorded issue of project, in key order, through
	// the same projection: of the issues on one of repos, compared without case, or of every issue
	// of the project where repos is empty. It writes nothing.
	MergeHistoryRows(ctx context.Context, tx pgx.Tx, project string, repos []string) ([]MergeHistoryRow, error)
	// ConfirmNeverMerged records, on issue key's row (issues.never_merged_confirmed), that a person
	// confirmed its work never merged. Only a person's move to backlog sets it, which the caller
	// judges.
	ConfirmNeverMerged(ctx context.Context, tx pgx.Tx, key string) error
	// ConsumeNeverMergedConfirmation takes issue key's confirmation in one statement and answers
	// whether one stood, so a confirmation set once is taken once. PutMergeSnapshot, a
	// CompleteMergeSnapshot that writes and every clear of a generation take it as well, and
	// PutIssue keeps it.
	ConsumeNeverMergedConfirmation(ctx context.Context, tx pgx.Tx, key string) (bool, error)
	// PutDefect records a reason of a next change of the issue (Defect) and answers its id.
	PutDefect(ctx context.Context, tx pgx.Tx, defect Defect) (int64, error)
	// OpenDefects is every defect of issue that no withdrawal ended and no merged change carried,
	// oldest first.
	OpenDefects(ctx context.Context, tx pgx.Tx, issue string) ([]Defect, error)
	// Defects is every reason of a next change the issue holds, of any kind and whatever its
	// state, oldest first: the judge of the close reads it before it records a check's fail as a
	// reason, so a fail whose deciding result an earlier change carried records none.
	Defects(ctx context.Context, tx pgx.Tx, issue string) ([]Defect, error)
	// Defect is the defect id of issue, of any kind and whether or not it holds still, nil where
	// issue holds no defect of that id: the one read that tells a withdrawal what it would end.
	Defect(ctx context.Context, tx pgx.Tx, issue string, id int64) (*Defect, error)
	// ClearWaitWithdrawals takes out of issue's stored wait (issues.close_wait, StoredWait.Withdrawn)
	// each withdrawal of shown, matched by its defect and its time: the withdrawals a version of
	// close-wait.md that Dispatch took said, so the next version does not say them again. A
	// withdrawal the wait gained since that version was rendered stays. The caller holds the lock
	// the workflow writes the wait under (treelifecycle.Serialize), so no write of it falls between
	// this read and this write.
	ClearWaitWithdrawals(ctx context.Context, tx pgx.Tx, issue string, shown []WaitWithdrawal) error
	// WithdrawDefect ends the open reported defect or request id of issue with reason, at at. It
	// answers false where issue holds no such row: none of that id, a check's or a production
	// check's reason, one already withdrawn, or one a merged change carried. The reason is
	// required. Who may end a request is the workflow's to judge (a person's request is refused).
	WithdrawDefect(ctx context.Context, tx pgx.Tx, issue string, id int64, reason string, at time.Time) (bool, error)
	// CarryDefects marks each open defect of ids on issue as carried by generation: the change of
	// that generation takes it, so its merge starts no second change for it.
	CarryDefects(ctx context.Context, tx pgx.Tx, issue string, generation uint64, ids []int64) error
	// MergeDefects marks each open defect of issue that generation carries as merged at at: the
	// change that carried it merged, so it holds the close no more.
	MergeDefects(ctx context.Context, tx pgx.Tx, issue string, generation uint64, at time.Time) error
	// CloseDefectsByPerson ends each open defect of issue, of any kind, as closed by a person
	// (DefectClosedByPerson) at at: a person's done closed the issue. It answers how many it ended.
	CloseDefectsByPerson(ctx context.Context, tx pgx.Tx, issue string, at time.Time) (int64, error)
	// PutCheckRead stores read as the issue's newest read of the checks' states, where no read of a
	// later moment stands. It answers whether it was stored.
	PutCheckRead(ctx context.Context, tx pgx.Tx, read CheckRead) (bool, error)
	// NewestCheckRead is the issue's newest stored read, nil where none is stored.
	NewestCheckRead(ctx context.Context, tx pgx.Tx, issue string) (*CheckRead, error)
	// RefuseBranch records refusal, the refusal for good of an issue_branch row, as its issue's
	// refusal of its generation, where none of that generation stands. It answers whether it was
	// recorded: a second refused row of the generation finds the first, so its architect is told
	// once (internal/daemon's finishRefused).
	RefuseBranch(ctx context.Context, tx pgx.Tx, refusal BranchRefusal) (bool, error)
	// ClearBranchRefusals deletes every refusal issue records: a later row's create of its branch
	// ended with no error (so GitHub holds the branch under the issue's name), or a next change's
	// move took a write on GitHub.
	ClearBranchRefusals(ctx context.Context, tx pgx.Tx, issue string) error
	// BranchRefusals is the refusal of each issue of project at the generation it stands in now,
	// by issue key: what the state names (api.Issue.BranchRefused).
	BranchRefusals(ctx context.Context, tx pgx.Tx, project string) ([]BranchRefusal, error)
	// RaiseStepStarts counts one more start of place on issue, marks its run open, and answers
	// the write of that start's record, which run builds from the count with that start in it:
	// the start of a step's record raises it in its own transaction (workflow's startStep), and
	// the row keeps the agent, the moment and the identity that write carries. ClearGeneration
	// and ClearTreeGeneration leave the count: the generation is part of the record's id already,
	// and the count only rises.
	RaiseStepStarts(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, run func(starts int64) StepRecord) (StepRecord, error)
	// StepStarts is the count of starts of place on issue with the agent, the moment, the run and
	// the start totals of the latest, unchanged: the zero StepStart where the place has no row.
	StepStarts(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (StepStart, error)
	// MarkSignedOff records the owner's sign-off of issue at generation on the row of its
	// acceptance's place, in the sign-off's transaction: the obligation the task's first move into
	// merging at that generation takes (TakeSignOff). It ends a sign-off the backfill could not
	// prove there. The place's next start clears both.
	MarkSignedOff(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, generation uint64) error
	// TakeSignOff consumes what place holds of a sign-off, in the transaction of the move into
	// merging, and answers what it held of generation (SignOffTaken): a sign-off owed, one the
	// backfill could not prove, or nothing. One of another generation is cleared and answers
	// nothing.
	TakeSignOff(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, generation uint64) (SignOffTaken, error)
	// UnprovedSignOffs is how many issues of project stand at their generation on a sign-off the
	// backfill could not prove (SignOffTaken.Unproved).
	UnprovedSignOffs(ctx context.Context, tx pgx.Tx, project string) (int64, error)
	// OpenStep is the open run of a step of issue whose start wrote the latest moment, of the
	// several an issue can have open (Postgres.OpenStep), and the zero StepEntry where none is open.
	OpenStep(ctx context.Context, tx pgx.Tx, issue string) (StepEntry, error)
	// EndStepStart marks the open run of place on issue ended and answers its start and true, in
	// the transaction that writes the run's end (workflow's endRun); false where that run has its
	// end already, so one run gets one end.
	EndStepStart(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (StepStart, bool, error)
	// OpenUncountedStep marks open, at the daemon's boot, the row of a run at place that no start
	// of this release counted — at the count 0 for a place with no row, the next count for one
	// that reads RunUncounted — keeping the write run builds from that count as a start keeps its
	// own, and answers true; it queues nothing (workflow's OpenUncountedRuns). False, and nothing
	// written, where the place's row is open or ended.
	OpenUncountedStep(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, run func(starts int64) StepRecord) (bool, error)
	// StepRuns is every row of starts of each of issues, by issue and place, in one read: what the
	// end of a step's run reads of the issues one fact touched (workflow's settleRuns).
	StepRuns(ctx context.Context, tx pgx.Tx, issues []string) ([]IssueStepRun, error)
	// MarkOwnerStepTold records whom the owner-step of the run step names reached, told: the
	// daemon's outbox writes it as the listener takes the notice (Postgres.MarkOwnerStepTold). A
	// new run of the place has reached nobody, and no notice of it has ended (RaiseStepStarts,
	// OpenUncountedStep reset both).
	MarkOwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep, told OwnerTold) error
	// MarkOwnerStepEnded records at as the end of the owner-step of the run step names where the
	// outbox finished its row, told or not (Postgres.MarkOwnerStepEnded).
	MarkOwnerStepEnded(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep, at time.Time) error
	// ForgetOwnerStepTold clears whom the owner-step of the run step names reached, and keeps the
	// moment its notice ended (Postgres.ForgetOwnerStepTold).
	ForgetOwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep) error
	// OwnerStepTold is whom the owner-step of the latest run of place on issue last reached, the
	// zero OwnerTold for nobody (Postgres.OwnerStepTold).
	OwnerStepTold(ctx context.Context, tx pgx.Tx, issue string, place StepPlace) (OwnerTold, error)
	// OwnerStepPending says whether issue's outbox still holds an unpublished owner-step of the
	// run step names (Postgres.OwnerStepPending).
	OwnerStepPending(ctx context.Context, tx pgx.Tx, issue string, step NoticeStep) (bool, error)
	// KeepStartTotals keeps what the latest start of place on issue read of its agent, on the
	// place's row, which the run's end reads with the start. The next start of the place clears it.
	KeepStartTotals(ctx context.Context, tx pgx.Tx, issue string, place StepPlace, start StartTotals) error
	// AgentLaunches is the claim agent's generation now, whether its row records a process, and
	// each of its launch rows from the generation since on (Postgres.AgentLaunches).
	AgentLaunches(ctx context.Context, tx pgx.Tx, agent claim.Token, since uint64) (AgentLaunches, error)
	// AgentLaunchNow is the claim agent's generation now, whether its row records a process, and
	// its launch row of that generation alone, the one row a step's start reads
	// (Postgres.AgentLaunchNow).
	AgentLaunchNow(ctx context.Context, tx pgx.Tx, agent claim.Token) (AgentLaunches, error)
	// KeepRead keeps read as the newest read of the launch key where its Read is above the one the
	// store holds. A launch with no row gets its row.
	KeepRead(ctx context.Context, tx pgx.Tx, key LaunchKey, read LaunchRead) error
	// KeepFinal keeps final as the final totals of the launch key where the store holds none. A
	// launch with no row gets its row.
	KeepFinal(ctx context.Context, tx pgx.Tx, key LaunchKey, final LaunchRead) error
	// StepAgentClaims is each claim not retired whose agent a fact of issue can start or end a
	// step of: the issue's own claims and the architect of its tree.
	StepAgentClaims(ctx context.Context, tx pgx.Tx, issue string) ([]claim.Token, error)
	// PutPlan stores version v of the plan of v's issue at v's generation, with the tasks it
	// gives and their steps. The same version given twice is refused, and so is a step of a task
	// it does not give. A task the generation holds already takes the version's text and
	// attributes and keeps where it stands (MoveTask, StopTask, PutReturnCounts); the steps of
	// each task it gives are its steps alone.
	PutPlan(ctx context.Context, tx pgx.Tx, v PlanVersion, tasks []PlanTask, steps []PlanStep) error
	// Plan is the plan of issue at generation: its highest version, every task and every step.
	// nil where the generation has no plan rows: an issue that ran before plans, and a generation
	// no plan reached yet.
	Plan(ctx context.Context, tx pgx.Tx, issue string, generation uint64) (*StoredPlan, error)
	// PlansOf is the plan of each of issues at the issue's own generation, by issue, as Plan
	// answers it, a plan that holds no task among them, read in one statement whatever the number of
	// issues; an issue with no plan rows at its generation has no entry. It is read beside PhasesOf
	// for the same callers.
	PlansOf(ctx context.Context, tx pgx.Tx, issues []string) (map[string]*StoredPlan, error)
	// PlanStepsOf is every plan_steps row of issue, of every generation, each with the name of its
	// agent, ordered by generation, task and place: the earlier rows NameAgents names a version's
	// agents from.
	PlanStepsOf(ctx context.Context, tx pgx.Tx, issue string) ([]PlanStep, error)
	// KeyNames is every name a key's agent held on issue (plan_key_names), the lasting record that
	// no deletion of a plan removes: NameAgents reserves each for its key beside the plan_steps rows.
	KeyNames(ctx context.Context, tx pgx.Tx, issue string) ([]KeyName, error)
	// PlansInForce is each owner's version of issue's plan that is the plan in force of its
	// generation, generation 0 and each carried copy included, in the order they were given. It
	// judges no giver: OwnersNewestPlan, PlansOfEarlierOwners and PlansOfOwners judge each through
	// the store their caller hands (GivenByOwner).
	PlansInForce(ctx context.Context, tx pgx.Tx, issue string) ([]PlanVersion, error)
	// AddPlanGiver adds giver, at at, to the givers of version of the plan of issue at generation
	// (PlanVersion.EarlierGivers), and answers whether it changed the row: it changes nothing where
	// the version names that giver already.
	AddPlanGiver(ctx context.Context, tx pgx.Tx, issue string, generation uint64, version int, giver claim.Token, at time.Time) (bool, error)
	// CarryPlan copies the plan of issue at from to to, each version with its givers: with
	// carried, each task where it stands, with its branch, the needs whose join conflicted, its
	// held start, its step's wait and what its start kept for after that wait, and every name from
	// gave a task; without, each task waiting at no act with its counts at 0, no branch, no held
	// start, no step wait and no kept start. It writes nothing where from has no plan rows.
	CarryPlan(ctx context.Context, tx pgx.Tx, issue string, from, to uint64, carried bool) error
	// DeletePlan deletes the plan of issue at generation from its three tables.
	DeletePlan(ctx context.Context, tx pgx.Tx, issue string, generation uint64) error
	// DeleteTasks deletes each of tasks, waiting or stopped, with its steps.
	DeleteTasks(ctx context.Context, tx pgx.Tx, issue string, generation uint64, tasks []string) error
	// RunningSteps is issue's running steps as a fresh read would answer them (Issue.Running),
	// read from its plan rows with issue's own phase and hold.
	RunningSteps(ctx context.Context, tx pgx.Tx, issue Issue) ([]RunningStep, error)
	// StoppedStep is the step the stop of issue's task ended while its stop holds the issue, read
	// from its plan rows as a running step is read; ok is false for any other issue.
	StoppedStep(ctx context.Context, tx pgx.Tx, issue Issue) (step RunningStep, ok bool, err error)
	// MoveTask writes where task stands and its state, which is not stopped (StopTask) or held
	// (HoldTask), clears a stop's reason and ends a hold's reason, the task's held start, its
	// step's wait and what its start kept for after that wait.
	MoveTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, place TaskPlace, state TaskState) error
	// StopTask writes task stopped for reason, at the place it stands, ending a hold's reason, the
	// task's held start, its step's wait and what its start kept for after that wait.
	StopTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task, reason string) error
	// HoldTask writes a running or held task held at the place it stands, for reason: "" for a
	// failed claim, HoldEscalated or HoldForChildren.
	HoldTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, reason HoldReason) error
	// ReleaseTask writes a held task running at the place it stands, with no hold reason.
	ReleaseTask(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) error
	// SetStepWait writes what the step at a running task's place waits for, since at;
	// StepWaitNone with a nil at ends its wait.
	SetStepWait(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, wait StepWait, at *time.Time) error
	// KeepWaitedStart writes what the start of the step at a running task's place, which waits for
	// its agent, kept for the start after the wait.
	KeepWaitedStart(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, start WaitedStart) error
	// SetStartReadmission writes the person's re-admission the next start of a task waiting at no
	// act names, which that start reads from the task's row.
	SetStartReadmission(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, r *Readmission) error
	// AgentWaiters is each step of a running task that waits for its agent, the one that has waited
	// longest first (by the moment its wait began, then by task id).
	AgentWaiters(ctx context.Context, tx pgx.Tx, issue string, generation uint64) ([]RunningStep, error)
	// IssuesWithAgentWaiters is each of keys whose run holds a step that waits for its agent, in
	// one query for all of keys.
	IssuesWithAgentWaiters(ctx context.Context, tx pgx.Tx, keys []string) ([]string, error)
	// SetHeldStart writes start as the start of a running task that the open Dispatch children of
	// its issue hold, in place of what the task held; the zero HeldStart clears it, on a task in any
	// state.
	SetHeldStart(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, start HeldStart) error
	// AssignTaskBranch gives task its GitHub branch, once, and answers it: the issue's own branch
	// for the first task of the generation to start, else the first give of the task's slug that
	// the generation has given no task, even one a later version removed. The one task of a plan of
	// one takes the issue's own branch again where the generation gave each of its names to the one
	// task of a plan of one. The generation's task rows are locked first, so two starts at one time
	// never take one name.
	AssignTaskBranch(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) (string, error)
	// SetJoinConflicts writes the needs of task whose merge into its branch GitHub refused as a
	// conflict, in place of what the task held.
	SetJoinConflicts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, needs []string) error
	// ReturnCounts is the counts of returns of task: on the task for a generation with plan rows,
	// on the implementer's phases row for one with none.
	ReturnCounts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string) (ReturnCounts, error)
	// PutReturnCounts writes the counts of returns of task where ReturnCounts reads them, and
	// nothing else of that row.
	PutReturnCounts(ctx context.Context, tx pgx.Tx, issue string, generation uint64, task string, c ReturnCounts) error
	// PlanTasksOf is every task of the plan of each issue of the Dispatch project at the issue's
	// current generation, in one read; an issue with no plan rows at that generation has none.
	PlanTasksOf(ctx context.Context, tx pgx.Tx, project string) ([]PlanTask, error)
	// GatesOf is every design gate issue holds, by step: one entry for each step the issue's
	// architect has registered. An issue with no gate at all gives an empty map, and a step with
	// no row has no entry.
	GatesOf(ctx context.Context, tx pgx.Tx, issue string) (map[DesignStep]DesignGate, error)
	// Gates is the design gates of each of issues, by issue and then step, in one read: the
	// gates one look over many trees judges from (ReadLineFacts), rather than a read per tree
	// under the fact lock. An issue with no gate has no entry. An empty issues makes no read and
	// answers an empty map.
	Gates(ctx context.Context, tx pgx.Tx, issues []string) (map[string]map[DesignStep]DesignGate, error)
	// GatedIssues is the key of each issue of project that holds at least one design gate and that
	// Dispatch does not show as done, in key order: the issues a pass over every recorded gate
	// publishes (the daemon's boot publication), read in one query rather than one per record. An
	// issue with no gate, and one Dispatch shows done, is left out.
	GatedIssues(ctx context.Context, tx pgx.Tx, project string) ([]string, error)
	// GatesForArtifact is every gate registered on artifactID, in issue order: the document owner's
	// gate and each copy a hand-over carried to a child of its tree. Each row carries its own step.
	GatesForArtifact(ctx context.Context, tx pgx.Tx, artifactID string) ([]DesignGate, error)
	// GatesForBasisArtifact is every gate whose basis names artifactID as the ancestor's document,
	// in issue and then step order: the steps it stands open on and the steps pending on a request
	// of it, of every tree. A step whose basis has ended is not among them.
	GatesForBasisArtifact(ctx context.Context, tx pgx.Tx, artifactID string) ([]DesignGate, error)
	// GatesByPendingAsk is every gate pending on ask, the ancestor's open approval request, in
	// issue and then step order, of every tree.
	GatesByPendingAsk(ctx context.Context, tx pgx.Tx, ask string) ([]DesignGate, error)
	// GatesOnBasisOfOtherProjects is every gate of an issue of project that Dispatch does not show
	// done whose basis, standing or pending, is an issue of another project (the text of its key
	// before the first "-"), in issue and then step order: the steps whose ancestor's events the
	// daemon never hears, since it drops every event of another project's issue, so the controller
	// tick reads each again. A step whose basis has ended is not among them.
	GatesOnBasisOfOtherProjects(ctx context.Context, tx pgx.Tx, project string) ([]DesignGate, error)
	// QueuedSeedSteps is each step of an issue of project that a gate seed or a pending-basis seed
	// still in the outbox reads, whether it is due, running or waiting out its backoff: a seed
	// queued for a step is the read another one would make, so the controller tick queues none
	// beside it. A gate seed written before a deployment named steps reads the spec step.
	QueuedSeedSteps(ctx context.Context, tx pgx.Tx, project string) (map[SeedStep]struct{}, error)
	// GatesRestingOn is every gate that rests on one of ancestors in this generation
	// (DesignGate.RestsOnIssue), in issue and then step order, of every tree: each a basis on
	// such an ancestor opened at some point, and each whose basis names one now, standing or
	// pending. It is one query whatever the number of ancestors.
	GatesRestingOn(ctx context.Context, tx pgx.Tx, ancestors ...string) ([]DesignGate, error)
	// PutGate writes one gate row, keyed by its issue and its step. A gate built with no step is
	// written as DesignStepSpec (Postgres.PutGate). A basis it carries names its ancestor, the
	// ancestor's document and version and the daemon's time of the registration, and a pending
	// one its request, or the write is refused.
	PutGate(ctx context.Context, tx pgx.Tx, gate DesignGate) error
	// TreeTold is every told row of the issues of tree (DesignTold), by issue, audience and agent,
	// as each audience took it, the credit of every confirmed delivery not yet final counted on the
	// record of the agent it names (Postgres.TreeTold).
	TreeTold(ctx context.Context, tx pgx.Tx, tree string) ([]DesignTold, error)
	// BaselineTold writes the record the architect's entry starts from: the architect's row at the
	// approved versions root's gate rows hold in this transaction, when issue holds no such row
	// (Postgres.BaselineTold).
	BaselineTold(ctx context.Context, tx pgx.Tx, issue, root string, at time.Time) error
	// BaselineAgentTold writes the record a holder agent's entry starts from, by the fresh agent's
	// rule, from the agent before it on its task, where the agent has no record or its record was
	// written for another session (Postgres.BaselineAgentTold).
	BaselineAgentTold(ctx context.Context, tx pgx.Tx, issue string, agent ToldAgent, root string, at time.Time) error
	// RaiseTold raises the record of agent of issue's audience past each of items, from its From
	// (nil for none) to its To, as a final credit that reaches only a record that took its From,
	// writing the record when there is none; a step items do not name keeps what the record holds
	// (Postgres.RaiseTold).
	RaiseTold(ctx context.Context, tx pgx.Tx, issue string, audience DesignAudience, agent claim.Agent, items []NewsItem, at time.Time) error
	// SettleOpening settles the gate's opening on the record of agent of issue's audience as it
	// reaches the agent now: owed, for the task that carries its news to lead with, or told by the
	// opened role message; the record takes its next opening number either way
	// (Postgres.SettleOpening).
	SettleOpening(ctx context.Context, tx pgx.Tx, issue string, audience DesignAudience, agent claim.Agent, owed bool) error
	// CloseOpenings settles the gate's close on every told row of tree's issues: none owes an
	// opening, and each takes its next opening number (Postgres.CloseOpenings).
	CloseOpenings(ctx context.Context, tx pgx.Tx, tree string) error
	// FillTold writes each step of versions on the record of agent of issue's audience where the
	// record knows no version of that step, and leaves every step it knows as it stands
	// (Postgres.FillTold).
	FillTold(ctx context.Context, tx pgx.Tx, issue string, audience DesignAudience, agent claim.Agent, versions map[DesignStep]int, at time.Time) error
	// DesignNewsPending says whether a reconcile of tree's news (DesignNewsReconcile) is queued and
	// has not begun to run at now (Postgres.DesignNewsPending).
	DesignNewsPending(ctx context.Context, tx pgx.Tx, tree string, now time.Time) (bool, error)
	// DesignNewsWaiting says whether a reconcile of tree's news has not begun to run at now, and
	// holds each such row until tx ends, so no lane claims it before tx commits
	// (Postgres.DesignNewsWaiting).
	DesignNewsWaiting(ctx context.Context, tx pgx.Tx, tree string, now time.Time) (bool, error)
	// DesignChangesOf is the recorded change set of each of pairs that has one, by pair.
	DesignChangesOf(ctx context.Context, tx pgx.Tx, pairs []VersionPair) (map[VersionPair]DesignChanges, error)
	// PutDesignChanges records the change set of one pair; a pair already recorded read keeps
	// its row (Postgres.PutDesignChanges).
	PutDesignChanges(ctx context.Context, tx pgx.Tx, changes DesignChanges) error
	// DesignHistoryUnreadOf is the recorded unread review history of each of questions that has
	// one, by question, as the rows stand; a row counts only while no reconcile of the tree that
	// asks it is pending, which its caller weighs (DesignHistoryUnread).
	DesignHistoryUnreadOf(ctx context.Context, tx pgx.Tx, questions []DesignHistoryQuestion) (map[DesignHistoryQuestion]DesignHistoryUnread, error)
	// PutDesignHistoryUnread records that the review history could not answer one question,
	// replacing the reason and time an earlier reconcile recorded of it.
	PutDesignHistoryUnread(ctx context.Context, tx pgx.Tx, unread DesignHistoryUnread) error
	// ClearDesignHistoryUnread deletes what the record holds of question's unread review history,
	// once the history has answered it.
	ClearDesignHistoryUnread(ctx context.Context, tx pgx.Tx, question DesignHistoryQuestion) error
	// RootAsk is the mirror row of ask on issue, nil when it has none.
	RootAsk(ctx context.Context, tx pgx.Tx, issue, ask string) (*RootAsk, error)
	// PutRootAsk writes ask's mirror row, unless any of the stored row's fences (Seq, WaitingOnSeq,
	// ClosedSeq) or person's acts is newer than ask's: the caller merges an event into the row it
	// read, and a row it did not read is never rolled back.
	PutRootAsk(ctx context.Context, tx pgx.Tx, ask RootAsk) error
	// RootAsks is the mirror rows of each of issues, by issue and then ask, in one read.
	RootAsks(ctx context.Context, tx pgx.Tx, issues []string) (map[string][]RootAsk, error)
	// StartHandout records that the daemon gives issue's architect work now: HandoutSeq rises to
	// the highest Dispatch sequence the record holds of the issue (its last observation, the claim
	// its Dispatch mirror shows, its wait's start, every fence and person's act of its mirrored
	// asks, its gate's reviews), DeclaredSeq clears, and an issue with no catch-up cursor (recorded
	// before it existed) gets one at 0, so its next catch-up reads from this handout.
	StartHandout(ctx context.Context, tx pgx.Tx, issue string) error
	// TakeInThrough records work the daemon gives issue's architect about an event at seq (a
	// design-changes notice): HandoutSeq rises to seq, and DeclaredSeq clears only when it is at or
	// below seq, so a hand-back newer than that event, applied first, still stands.
	TakeInThrough(ctx context.Context, tx pgx.Tx, issue string, seq int64) error
	// Declare records a hand-back to a person at mark: DeclaredSeq becomes the greater of itself and
	// mark.Seq, and DeclaredAt the newest hand-back's time.
	Declare(ctx context.Context, tx pgx.Tx, issue string, mark EventMark) error
	// ClearDeclared clears DeclaredSeq: nothing the architect handed back is still with the person.
	ClearDeclared(ctx context.Context, tx pgx.Tx, issue string) error
	// CaughtUpSeq is the Dispatch sequence the boot catch-up last applied issue's event log
	// through, and whether the issue has a cursor at all: an issue recorded before the cursor
	// existed and given no work by this release since has none (its first catch-up replays
	// nothing); one recorded since, or handed work since (StartHandout), starts at 0.
	CaughtUpSeq(ctx context.Context, tx pgx.Tx, issue string) (int64, bool, error)
	// SetCaughtUp raises issue's catch-up cursor to seq; it is never lowered.
	SetCaughtUp(ctx context.Context, tx pgx.Tx, issue string, seq int64) error
	// RestartCaughtUp sets issue's catch-up cursor back to 0, so its next catch-up reads from its
	// last handout: a re-admission's new generation, whose old generation's events are not its own.
	RestartCaughtUp(ctx context.Context, tx pgx.Tx, issue string) error
	// PutAssignments records rows, the answers drawn for issue, and reports how many rows it
	// wrote. Each is written once: an experiment issue already holds a row for keeps that row
	// whatever is passed for it now, so a later pass under another mode leaves a unit on the arm
	// it has been running under, and nothing ever updates a row. Writing nothing is no error, and
	// an issue the daemon holds no record of — an operator's spawn — takes no row at all.
	PutAssignments(ctx context.Context, tx pgx.Tx, issue string, rows []Assignment) (int, error)
	// CarryAssignments settles the assignments of key, a child handed over as a tree of its own,
	// from the tree it left: every tree-unit assignment of from's root copied verbatim — its arm,
	// its mode and the instant it was drawn — and then each experiment of settled, the experiments
	// declared at the hand-over, written at no variant, no mode and no instant for the experiments
	// the copy left unwritten. Every row is marked carried, and every write is the write-once one,
	// so an experiment the old tree held a tree row for keeps the copy, one it held none for is
	// settled at no variant and is never drawn for later, and a row key already holds stands. It
	// reports how many rows it wrote.
	//
	// An issue-unit row of the old root is left where it is: it is that one issue's own answer,
	// shown to no other issue of the tree and read back under its own key alone, so the child
	// ran in no arm of that experiment before the hand-over and is settled at none by it.
	//
	// project is the normalized runtime token tree_lifecycles is keyed by, whose row for from is
	// the fact that the old tree was opened at all: a child out of a tree the daemon never opened
	// carries nothing, and its own first draw answers for it.
	CarryAssignments(ctx context.Context, tx pgx.Tx, project, key, from string, settled []DeclaredExperiment) (int, error)
	// AssignmentsFor is the assignments of each of issues, by issue and then experiment, in one
	// read; an issue with no assignment has no entry, and an empty list reads nothing. It is the
	// read of the one or two keys a launch asks for.
	AssignmentsFor(ctx context.Context, tx pgx.Tx, issues []string) (map[string][]Assignment, error)
	// Assignments is every assignment the record holds for the issues of the Dispatch project,
	// by issue and then experiment, in one read: what the state's projection asks, which shows
	// every recorded issue of its own daemon's project its own.
	Assignments(ctx context.Context, tx pgx.Tx, project string) (map[string][]Assignment, error)
	Slots(ctx context.Context, tx pgx.Tx) ([]Slot, error)
	PutSlot(ctx context.Context, tx pgx.Tx, slot Slot) error
	ReleaseSlot(ctx context.Context, tx pgx.Tx, issue string) error
	// MarkSlotWait records whether issue's slot holder waits on another issue while it keeps the
	// slot (Slot.WaitsSince). Where waits is true it writes at on a row of slot_waits, and only
	// where no row stands, so the wait keeps the moment it began; where waits is false it deletes
	// the row. Its one caller is the admission pass (admit's markSlotWaits), which calls it for
	// each holder whose waits went from none to some or from some to none. A slot given back
	// takes its row with it.
	MarkSlotWait(ctx context.Context, tx pgx.Tx, issue string, waits bool, at time.Time) error
	// ReleaseSlotForWait takes issue's slot away because it waits on another issue and records
	// that it did, in one statement: the row is deleted and Issue.ReleasedForWaitAt set to at, so
	// no pass can ever read a row gone with no mark, which would say the issue never started, or
	// a mark beside a row, which would say it waits while it holds its place against the cap.
	ReleaseSlotForWait(ctx context.Context, tx pgx.Tx, issue string, at time.Time) error
	// ClearReleasedForWait sets Issue.ReleasedForWaitAt back to null: the issue holds a slot
	// again, or holds none for a reason that is not a wait.
	ClearReleasedForWait(ctx context.Context, tx pgx.Tx, issue string) error
	// ReleaseTreeSlots frees the slot of every issue of tree and clears Issue.ReleasedForWaitAt
	// from every issue of it, and answers the issues whose slot it freed, in slot order: the
	// re-admission of the tree's own root, which ends the generation those rows and marks were of
	// (admit's releaseTreeSlots).
	ReleaseTreeSlots(ctx context.Context, tx pgx.Tx, tree string) ([]string, error)
	// OweMembers sets Issue.MembersOwed on the root key: its re-admission has started a generation
	// whose members are still to be brought back (admit's readmit).
	OweMembers(ctx context.Context, tx pgx.Tx, key string) error
	// ClearMembersOwed sets Issue.MembersOwed back to false on the root key: its members came back
	// with its promotion, or with the pass that found its tree running first.
	ClearMembersOwed(ctx context.Context, tx pgx.Tx, key string) error
	// RecordClaimLeft writes Issue.ClaimLeft of key, nil clearing it: a claim release's entry of why
	// it left the issue's claim, and its only writer. A key with no record writes nothing and is
	// no error, since the release runs for an issue the daemon may not record.
	RecordClaimLeft(ctx context.Context, tx pgx.Tx, key string, left *ClaimLeft) error
	// MarkBranchStarted records generation as the newest generation of issue whose start of the
	// working copy at the issue's branch has run (Issue.BranchStartedGeneration), its only writer:
	// the supervisor marks it once the shim has started the working copy there, before the task
	// reaches the agent. It only raises the mark — a generation at or below the recorded one
	// writes nothing — so a late write of an earlier generation's start never lowers it, and a
	// key with no record matches no row and writes nothing.
	MarkBranchStarted(ctx context.Context, tx pgx.Tx, issue string, generation uint64) error
	// OpenTreeLifecycle binds an admission fact's root start rows to one durable tree epoch before
	// the fact commits. A reserved cleanup returns treelifecycle.ErrCleanupReserved without
	// admitting work.
	OpenTreeLifecycle(ctx context.Context, tx pgx.Tx, project, tree string, authority treelifecycle.Authority) (treelifecycle.Lifecycle, error)
	// TreeLifecycle is the tree's lifecycle under the project token, and whether it has one, read
	// without opening anything (treelifecycle.Read).
	TreeLifecycle(ctx context.Context, tx pgx.Tx, project, tree string) (treelifecycle.Lifecycle, bool, error)
	// TreeLifecycles is the lifecycle of each of trees, by tree, in one read, opening nothing: the
	// lifecycles a single look over many trees needs, rather than a read per tree under the fact
	// lock. A tree with no row has no entry, and no trees reads nothing. project is the claim
	// project token the tree_lifecycles table is keyed by, the value OpenTreeLifecycle takes, not
	// the Dispatch project key.
	TreeLifecycles(ctx context.Context, tx pgx.Tx, project string, trees []string) (map[string]treelifecycle.Lifecycle, error)
	// ControllerSession is the session that holds the current controller registration of the
	// Dispatch project key project (controller.Record.Session, which controller.Record.Registered
	// tests), read from the controllers table under the project token (claim.ProjectToken) `legion
	// controller start` mints under, and "" when no session holds one. A caller that wants whether
	// some session holds the registration reads this and compares against "".
	ControllerSession(ctx context.Context, tx pgx.Tx, project string) (string, error)
	// ControllerNoticePending says whether the outbox of the Dispatch project key project still
	// holds an unpublished controller notice of kind, so a wake is never queued behind an
	// identical one. Issue "" reads every issue of the project, which is what a wake about the
	// project alone asks; an issue, and with it a role and a claim, narrow the read to that one
	// claim's own rows, for a kind whose notice stands per claim (NoticePerClaim): a claim token
	// to the rows that name it (Notice.Claim), and a role with no token to that role's rows that
	// name no claim, its own claim's. A role and a token of "" narrow nothing further, so an issue
	// alone reads every row of that issue.
	ControllerNoticePending(ctx context.Context, tx pgx.Tx, project string, kind NoticeKind, issue string, role claim.Role, token claim.Token) (bool, error)
	// ControllerNoticesPending is that same read made of many issues at once: the issues among
	// issues whose own unpublished controller notice of kind the outbox of the Dispatch project
	// key project still holds, as a set keyed by issue. It is the one statement above with the
	// issue term taken as a list, in the caller's own transaction, so every issue's answer here is
	// the answer ControllerNoticePending gives it; role narrows each issue's rows to that role
	// exactly as it does there, and a role of "" narrows nothing. No issues at all reads nothing —
	// the query is not made — and a wake about the project alone, which names no issue, is the
	// single read's ask and not this one's.
	//
	// It is for the caller that must ask this of every root of one pass and may make no read per
	// root: the stalled-tree rule asks it of the trees it is about to tell (admit's
	// tellStalledTrees), on every pass (the pass rule on admit's Admission.Apply) and every boot.
	ControllerNoticesPending(ctx context.Context, tx pgx.Tx, project string, kind NoticeKind, issues []string, role claim.Role) (map[string]struct{}, error)

	// PersonHandoverPending says whether outbox still holds a dispatch_status row of issue whose
	// kind is PersonHandoverStatusRow: a finished row is deleted, so any such row
	// is one still to run or retrying. Admission and the workflow queue no second such row, and no
	// triage wake, for the issue while one is pending; the issue's other status rows, a hand-over
	// row among them, are not counted.
	PersonHandoverPending(ctx context.Context, tx pgx.Tx, issue string) (bool, error)
	// EnqueueGatedSteps writes the one gated_steps_publish row of publish's Dispatch project, due
	// at nextAt, with the project key as its issue. The boot publishes its configured list through
	// the outbox and keeps no record of what it last published, so the row the outbox holds is
	// replaced rather than left standing: a pending row can carry the list of the boot before this
	// one, and that is the list Dispatch would be shown. The table holds one such row per project
	// (20261106041346_gated_steps_publish), so a restart queues no second row, and a row that
	// already says this boot's list is left as it is.
	EnqueueGatedSteps(ctx context.Context, tx pgx.Tx, publish GatedStepsPublish, nextAt time.Time) error
	// EnqueueProjectController queues one publication per project, keyed by the bare project key.
	// If a runner holds the row, the row runs again after that attempt to read the current registration.
	EnqueueProjectController(ctx context.Context, tx pgx.Tx, project string, nextAt time.Time) error
	// EnqueueDesignGates writes the one design_gates_publish row of publish's issue, due at
	// nextAt, with the issue key as its issue. The row the outbox holds is replaced rather than
	// left standing: every change to a gate of that issue writes the whole set again, and a
	// pending row carries the set of the change before this one, which is the set Dispatch would
	// be shown. The table holds one such row per issue (20261110235320_design_gates_publish), so
	// a run of changes queues no second row, and a row that already says this set is left as it
	// is. A replacement of a row a lane holds, whose send carries the older set, marks that lease
	// queued again (queuedAgainMark): the lane keeps the row, and its finish frees the row to run
	// again with the newer set rather than delete it.
	EnqueueDesignGates(ctx context.Context, tx pgx.Tx, publish DesignGatesPublish, nextAt time.Time) error
	// RoleHolders is the session of each claim of issue that holds its role
	// (supervise.HoldsRole), by role, that the claim holds (claim_sessions holds every name of it
	// for that claim): the set a role-holder publication sends.
	RoleHolders(ctx context.Context, tx pgx.Tx, issue string) ([]RoleHolder, error)
	// RecentClaimIssues is every issue of the Dispatch project with a claim that holds its role, or
	// a claim that changed at or after since, in key order: the issues the boot publishes.
	RecentClaimIssues(ctx context.Context, tx pgx.Tx, dispatchProject string, since time.Time) ([]string, error)
	// StatePublished says whether the state events are on (Postgres.PublishState): the switch a
	// writer reads before it judges an event of its own, the admission pass before its block
	// (QueueAdmissionBlock).
	StatePublished() bool
	// JudgedWrites is how many rows tx has written so far to the tables an admission judgement
	// reads, and ok, false when Postgres keeps no such counts (Postgres.JudgedWrites): two counts
	// in one transaction, both ok and equal, say no such row was written between them.
	JudgedWrites(ctx context.Context, tx pgx.Tx) (count int64, ok bool, err error)
	// QueueAdmissionBlock writes block as project's admission block where it differs from the
	// one stored, and when that write changed it queues its state event (StateAdmission, carrying
	// the run the state events were turned on with); a block equal to the stored one writes and
	// queues nothing. It answers whether it queued the event. Its caller reads StatePublished
	// first: a call while the state events are off is refused.
	QueueAdmissionBlock(ctx context.Context, tx pgx.Tx, project string, block AdmissionBlock) (bool, error)
	RankState(ctx context.Context, tx pgx.Tx, project string) (RankState, error)
	PutRankState(ctx context.Context, tx pgx.Tx, project string, state RankState) error
	Enqueue(ctx context.Context, tx pgx.Tx, row OutboxRow) error
	// EnqueueID enqueues row as Enqueue does and returns its id, for a row that claims what it names
	// (ClaimKeptDecisions). It refuses a ready_merge row, whose insert may update another.
	EnqueueID(ctx context.Context, tx pgx.Tx, row OutboxRow) (int64, error)
	// EnqueueStart writes a phase worker's start as a row of its own, taking out the issue's
	// oldest pending start of a phase worker — the supervise start that names a phase and
	// carries its task — that waits for what row waits for, the issue's admission slot
	// (SuperviseRequest.NeedsSlot) or nothing, and that no live lease holds, so however many
	// starts are written before the worker runs the issue holds one per wait, the later one, in
	// the place in the waiting line the first one took: the row written carries the earlier
	// row's creation time, its attempts, when it is next due and the error it last recorded, and
	// its own values where the issue owed no such row. A start that waits for a slot takes out
	// no start that waits for none, nor the other way round: the place in the line is the
	// waiting row's own, and a start claimable at once may not pass what its lane has queued
	// behind that row. It is never the earlier row rewritten — one outbox row is one task, which
	// is what a claim's record of the rows it has taken a task from rests on. A row a lane holds
	// now is not touched, including one it takes while the call waits on its row lock, and the
	// caller's row is written beside it. A lapsed lease holds nothing and is taken out like any
	// other.
	EnqueueStart(ctx context.Context, tx pgx.Tx, row OutboxRow) error
	// OwedStarts is every pending worker start of the Dispatch project key project that waits for
	// its issue's admission slot and that no live lease holds, a row whose lease has lapsed among
	// them, oldest first by creation time and then id — the waiting line's own ordering key for
	// the issues whose work came back (Waiting). An issue holding two of them appears twice,
	// oldest first.
	OwedStarts(ctx context.Context, tx pgx.Tx, project string) ([]OwedStart, error)
	// DueRows is every row of project a lane may run at now — due, under no live lease, in order
	// behind none of its issue's older rows, and, for a lifecycle row, with no other lifecycle row
	// of its issue under a live lease — oldest first, with no lease taken. Issue "" is every issue
	// of project, kinds nil every kind.
	DueRows(ctx context.Context, tx pgx.Tx, project, issue string, kinds []OutboxKind, now time.Time) ([]OutboxRow, error)
	// ClaimRow leases row id for leaseFor from now if a lane may still run it at now, in one
	// conditional update: false is another holder's lease, a lifecycle row of its issue since
	// leased, or a row no longer due, in order, or in the outbox. leaseFor must be positive.
	ClaimRow(ctx context.Context, tx pgx.Tx, id int64, now time.Time, leaseFor time.Duration) (OutboxRow, bool, error)
	// RenewOutboxLease moves the lease on row id to until while leaseToken holds it; renewed false
	// is a lease no longer the caller's, and gone is a row finished rather than leased by another.
	RenewOutboxLease(ctx context.Context, tx pgx.Tx, id int64, leaseToken string, until time.Time) (renewed, gone bool, err error)
	// NextDue is the earliest next_at after now among issue's rows of kinds no live lease holds;
	// false is none. Kinds nil is every kind.
	NextDue(ctx context.Context, tx pgx.Tx, issue string, kinds []OutboxKind, now time.Time) (time.Time, bool, error)
	// BranchQueued says whether the outbox still holds an issue_branch row of issue, whatever its
	// lease or its next_at: the branch the row creates may not exist on GitHub yet. It is
	// OutboxQueued of that kind.
	BranchQueued(ctx context.Context, tx pgx.Tx, issue string) (bool, error)
	// OutboxQueued says whether the outbox still holds a row of kind for issue, whatever its lease
	// or its next_at, the row a lane runs now among them.
	OutboxQueued(ctx context.Context, tx pgx.Tx, issue string, kind OutboxKind) (bool, error)
	// OutboxWaiting is the row of kind for issue that no live lease holds, and whether it found
	// one: a row still to run, which reads the record when it runs. A kind of which one row waits
	// for an issue at a time, as close_read and close_wait_publish do, is queued only where this
	// finds none. A row a lane runs now is not waiting, so a fact its run applies can queue the
	// next. The earliest waiting row is the one answered, and it is held until tx ends, so no lane
	// claims it before the change that relies on it commits.
	OutboxWaiting(ctx context.Context, tx pgx.Tx, issue string, kind OutboxKind) (OutboxRow, bool, error)
	// UnfinishedLanes is each (issue, lane) with a row of project still in the outbox, by issue
	// then lane.
	UnfinishedLanes(ctx context.Context, tx pgx.Tx, project string) ([]LaneKey, error)
	// HeldRows is every due, unleased lifecycle row of project held at now behind a lifecycle row
	// of its issue under a live lease — the oldest such; for a start fenced by its issue_branch
	// row, that row while it runs — by next_at then id. A start behind a branch row no one is
	// running is not listed. Issue "" is every issue of project.
	HeldRows(ctx context.Context, tx pgx.Tx, project, issue string, now time.Time) ([]HeldRow, error)
	// StartsWaitingForPodSince is, for each issue of project, the starts whose row waits because the
	// issue's pod was built without the slot its claim runs in or the role of its step, or, for a
	// start on a task's own branch, by a daemon whose shim cannot adopt that branch
	// (pods.StartWaitsForPodSQL), one for each role, claim and task branch ("" for none) and in the
	// order of its oldest row, each with the claim it acts on (SuperviseRequest.ClaimOf: the claim its
	// row names, else the role's own), the slot that claim runs in (claim.Token.Slot), its branch, and
	// when its wait began: the oldest awaits_pod_since of its rows that wait, the moment by the
	// daemon's clock that the first try of the wait ended (RetryOutbox). It is the daemon's one read
	// of the starts that wait: the served state names each by its claim, and the walk and a launch
	// ask the pod for its slot and whether it can adopt the branch. A role, an issue or a named claim
	// no token spells fails the read, a fault of the record.
	StartsWaitingForPodSince(ctx context.Context, tx pgx.Tx, project string) (map[string][]WaitingStart, error)
	// OpenIntakeGiveUps is what the state shows of project's open give-ups: each consumer's count
	// and newest stream sequence, and the newest records, at most newest, without their headers
	// and payload (intake_failures.go).
	OpenIntakeGiveUps(ctx context.Context, tx pgx.Tx, project string, newest int) (IntakeGiveUps, error)
	// FinishOutbox ends the run of row id that leaseToken holds: it deletes the row, or frees it to
	// run again at once where an enqueue queued it again during the run (Postgres's finishLease). A
	// stale lease's finish is a no-op, so a worker whose lease expired never removes or frees the
	// row its replacement now holds.
	FinishOutbox(ctx context.Context, tx pgx.Tx, id int64, leaseToken string) error
	// FinishLeasedOutbox is FinishOutbox for a transaction that writes another effect with the
	// finish: a stale lease is ErrOutboxLeaseLost, so the caller rolls that effect back rather than
	// committing it beside the replacement worker's own.
	FinishLeasedOutbox(ctx context.Context, tx pgx.Tx, id int64, leaseToken string) error
	// StateRowsAfter is every state row still in the outbox that committed in head's transaction
	// (OutboxRow.StateTx) with a higher sequence, in sequence order: the rows the state lane
	// publishes after head, in head's message or, past the message bound, in the next ones
	// (internal/daemon's stateEvents).
	StateRowsAfter(ctx context.Context, tx pgx.Tx, head OutboxRow) ([]OutboxRow, error)
	// FinishStateRows finishes head under its lease, and with it the rows of head's transaction
	// with sequences above head's and at most through; a lease no longer head's is
	// ErrOutboxLeaseLost and the caller's transaction finishes none of them.
	FinishStateRows(ctx context.Context, tx pgx.Tx, head OutboxRow, through int64) error
	// NameUndeliveredHookPrompt names paragraph (HookPrompt.Undelivered) in the message on issue
	// that names role's undelivered hook prompts, inside tx, and answers when that message posts
	// and whether this call opened it. It takes tx's lock on that role's window of issue first,
	// held until tx ends, so two prompts that end together never both open one. The window it
	// joins is the oldest Dispatch message row of issue whose payload names role's undelivered
	// prompts (MessagePost.HookPrompts) and that no run has had: never attempted, made after
	// now less window, due after now, and under no live lease. A row a post already tried is no
	// open window, though it is held for its retry, since that retry may find the post made and
	// add nothing it carries. Joining appends paragraph to the row's data and renders its body
	// again (UndeliveredHookPrompts.Message), leaving when it is due as it is. With no window to
	// join it opens one: a new row made at now and due window after now.
	NameUndeliveredHookPrompt(ctx context.Context, tx pgx.Tx, issue string, role claim.Role, paragraph string, now time.Time, window time.Duration) (posts time.Time, opened bool, err error)
	RetryOutbox(ctx context.Context, tx pgx.Tx, id int64, leaseToken string, nextAt time.Time, lastErr string, awaitsPodAt *time.Time) error
	PendingStatusWrites(ctx context.Context, tx pgx.Tx, project string) ([]OutboxRow, error)
	// StatePublication is project's counter row (state_publication): the sequence of the newest
	// state row project's daemon committed, 0 while the project has none, and the store id the
	// row was made with, empty while there is none.
	StatePublication(ctx context.Context, tx pgx.Tx, project string) (StatePublication, error)
	Handover(ctx context.Context, tx pgx.Tx, issue string) (*Handover, error)
	PutHandover(ctx context.Context, tx pgx.Tx, handover Handover) error
	CancelTreeHandovers(ctx context.Context, tx pgx.Tx, tree string, generation uint64) error
	DeleteHandover(ctx context.Context, tx pgx.Tx, issue string) error
	// DeleteHandoverAt deletes issue's fence only while it is the one tree and linger generation
	// name: a newer linger's fence on the same issue belongs to its own outbox row.
	DeleteHandoverAt(ctx context.Context, tx pgx.Tx, issue, tree string, generation uint64) error
	// PutStatusWriteAttempt keeps the attempt of the identity of a next change's status write,
	// made at the row's first attempt and moved to the attempt's read sequence at a later one,
	// only while leaseToken holds the row, and answers false, writing nothing, where it does not
	// (status_write_ids.go).
	PutStatusWriteAttempt(ctx context.Context, tx pgx.Tx, id StatusWriteID, leaseToken string) (bool, error)
	// StatusWriteOfRow is the identity outbox row row kept, nil for none.
	StatusWriteOfRow(ctx context.Context, tx pgx.Tx, row int64) (*StatusWriteID, error)
	// StatusWriteByID is the identity whose UUID writeID names, nil for none.
	StatusWriteByID(ctx context.Context, tx pgx.Tx, writeID string) (*StatusWriteID, error)
	// MatchStatusWrite records seq, the sequence of the write's event the consumer met, on the
	// identity writeID names where it has none.
	MatchStatusWrite(ctx context.Context, tx pgx.Tx, writeID string, seq int64) error
	// BumpStatusWriteKey adds one to the key round of outbox row row's identity while leaseToken
	// holds the row, and answers whether it did.
	BumpStatusWriteKey(ctx context.Context, tx pgx.Tx, row int64, leaseToken string) (bool, error)
	// OpenStatusWrites is whether issue has an identity the consumer has not matched whose read
	// sequence is at or above seq, the record's.
	OpenStatusWrites(ctx context.Context, tx pgx.Tx, issue string, seq int64) (bool, error)
	// SweepStatusWrites deletes each identity of project's issues whose outbox row is gone and
	// whose read sequence is below its issue's record's, and answers how many it deleted.
	SweepStatusWrites(ctx context.Context, tx pgx.Tx, project string) (int64, error)
	ReleaseRetry(ctx context.Context, tx pgx.Tx, issue string) (*ReleaseRetry, error)
	PutReleaseRetry(ctx context.Context, tx pgx.Tx, retry ReleaseRetry) error
	DeleteReleaseRetry(ctx context.Context, tx pgx.Tx, issue string) error
	// HandedOverRoot is issue's record as a root a hand-over created, nil for none;
	// PutHandedOverRoot records it.
	HandedOverRoot(ctx context.Context, tx pgx.Tx, issue string) (*HandedOverRoot, error)
	PutHandedOverRoot(ctx context.Context, tx pgx.Tx, root HandedOverRoot) error
	// WaitingNotices is every notice row of project's issues not yet due at now, oldest first.
	WaitingNotices(ctx context.Context, tx pgx.Tx, project string, now time.Time) ([]OutboxRow, error)
	// ExpediteOutbox makes row due at now if it was due later, returning whether it moved the row.
	// It takes the row, not its id, so a caller that wakes the row's lane has its issue and kind.
	ExpediteOutbox(ctx context.Context, tx pgx.Tx, row OutboxRow, now time.Time) (bool, error)
	// DropCatchUps deletes every catch-up notice row of issue the outbox still holds, a re-held copy
	// and a row the runner has leased included, but for two a drop would lose a person's decision
	// from. The first is a row whose publish told the decisions it named (KeptToldSource) and whose
	// forget has not committed yet: that row still owes them that forget, which its next run makes,
	// and dropping it would release them for the fresh catch-up to tell a second time. The second is
	// a row that carries kept decisions while any row of its telling (itself, the row it copies, or
	// a copy of either) holds a claim (a non-empty lease_token), whatever lease_until says: its lane
	// runs the row it claimed to its settle even past its lease, and the drop would release what it
	// named for the fresh catch-up, written in the same transaction, to name again — telling the
	// architect that already has the publish in its hands a person's decision twice. Such a row is
	// left for its own ending to settle what it claims (and a row a dead run left claimed waits for
	// the sweep to claim and settle it after its lease lapses): its publish forgets exactly what it
	// named (ForgetKeptDecisions), but for a kept approval that the told standing alone withheld from
	// a text published under its key before the telling (KeptApprovalWithheldSource), which it leaves
	// KEPT (workflow.KeptApprovalWithheld), a newer catch-up that supersedes it hands those rows over
	// (workflow.Engine.HandOverKept), and every other ending leaves them to the row's deletion, for the
	// architect's next ready to name. A claim of one of the issue's catch-ups and this drop are
	// serialized by an advisory lock keyed by the issue, which ClaimRow takes too: a claim either
	// commits before the drop reads the tokens, and is seen, or it waits for the drop and claims
	// nothing when the drop deleted its row (TestDroppingCatchUpsLeavesTheRowALaneIsLeasing,
	// TestDroppingCatchUpsWaitsForTheClaimOfACopyAReholdQueued). The drop locks no outbox row before
	// its delete, since a lane finishing a catch-up waits on the decisions its caller holds
	// (TestDroppingCatchUpsWaitsOnNoRowAFinishIsDeleting). A leased row with no decisions is
	// dropped as before: the runner executes it from memory, and the notice executor publishes it
	// only while OutboxLeased still finds it, so a dropped row is delivered only when the drop lands
	// during its publish, a duplicate the fresh catch-up follows. A dropped catch-up's decisions are
	// released with its row and named again by the fresh catch-up, written in the same transaction as
	// the drop: only a published catch-up forgets them. It answers the ids of the rows it dropped,
	// so that a caller whose wake pacing holds one of them gives up that row's place in its queue
	// (the daemon's projectRecords.DropCatchUps).
	DropCatchUps(ctx context.Context, tx pgx.Tx, issue string) ([]int64, error)
	// DropStatusWrites deletes every Dispatch status write of issue the outbox still holds, a row
	// the runner has leased included; one mid-attempt can still reach Dispatch, and its finish then
	// finds nothing to delete.
	DropStatusWrites(ctx context.Context, tx pgx.Tx, issue string) error
	// DropSetBacksOver deletes every set-back of issue (ReassertStatusRow) that undoes status, a
	// row the runner has leased included: a sign-off that is taken drops, in its own transaction,
	// the set-back of retro its route queued before its write, and any other set-back of a retro,
	// which the acceptance now stands for. A runner mid-attempt reads the record under the issue's
	// lock and finds the acceptance recorded, so it writes nothing back (the outbox's
	// overAcceptance).
	DropSetBacksOver(ctx context.Context, tx pgx.Tx, issue, status string) error
	// DropOutboxRows deletes each outbox row of rows by id, a row a runner has leased included. Pass
	// only rows whose executor reads its lease (OutboxLeased) before it acts, a notice or a status
	// row: such a runner mid-attempt finishes the row with nothing done, and its finish then finds
	// nothing to delete. Every other executor runs its payload and fences only at its finish, so a
	// row of another kind deleted under its lease would still act.
	DropOutboxRows(ctx context.Context, tx pgx.Tx, rows []int64) error
	// DropUnfencedCheckWakes deletes only the wakes of the named check that carry no wakeAt.
	// Unnamed legacy wakes can belong only to the newest check at generation zero.
	DropUnfencedCheckWakes(ctx context.Context, tx pgx.Tx, check ProductionCheck) error
	// OutboxLeased reports whether row id is still in the outbox under leaseToken: false once
	// another transaction deleted it while the runner held it (DropCatchUps, DropOutboxRows).
	OutboxLeased(ctx context.Context, tx pgx.Tx, id int64, leaseToken string) (bool, error)
	// TreeIssues is every issue of tree, the root included, by key.
	TreeIssues(ctx context.Context, tx pgx.Tx, tree string) ([]Issue, error)
	// EarlierNotices is every unfinished notice row of tree's issues written before row id, oldest
	// first: the rows the fence reads, from which the daemon keeps those that go to the same
	// architect as the later one (its earlierNoticeFor), since a child's own architect and the
	// root's each take notices of the one tree.
	// Each row comes whole, its next_at among it, so the holder can wait for the moment the row it
	// waits behind is due rather than climb a backoff to it (the daemon's deliverNotice, whose
	// fence waits with wait.Until for a catch-up the wake pacing holds).
	EarlierNotices(ctx context.Context, tx pgx.Tx, tree string, id int64) ([]OutboxRow, error)
	// TreeCloses is every tree-close row (SuperviseRequest's "tree_close") queued for tree on an
	// issue that still stands in tree, oldest first.
	TreeCloses(ctx context.Context, tx pgx.Tx, tree string) ([]OutboxRow, error)
	// RoleRun reads one claim's run of issue as its record stands (RunKey): the claim with token,
	// and the queued supervise rows of that claim of role.
	RoleRun(ctx context.Context, tx pgx.Tx, token claim.Token, issue Issue, role claim.Role) (RoleRun, error)
	// RoleRuns is RoleRun for a bounded batch, keyed by token. Each batch reads its queued starts
	// and claims from the caller's transaction snapshot rather than one query pair per role.
	RoleRuns(ctx context.Context, tx pgx.Tx, keys []RoleRunKey) (map[claim.Token]RoleRun, error)
	// RoleClaims is the claims of tokens alone, keyed by token: RoleRuns' second statement
	// without its first, for a caller that judges a run by its claim and reads no queued start
	// beside it. A token the store holds no claim for is absent, the nil claim RoleRuns reports.
	RoleClaims(ctx context.Context, tx pgx.Tx, tokens []claim.Token) (map[claim.Token]*RoleClaim, error)
	// QueuedLookStarts is every start row of a production check look (SuperviseRequest.CheckLook
	// above 0) queued on issue for role, oldest first, whatever generation it carries: a look's
	// start is fenced on its check, its look and the look's id rather than on the generation (the
	// outbox's checkLookHolds), so a row queued before the issue's last run carries the generation
	// before it. The boot reads it (workflow's RepairOpenChecks).
	QueuedLookStarts(ctx context.Context, tx pgx.Tx, issue string, role claim.Role) ([]SuperviseRequest, error)
}

// WaitingStart is a start row that waits because its issue's pod was built without the slot its
// claim runs in or the role of its step, or cannot adopt the task branch it starts on, and when
// that wait began: the oldest awaits_pod_since of the rows that wait with that role, claim and
// branch (Store.StartsWaitingForPodSince). Role is the role of the step; Token is the claim the
// start acts on (SuperviseRequest.ClaimOf), the claim its row names or the role's own, which the
// served state names it by; Slot is the slot that claim runs in (claim.Token.Slot), a name no role
// need have (`implementer-2`), which the walk and a launch ask the pod for; Branch is the start's
// task branch (SuperviseRequest.Branch), "" for the issue's own.
type WaitingStart struct {
	Role   claim.Role
	Token  claim.Token
	Slot   claim.Agent
	Branch string
	Since  time.Time
}

// RoleRunKey identifies one claim's run of an issue as the issue's record stands: the claim with its
// token, and the role's supervise rows of that claim (rows that name it, or name none where it is
// the role's own claim) the outbox's generation fence lets act (Issue.GenerationOf), a start at the
// generation a start of the role serves and every other row at the issue's own generation. The
// two differ for a tree root's architect after the root's next change, whose starts serve the
// tree's run and whose stops serve the root's own generation. RunKey is its one constructor, so no
// reader picks a generation the fence does not hold the row to.
type RoleRunKey struct {
	token  claim.Token
	issue  string
	role   claim.Role
	starts uint64
	others uint64
}

// RunKey is the key of the run of the claim token, of role, of issue, as issue's record stands.
func RunKey(token claim.Token, issue Issue, role claim.Role) RoleRunKey {
	return RoleRunKey{token: token, issue: issue.Key, role: role, starts: issue.GenerationOf("start", role), others: issue.Generation}
}

// Token is the claim token whose run the key reads.
func (k RoleRunKey) Token() claim.Token { return k.token }

// RoleRun is what the store holds of one claim's run of an issue (RoleRunKey): the queued
// supervise rows of that claim of the role (rows that name it, or name none where it is the role's
// own claim), oldest first (finishing deletes a row, so each is one the outbox has not run), and
// the claim with the key's token, nil when this daemon has none.
type RoleRun struct {
	Queued []QueuedSupervise
	Claim  *RoleClaim
}

// QueuedSupervise is one queued supervise row: its id, which orders it against the others and
// against the newest start run on the claim, its request, how many of its runs ended without
// success, whether a lane holds it under a live lease, and how long ago it was queued.
//
// Attempts is the row's attempts. The outbox adds one each time a run of the row ends without
// success and leaves the row queued for its backoff, a failure or a wait alike (wait.ErrWaiting:
// internal/daemon's outbox settle, then Store.RetryOutbox), and a run that succeeds deletes the
// row.
//
// Running is whether a lane holds a live lease on the row: its lease_token is set and its
// lease_until is after now(), so the outbox is running the row now. A lapsed lease holds nothing.
// A lane that dies mid-run records neither the row's finish nor its retry, so the row keeps that
// lane's token and a lease_until in the past until the outbox's sweep wakes its lane and the lane
// runs it again (internal/daemon's outbox_lanes.go); the store's own due predicate reads such a
// row as free (outboxUnleasedDue), and Running reads it as a row between runs: a live lease is a
// token that is set and a lease_until after now().
// lease_until is the daemon's clock at the claim, or at the lane's latest renewal, plus the
// outbox's lease (internal/daemon's outboxLease), and it is compared here with the store's now(),
// as Age is; the two clocks agree on a deployment to far less than that lease. The
// other ends of a run leave no lease at all: Store.RetryOutbox clears it, and a finished row is
// deleted.
//
// Age is now(), the start of the reading transaction, less created_at, both in the store's own
// clock. A row a transaction that began later wrote reads a negative age, which is inside any
// bound. It is read from created_at because a row the outbox runs again in place keeps it, where
// next_at moves with every backoff. It is read in the store's clock because created_at is the
// database's now() at the start of the transaction that wrote the row, and subtracting it from
// the daemon's clock would read the skew between the two clocks as age (the same reason
// Notice.PacedFrom gives).
type QueuedSupervise struct {
	ID       int64
	Request  SuperviseRequest
	Attempts int
	Running  bool
	Age      time.Duration
}

// RoleClaim is a claim as RoleRun reads it: its state, its launch (generation), the word for what
// last failed it (failure_cause), the tree it is in, who suspended it while it is suspended, the
// newest start the outbox ran against it (last_start_row), the update round it is in
// (update_round), the write mark its retirement took (retired_at_write_mark), the phase entry
// it was last given work of (given_entry), the moment its agent last said it was ready
// (last_ready), its handshake of the last entry it was queued a task of (handshake_entry,
// handshake_generation, handshake_queued_at, handshake_confirmed_at), the moment its agent last
// stepped (step_at, turn_started_at), what its own session last reported it was doing
// (activity_at, activity_background, activity_next_reminder_at), and the task it holds, nil for
// none, with the task's delivery id, generation, phase, entry, the moments it was queued and
// confirmed, whether a let-go took it back from a turn (interrupted), and the production check
// look it was queued for with that look's id (check_look, check_opened_at, look_id). The
// delivery id is what says the task is the daemon's own delivery of a relaunch's record
// (supervise.Delivery.Relaunch), which a reader of a run reads as no work of the claim's
// (supervise.HoldsTask: workflow's owed and readyWorkerTask), and the look and its id are what say
// a look's task whose look no longer holds is no work either (LookHolds: readyWorkerTask).
type RoleClaim struct {
	State supervise.ClaimState
	// Launch is the claim's launch (claims.generation, supervise.Claim.Generation). Its one reader
	// is the move into merging, which tells the merger's launch the merge forward it owes
	// (workflow's askMergerAtEntry).
	Launch       uint64
	Tree         string
	SuspendedBy  supervise.SuspendSource
	LastStartRow int64
	// UpdateRound is the round the claim is in, "" when none is open: a pod round over its pod
	// or its own plugin round (supervise.Claim.UpdateRound). A rule over a run reads it to tell
	// a worker the round itself prompts, whose replacement is what starts it again, from one
	// nothing will prompt (workflow.SilentPhaseWorker).
	UpdateRound string
	// Step is the claim's record of its agent's last step as far as the two columns this read
	// takes it: At from step_at and TurnStartedAt from turn_started_at, both of them the zero
	// time where the column is null, and none of the call's own fields (supervise.StepRecord,
	// whose other columns say which call was open and are no rule's to read). It is the whole
	// record rather than one moment so that a reader asks it the one question the record
	// answers, supervise.StepRecord.LastStep, as the daemon's stall backstop asks it, and so no
	// second reading of "the last step" is written anywhere.
	//
	// What it is for: a rule over a run that must tell a worker still moving from one nothing
	// will prompt (workflow.SilentPhaseWorker, whose lastStep this is) needs the moment from
	// the record, because the one reader that has the live claim at hand is the sweep over the
	// supervisor, and admission has no claim of that supervisor at all (admit's silentWorkers).
	Step supervise.StepRecord
	// ActivityAt, ActivityBackground and ActivityNextReminderAt are the activity report of the
	// process this claim runs now (POST /legion/v1/claims/activity, store's PutClaimActivity):
	// when that session read what it was doing, zero for one that has reported nothing; whether
	// that reading found background work of the session's own running; and when the phase
	// reminder armed in that session is due, zero when none was live. The kinds that report
	// named (activity_kinds) are no part of this read: a rule over a run asks whether such work
	// is running, never what it is, where the idle release names the kinds in the hold it
	// records.
	//
	// A report an earlier process of this claim made is no report, and these three read as the
	// zero values that say nothing has been reported: the launch that replaced that process
	// cleared it (store's putClaim, which clears the four activity columns on every write that
	// moves the claim's generation). So a worker whose pod was replaced while a background task
	// of its own ran reads here as what it is — a session that has said nothing yet — rather
	// than as one still waiting on work its replacement killed.
	//
	// What they are for: a worker that waits on its own async job or subagent, and one whose own
	// phase reminder is still ahead of it, take no step and are no workers nothing will prompt
	// (workflow.SilentPhaseWorker). The idle release holds a pod on these same two readings
	// (workflow's IdleRelease, IdleHoldBackgroundWork and IdleHoldReminder), the reminder only of
	// the worker of the open phase that owes it, so not of the agent of a retro after a close.
	ActivityAt             time.Time
	ActivityBackground     bool
	ActivityNextReminderAt time.Time
	// RetiredAtWriteMark is the number outbox_write_mark_seq handed the write that recorded this
	// claim's retirement (store's putClaim, whose doc holds what that sequence orders and what it
	// does not), and 0 for a claim that has never retired and for one an earlier release retired,
	// which recorded the moment nowhere. What it is for: its one reader weighs the write mark of a
	// start row the issue owes against it, to tell a row the workflow wrote after the stop from one
	// already written when the stop was recorded (admit's stopOutlivedStart). It says nothing about
	// a claim that is not retired now, which is the only state that reader looks at.
	RetiredAtWriteMark int64
	// GivenEntry is the phase entry of the last task this claim was queued
	// (supervise.Claim.GivenEntry), and 0 for a claim that has been queued no task carrying one.
	// Its reader is the admission pass, which tells a claim behind the entry its role's phases
	// row names — one owed that entry's work — from one already holding it.
	GivenEntry int64
	// LastReady is when the claim's agent last said it could be prompted (supervise.Claim.LastReady,
	// last_ready), and the zero time for a claim whose agent never has. The ready of every launch
	// writes it, a relaunch's included (supervise's ready). Its readers are the first stall arm
	// (admit's architectTookNothing): a task waits for an agent that is up to take it, so while
	// the claim is ready, working or idle the arm counts the task from the later of its entry's
	// first queueing and this moment; and a production check's look bound after a project's
	// pause (internal/daemon's lookBoundAfterPause), which counts from no earlier than this moment
	// where it is after the pause's end.
	LastReady time.Time
	// Handshake is the claim's handshake of the last entry it was queued a task of
	// (supervise.Claim.Handshake): that entry, the run its task was of, when a task of it was
	// first queued to the claim and when a turn first confirmed one, the zero value where the
	// claim was queued no task carrying an entry. The claim's machine writes the queued moment
	// at the first queue of an entry and keeps it through every later task of the same entry and
	// run, a re-send after an unconfirmed retirement among them (supervise's EntryHandshake
	// queued), where the task's own QueuedAt is that later task's, and it keeps the first
	// confirmation through every later relaunch, but for one a refusal or a let-go says no turn
	// of the worker made (supervise's EntryHandshake unconfirmed). Its readers are the first
	// stall arm (admit's architectTookNothing), which counts the task of an entry from when that
	// entry was first queued, as R7 says (dispatch://INFRA-2614), and the third (admit's
	// architectSlowBeforeGate), which counts its bound from no earlier than that first
	// confirmation where there is one.
	Handshake supervise.EntryHandshake
	Pending   *supervise.Delivery
}

// TreeLingers says whether tree lingers after its close: its root is recorded with a linger
// deadline, which re-admission clears. Linger holds every member where it stood, so nothing in such
// a tree transitions, starts a worker, or records a completion.
func TreeLingers(ctx context.Context, store Store, tx pgx.Tx, tree string) (bool, error) {
	root, err := store.Issue(ctx, tx, tree)
	return root != nil && root.Lingers(), err
}

// ArchitectOfTree says whether architect is an architect of issue's tree now: the architect of the
// tree's root (issue.Tree), or of a member the record holds in that tree, a sub-architect. It is
// the one rule of who owns an issue, and both readers of that hold to it: an architect's call on a
// recorded issue (api's architectForIssue, register_plan, and rerun_child's childOfTree over the
// tree it read, ArchitectOfTreeIn) and the giver of a stored plan at the issue's first step
// (PlansOfEarlierOwners, which the workflow's gateOpened reads). So an
// architect whose issue moved to another tree, or whose tree the issue left, is no owner of it any
// longer, whatever tree its claim was registered in. A claim that ends in no architect role is
// none; a member whose key yields no claim token holds no claim, so it matches nothing. The tree
// root's architect, the owner of most issues, is answered from issue alone; only another
// architect costs the read of the tree.
func ArchitectOfTree(ctx context.Context, store Store, tx pgx.Tx, architect claim.Token, issue Issue) (bool, error) {
	return architectOfTree(architect, issue, func() ([]Issue, error) { return store.TreeIssues(ctx, tx, issue.Tree) })
}

// ArchitectOfTreeIn is ArchitectOfTree over members, the records of issue's tree that the caller
// read already (Store.TreeIssues), so a request that judges more of the tree than its owner reads
// the tree once (api's childOfTree).
func ArchitectOfTreeIn(architect claim.Token, issue Issue, members []Issue) (bool, error) {
	return architectOfTree(architect, issue, func() ([]Issue, error) { return members, nil })
}

// architectOfTree is the rule of ArchitectOfTree, with members the records of issue's tree, read
// only where the architect is not the tree root's.
func architectOfTree(architect claim.Token, issue Issue, members func() ([]Issue, error)) (bool, error) {
	if _, agent, ok := architect.Cut(); !ok || agent != claim.Agent(claim.RoleArchitect) {
		return false, nil
	}
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return false, fmt.Errorf("the architects of the tree of %s: %w", issue.Key, err)
	}
	architectOf := func(key string) bool {
		token, err := claim.NewToken(project, key, claim.RoleArchitect)
		return err == nil && token == architect
	}
	if architectOf(issue.Tree) {
		return true, nil
	}
	tree, err := members()
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(tree, func(member Issue) bool { return architectOf(member.Key) }), nil
}

// OwnerRule is which architects own an issue for an architect's request on it, the rule the
// request's route judges and its fact judges again under the fact lock (workflow's Engine.Apply):
// OwnerOfTree, every architect of the issue's tree (ArchitectOfTree), for register_plan and
// stop_task; or OwnerAbove, of those the issue's own architect or one above it in its tree
// (ArchitectAbove), for sign_off, request_backward_move, retry_or_escalate, close_root and
// register_gate.
type OwnerRule int

const (
	OwnerOfTree OwnerRule = iota
	OwnerAbove
)

// ArchitectAbove says whether architect owns issue for a request that only the issue's own
// architect or one above it in its tree makes: architect is the architect of issue, or of an issue
// above it through its recorded parents in its tree, and the tree root's architect owns every
// issue of the tree. So a sub-architect, which holds a grant for the whole tree and can name any
// issue of it, owns its own issue and those under it, never the root or a sibling. A chain that
// leaves the tree before it reaches architect's issue (no parent on a child, a parent not recorded
// or recorded in another tree, a cycle) ends at the tree root, whose architect owns the issue: a
// human's re-parent in Dispatch leaves an issue's tree as it was (admit's recordObservation),
// except a root that never ran, which joins its parent's live tree (workflow/adopt.go), and the
// notice router ends the same walk at the same place (OwningArchitect), so the architect the
// reviewer's phase-finished notice reaches is the one that may accept the issue. An architect this
// answers true for is an architect of the issue's tree (ArchitectOfTree), since the
// walk stays in that tree. The route judges it on its own read and the fact again under the lock,
// so the two never judge different rules.
func ArchitectAbove(ctx context.Context, store Store, tx pgx.Tx, architect claim.Token, issue Issue) (bool, error) {
	if _, agent, ok := architect.Cut(); !ok || agent != claim.Agent(claim.RoleArchitect) {
		return false, nil
	}
	project, err := claim.ProjectToken(issue.Project)
	if err != nil {
		return false, fmt.Errorf("the architects above %s: %w", issue.Key, err)
	}
	architectOf := func(key string) bool {
		token, err := claim.NewToken(project, key, claim.RoleArchitect)
		return err == nil && token == architect
	}
	seen := map[string]bool{}
	for current := &issue; ; {
		if architectOf(current.Key) {
			return true, nil
		}
		if current.Parent == nil || claim.IsTreeRoot(current.Key, current.Tree) || seen[current.Key] {
			return architectOf(issue.Tree), nil
		}
		seen[current.Key] = true
		parent, err := store.Issue(ctx, tx, *current.Parent)
		if err != nil {
			return false, err
		}
		if parent == nil || parent.Tree != issue.Tree {
			return architectOf(issue.Tree), nil
		}
		current = parent
	}
}

// PhaseRowOf is role's row now among rows, read with no walk: the row with the highest entry, and
// the zero row where the record holds no row of that role: a role no transition has ever handed
// work on, which stands on no entry, names no handoff and holds no claim. The phases table keys a
// row by its issue, its role and its step (PhaseRow.StepTask, StepPlace), so a role has a row for
// each step it ran and the implementer one for its retro beside them, and a step's start raises
// its entry above every row of its role: the row with the highest entry is the row of the step the
// role works now or worked last. That is the row RoleRowAt gives where the task stands while the
// role works there, and need not be after the task moves on: a move back out of the retro to a
// step of another role leaves RoleRowAt the implementer's row of its step before it, and this the
// retro's row. Rows level on one entry, which only a release before that rule wrote, are told
// apart by their step, the later first, by task and then place (rowAbove). The statements that
// pick a role's row among many issues' rows, and the fold of a new generation, state the same
// order (phaseRowNowOrder), so a change of the rule changes rowAbove and phaseRowNowOrder together.
func PhaseRowOf(rows []PhaseRow, role claim.Role) PhaseRow {
	if i := PhaseRowIndex(rows, role); i >= 0 {
		return rows[i]
	}
	return PhaseRow{}
}

// PhaseRowIndex is the index in rows of role's row now (PhaseRowOf), and -1 where rows hold no row
// of role. Of rows that stand level by rowAbove, the first is the row now.
func PhaseRowIndex(rows []PhaseRow, role claim.Role) int {
	now := -1
	for i := range rows {
		if rows[i].Role == role && (now < 0 || rowAbove(&rows[i], &rows[now])) {
			now = i
		}
	}
	return now
}

// rowAbove says whether row stands above than among one role's rows: a higher entry, or the same
// entry and a later step, by step task and then step place. It is the order phaseRowNowOrder
// states for the statements that pick a role's row now (PhaseRowOf).
func rowAbove(row, than *PhaseRow) bool {
	return cmp.Or(cmp.Compare(row.Entry, than.Entry), cmp.Compare(row.StepTask, than.StepTask), cmp.Compare(row.StepPlace, than.StepPlace)) > 0
}

// WorkerClaim is the claim of the agent that works role's step of issue now, read from the record:
// the claim role's row now names (PhaseRowOf, PhaseRow.Claim) while that row runs a step of the
// issue's plan (StepTask set), where that claim is a claim of project (claim.Token.Project). A
// step's agent can be a numbered agent of the role (`<role>-<n>`), whose own claim runs its step,
// so a role's own token does not name it: two claims of one issue can hold one role, a numbered
// agent of it beside the role's own, the one statement of that rule every other doc points here
// for. A row of another project's issue on a
// shared database names that project's claim, which this daemon does not run, so taking it would
// let a request of this daemon rewrite that claim. Every other row gives the role's own token,
// claim.NewToken(project, issue, role): an issue with no plan rows, a row a new generation cleared
// (ClearGeneration clears StepTask and keeps Claim), a row that names no claim, a row that names
// another project's claim, and a role with no row. project is the project's token, as
// claim.NewToken takes it.
// claim.NewToken takes a role the deployment defines as it takes one of Legion's six: of roles, it
// refuses only a name claim.IsRole refuses (the controller's, the sub-owner's or a name outside the
// role grammar), and WorkerClaim yields that refusal.
func WorkerClaim(project, issue string, role claim.Role, rows []PhaseRow) (claim.Token, error) {
	return WorkerClaimOfRow(project, issue, role, PhaseRowOf(rows, role))
}

// WorkerClaimOfRow is WorkerClaim read from the one row given, row, the role's row as its caller
// already holds it: row.Claim where that row runs a step of the plan (StepTask set) and names a
// claim of project (claim.Token.Project), the role's own token (claim.NewToken) otherwise.
func WorkerClaimOfRow(project, issue string, role claim.Role, row PhaseRow) (claim.Token, error) {
	if row.StepTask != "" && row.Claim != "" {
		if of, ok := row.Claim.Project(); ok && of == project {
			return row.Claim, nil
		}
	}
	return claim.NewToken(project, issue, role)
}

// StepWorkerAt is the claim of the agent that works role's step at place at of a task, on steps,
// that task's steps, where the caller's own lookup of the role's row there found row as found
// (RoleRowAt, StepRowOf): the one rule of the worker of a task's step. Where the step's own row
// stands (RowOfTheStep), and for the role's row now (RowNow: a role the task gives no place, and
// every role of a run with no plan rows), it is the claim row names, else the role's own token
// (WorkerClaimOfRow). Where the step's own row does not stand yet, whether the role's row of no
// step stands for it (RowOfNoStep: a row a new generation cleared, which keeps the claim it named,
// or a row the release before wrote) or no row does (NoRowOfTheStep), it is the claim the step's
// entry will name on its row (PlaceClaim, over the plan step StepOfPlace finds at at): a second
// agent of the role works its step, and the retro after its task's last step of the type
// implementation, on its own numbered claim; the key owner's step and the merge on the role's own
// token. So a step's worker is the same claim before its entry and after it.
func StepWorkerAt(project, issue string, role claim.Role, row PhaseRow, found RowFound, at TaskPlace, steps []PlanStep) (claim.Token, error) {
	if found == RowOfTheStep || found == RowNow {
		return WorkerClaimOfRow(project, issue, role, row)
	}
	step, planned := StepOfPlace(steps, at)
	return PlaceClaim(project, issue, role, step, planned)
}

// WorkerClaimOf is WorkerClaim over entries, a batched read of many issues' phases rows
// (Store.PhaseEntries, which answers each role's row now), for a pass over many issues that reads
// their rows in one statement.
func WorkerClaimOf(project, issue string, role claim.Role, entries map[PhaseRole]PhaseEntry) (claim.Token, error) {
	entry := entries[PhaseRole{Issue: issue, Role: role}]
	return WorkerClaimOfRow(project, issue, role, PhaseRow{Issue: issue, Role: role, Claim: entry.Claim, StepTask: entry.StepTask})
}

// PhaseReader reads an issue's phases rows (Store.Phases), what ReadWorkerClaim needs of a store.
type PhaseReader interface {
	Phases(ctx context.Context, tx pgx.Tx, issue string) ([]PhaseRow, error)
}

// ReadWorkerClaim is WorkerClaim over issue's phases rows as tx reads them: the claim of the agent
// that works role's step of issue now, read in the caller's transaction. It is the reader of that
// claim for a caller that holds no rows of its own (internal/api's workerToken), so it reads the
// rows and the rule as every other reader does.
func ReadWorkerClaim(ctx context.Context, phases PhaseReader, tx pgx.Tx, project, issue string, role claim.Role) (claim.Token, error) {
	rows, err := phases.Phases(ctx, tx, issue)
	if err != nil {
		return "", fmt.Errorf("read the phases rows of %s: %w", issue, err)
	}
	return WorkerClaim(project, issue, role, rows)
}

// EntriesDiffer is whether entry, the one a claim serves (supervise.Claim.ServingAt, which api's
// claimServes reads), and rowEntry, the one its role's phases row stands on
// (PhaseRow.Entry), are both set and differ. Either one 0 is nothing to compare, for the reasons
// the completion route's entry fence gives (intake.EntryFence, which the route and the workflow
// both run). That fence and the owed answer (api's owedBy, through PhaseOwed) make the one
// comparison, so the two routes read one rule.
func EntriesDiffer(entry, rowEntry int64) bool {
	return entry != 0 && rowEntry != 0 && entry != rowEntry
}

// PhaseOwed is whether a claim that works its issue's phase owes that phase's completion, from
// the facts the record holds of it: serving, the run the claim serves, and generation, the
// issue's; entry, the phase entry the claim serves (serving and entry as
// supervise.Claim.ServingAt reads them), and rowEntry, the one its role's phases row stands on
// (PhaseRow.Entry); completed, whether that row records the role's completion
// (PhaseRow.Completed); mergeForwardHeld, whether a merge forward holds the role
// (MergeForwardHolds, which the caller reads of the issue's pull request at the phase the issue
// stands in); and merged, whether the issue stands in merging with its pull request merged
// (MergedInMerging). It answers false for a claim that serves no run or a run the issue has left,
// for one behind or above its row's entry (EntriesDiffer), for one whose completion the row
// records, for one a merge forward holds and for one whose merging its merged pull request has
// finished, and true otherwise. Whether the claim's role works the phase the issue stands in is
// its caller's to ask first.
//
// It is the one rule the daemon holds a phase worker to wherever it asks whether that worker owes
// its phase (dispatch://INFRA-2746 R1): the owed answer (api's owedBy), which tells the claim's
// session whether it owes its phase; the idle release's reminder hold (workflow's IdleRelease,
// IdleHoldReminder), which keeps a pod for a reminder only of a claim that owes its phase; and
// the backstop of a released or pause-stopped worker (internal/daemon's getsBackstop, read by
// armBackstops, projectPause.stopTx, and the paused cancel and the paused decline of a release),
// which arms no wake for a claim that owes nothing but for two kinds of claim. The other two read
// the owed answer's rule because a claim that owes nothing is reminded of nothing and mostly waits
// on nothing a backstop stands in for: the silence sweep does not nudge a role whose completion
// stands, so a hold on such a claim's reported wake would never end, and a backstop would wake it
// every backstop_minutes to do nothing where any work it gets later comes as a task or a message
// of the daemon's, which wakes the pod once it is sent. The two kinds the backstop keeps each hold
// a task of the issue's run and phase that no turn has confirmed and that nothing else would bring
// the pod back for; getsBackstop is their one statement (with internal/daemon's
// holdsUndeliveredEntryTask and holdsUndeliveredNewsTask).
func PhaseOwed(serving, generation uint64, entry, rowEntry int64, completed, mergeForwardHeld, merged bool) bool {
	return serving != 0 && serving == generation && !EntriesDiffer(entry, rowEntry) && !completed && !mergeForwardHeld && !merged
}

// MergedInMerging is whether the issue stands in merging (at) with pr, its pull request, merged:
// the fact that finishes merging, by the rule workflow.PhaseFinished applies, since the merger
// merges and the merge then moves the issue on to verifying (workflow's closeMerged), where its
// close waits for its checks and for the issues beneath it; a merge into another issue's branch
// (PullRequest.MergedIntoIssueBase) moves nothing, and still leaves the merger nothing to merge. A
// merger in merging owes nothing once it holds (PhaseOwed), and owes the merge while the pull
// request is not merged. A pull request the record does not hold (nil) is not merged.
func MergedInMerging(pr *PullRequest, at phase.Phase) bool {
	return at == phase.Merging && pr != nil && pr.State == PullRequestMerged
}

// FillIdleClaims gives each of claims, the claims of the pod of issue as the idle view reads them
// (pods.IdleView), what the record holds of its role while issue stands at issue.Phase, with the
// running steps issue carries (Issue.Running: those the idle view read with the issue,
// IssueStanding, or the issue's own): the entry its role's phases row stands on and whether that
// row records a completion (PhaseRowOf, PhaseRow.Entry, PhaseRow.Completed), zero and false where
// the role has no row, whether a merge forward of the pull request of the issue's task that merges
// holds the role (MergeForwardHolds, whose worker at step is the role of the running step there),
// and whether that pull request is merged while issue stands in merging (MergedInMerging): the
// merge of an issue is the work of the task that merges, and a merged pull request of another of
// its tasks finishes no merging. Those are the facts the idle release's reminder hold reads beside
// each claim (workflow's IdleRelease, through PhaseOwed), and the ones a backstop's writer reads of
// the one claim it would arm a backstop for (internal/daemon's getsBackstop). It reads them through
// tx, the caller's own transaction, in two statements whatever the number of claims: the issue's
// phases rows, and the row of the pull request of its task that merges alone, read with the tasks
// of its plan (Store.MergePullRequestRow), since it writes nothing back and reads none of what that
// pull request remembers of its settled heads, as the completion route's position reads them
// (api's handoffPosition). The store's idle view calls it through the reader the daemon hands it
// (store.IdleRecords), since that package cannot import this one.
func FillIdleClaims(ctx context.Context, store Store, tx pgx.Tx, issue Issue, claims []pods.IdleClaim) error {
	rows, err := store.Phases(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	pr, err := store.MergePullRequestRow(ctx, tx, issue.Key)
	if err != nil {
		return err
	}
	merged := MergedInMerging(pr, issue.Phase)
	for i := range claims {
		row := PhaseRowOf(rows, claims[i].Role)
		claims[i].RowEntry, claims[i].RowCompleted = row.Entry, row.Completed()
		claims[i].MergeForwardHeld = MergeForwardHolds(pr, issue, issue.Phase, claims[i].Role)
		claims[i].MergedInMerging = merged
	}
	return nil
}

// Lingers says whether the root lingers after its close: its linger deadline is set, and
// re-admission clears it.
func (i Issue) Lingers() bool { return i.LingerUntil != nil }

// Lingering says whether the root's linger is still running at now: its deadline is set and now
// is before it. It is not Lingers, which answers whether a deadline was ever armed and stays
// true for ever after: nothing clears LingerUntil but a re-admission (admit's readmit), so a
// tree whose linger expired long ago, and a root a person parked, each still answer Lingers.
// Where a rule asks whether the tree is being torn down now, rather than whether it ever left
// the workflow, it asks this: the held list's tree_closed word (HeldReasonOf), which reads a
// parked root's member as tree_parked once that root's linger has run out, and the route that
// takes a closed tree's member into a live tree (workflow's AdoptionRefusal), which C4 of
// dispatch://INFRA-3107 opens only once no linger is left to run.
//
// The zero moment reads every armed linger as still running, which is the conservative answer: a
// reader with no clock of its own leaves the member where it stands rather than reading its tree
// as torn down already.
func Lingering(issue Issue, now time.Time) bool {
	return issue.LingerUntil != nil && now.Before(*issue.LingerUntil)
}

// NextLingerEnd is the earliest linger deadline after now among issues and roots, the zero time
// where none lies ahead: the next moment Lingering answers false for a record it answers true for
// at now. An admission block is judged from a pass's live records and the tree roots that read
// leaves out (LineFacts.Roots, where a lingering root stands, since its phase is done), and the
// held list's tree_closed word reads such a root's linger against the pass's clock (HeldReasonOf),
// so this is the next moment the block can change with no write: the daemon runs an admission pass
// then (admit's queueAdmissionBlock tells it, internal/daemon's wakeAtLingerDeadlines). A record
// whose linger is not a tree root's is read too, which can only add a wake whose pass finds nothing
// changed.
func NextLingerEnd(issues []Issue, roots map[string]Issue, now time.Time) time.Time {
	var next time.Time
	earlier := func(issue Issue) {
		if Lingering(issue, now) && (next.IsZero() || issue.LingerUntil.Before(next)) {
			next = *issue.LingerUntil
		}
	}
	for _, issue := range issues {
		earlier(issue)
	}
	for _, root := range roots {
		earlier(root)
	}
	return next
}

// LingersAt says whether the root lingers after the close of its generation: it lingers, and
// re-admission has not moved it to a later generation. A row a linger's expiry wrote acts in that
// linger only, not in the tree's next run nor in a later linger of it.
func (i Issue) LingersAt(generation uint64) bool {
	return i.Lingers() && i.Generation == generation
}

// Readmittable says whether a todo on this record starts a new generation of its tree: it is a
// root whose tree lingers after its close (Lingers), or a root that is done. A child's done is
// only the child's.
//
// It is the one definition of that question, because two readers decide opposite ways on it and
// neither may fire where the other does: admission re-admits such a todo at a new generation
// (admit's readmit), and the workflow releases a held root's hold on a todo that is not this one
// (workflow's releaseHeldRoot, whose branch reads `!issue.Readmittable()`). A case added to one
// expression and not to the other would let one todo do both.
func (i Issue) Readmittable() bool {
	return claim.IsTreeRoot(i.Key, i.Tree) && (i.Lingers() || i.Phase == phase.Done)
}

// Standing is where the issue stands for the gate every path that acts on an idle or released
// pod reads (pods.InWorkflowNotLingering).
func (i Issue) Standing() pods.Standing {
	return pods.Standing{Phase: i.Phase, Status: i.Status, Lingers: i.Lingers()}
}

// CarriesRun says whether the issue carries a run: it started a phase, and its tree neither left
// it admitted nor finished or parked it (phase done). It is one reading with two uses, and the
// only definition of it.
//
// A child moving to a root of its own carries its run there when it has one: a child still
// admitted never started under its old tree's gate, and a finished one (set back to todo during
// its tree's linger, say) has no run to carry — carried at done, its new root would take a slot
// and start an architect with nothing to run. Every path that moves a child to a tree of its own
// asks it: a hand-over's event, the outbox's direct consumption, and a person's labelling of an
// orphan. And the promotion never holds a candidate that carries a run by its links, whatever
// they say (blockers.Exempt); once it holds a slot, blockers.waitsOf reads its links like any
// other issue's.
func (i Issue) CarriesRun() bool { return i.Phase != phase.Admitted && i.Phase != phase.Done }

// HoldsStart says whether the outbox's start row start is the work of the place the issue stands
// at now: PhaseHolds on the phase the start names, with its run left out (generation 0), since the
// outbox fences the row to the issue's run before it asks (daemon's supervise). The supervisor
// judges the same start again under the machine's lock (supervise.StartWork) by PhaseHolds on its
// phase and its run.
func (i Issue) HoldsStart(start SuperviseRequest) bool {
	return PhaseHolds(&i, start.Phase, 0)
}

// PhaseHolds says whether a task queued for phase queuedFor on run generation is still the work
// of issue, the record of the issue its claim works: the issue is in that phase and, for a task
// of a run (generation above 0), on that run. An issue the record does not hold (nil) holds every
// task, since only a claim the workflow never made has none. It is the one definition of that
// question: the daemon answers supervise's Deps.PhaseHolds with it (daemon's
// workflowRuntime.phaseHolds, which says why each half is compared), and a test that wires the
// answer itself calls it too, so the rule it exercises is the one production runs.
func PhaseHolds(issue *Issue, queuedFor phase.Phase, generation uint64) bool {
	return issue == nil || (issue.Phase == queuedFor && (generation == 0 || generation == issue.Generation))
}

// LookHolds says whether a production check look's task (look, lookID) still holds against issue
// and check: lookFails finds no reason. It holds while the issue and check exist, the check is
// open, it is the check look names (NamedBy), look is its current look (Looks) and is open
// (LookOpen), the issue's work does not run again (RunsAgain: the issue is out of the workflow, or
// waits in verifying for the checks of its goal), and lookID is non-empty and equal to
// check.CurrentLookID(). A delivery carrying no look id — one an older daemon queued — never
// holds. It is the one definition of that question: the daemon answers supervise's Deps.LookHolds
// with it (daemon's workflowRuntime.lookHolds, through ReadLookHolds). It formats no reason, so a
// look that does not hold costs no allocation here.
func LookHolds(issue *Issue, check *ProductionCheck, look supervise.CheckLook, lookID string) bool {
	return lookFails(issue, check, look, lookID) == lookHoldsNoFailure
}

// LookGivesAnotherID says whether a production check look's task (look, lookID) is a task of the
// check's current look that gives no look id or one that is not the check's current one: lookFails
// finds lookNoID or lookOtherID, so the task fails on its look id alone. The boot asks it of the
// tasks of an open look (workflow.Engine.RepairOpenChecks), beside LookHolds. Like LookHolds, it
// formats no reason.
func LookGivesAnotherID(issue *Issue, check *ProductionCheck, look supervise.CheckLook, lookID string) bool {
	failure := lookFails(issue, check, look, lookID)
	return failure == lookNoID || failure == lookOtherID
}

// lookFailure is the first reason a look's task does not hold (lookFails), which
// WhyLookDoesNotHold words; lookHoldsNoFailure is a task that holds.
type lookFailure uint8

const (
	lookHoldsNoFailure lookFailure = iota
	lookNoIssue
	lookNoCheck
	lookIssueRunsAgain
	lookCheckClosed
	lookCheckReplaced
	lookNoLook
	lookNotCurrent
	lookEnded
	lookNoID
	lookOtherID
)

// lookFails is the first reason a look's task (look, lookID) does not hold against issue and
// check, in this order: no recorded issue, no check, the issue's work running again (RunsAgain), a closed check, a
// check look does not name, no look, a look that is not the check's current one, a look that has
// ended, no look id, and a look id that is not the check's current one.
func lookFails(issue *Issue, check *ProductionCheck, look supervise.CheckLook, lookID string) lookFailure {
	switch {
	case issue == nil:
		return lookNoIssue
	case check == nil:
		return lookNoCheck
	case RunsAgain(*issue):
		return lookIssueRunsAgain
	case !check.Open():
		return lookCheckClosed
	case !check.NamedBy(look.OpenedAt):
		return lookCheckReplaced
	case look.Look <= 0:
		return lookNoLook
	case check.Looks != look.Look:
		return lookNotCurrent
	case !check.LookOpen:
		return lookEnded
	case lookID == "":
		return lookNoID
	case lookID != check.CurrentLookID():
		return lookOtherID
	default:
		return lookHoldsNoFailure
	}
}

// WhyLookDoesNotHold words the first reason a production check look's task (look, lookID) does
// not hold against issue and check (lookFails, LookHolds), and is "" for a task that holds. The
// words are the outbox's log of a check start row that finishes without acting (daemon's
// checkLookHolds), which passes a recorded issue and a look above 0.
func WhyLookDoesNotHold(issue *Issue, check *ProductionCheck, look supervise.CheckLook, lookID string) string {
	switch lookFails(issue, check, look, lookID) {
	case lookNoIssue:
		return "the issue is not recorded"
	case lookNoCheck:
		return "the issue has no production check"
	case lookIssueRunsAgain:
		return fmt.Sprintf("the issue runs again (%s, %s)", issue.Phase, issue.Status)
	case lookCheckClosed:
		return fmt.Sprintf("the check closed as %s", check.Outcome)
	case lookCheckReplaced:
		return fmt.Sprintf("the check it names was replaced by the one opened %s", check.OpenedAt.UTC().Format(time.RFC3339))
	case lookNoLook:
		return "the task names no look"
	case lookNotCurrent:
		return fmt.Sprintf("the check is at look %d", check.Looks)
	case lookEnded:
		return "the look has ended"
	case lookNoID:
		return "the row gives no look id: an older daemon queued it"
	case lookOtherID:
		return "the row's look id is not the id the check holds for the look"
	default:
		return ""
	}
}

// ReadLookHolds reads key's issue and production check in tx and answers LookHolds over them.
// Each caller keeps its own transaction and its own wrapping of a failed read: the daemon's look
// fence (daemon's workflowRuntime.lookHolds) and the fresh session's test of the task it owes
// (api's owesTask).
func ReadLookHolds(ctx context.Context, store Store, tx pgx.Tx, key string, look supervise.CheckLook, lookID string) (bool, error) {
	issue, err := store.Issue(ctx, tx, key)
	if err != nil {
		return false, err
	}
	check, err := store.ProductionCheckAt(ctx, tx, key, look.OpenedAt)
	if err != nil {
		return false, err
	}
	return LookHolds(issue, check, look, lookID), nil
}

// ParentOf is an observed parent key as a record holds it: nil for none. Dispatch says "no parent"
// with an empty string, and the record says it with a nil pointer.
func ParentOf(key string) *string {
	if key == "" {
		return nil
	}
	return &key
}
