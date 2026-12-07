// Package mergewindow judges whether a pull request may merge now or must wait for a ready pull
// request of higher delivery rank, or for a merge-queue entry that a queue read found at its head
// on the default branch, whose merge it would conflict with, or for a place in the repository's
// merge queue under its cap. This file holds the model the verdict reads; ready.go holds the
// readiness rule.
package mergewindow

import "time"

// CheckRunName is the name of the check run the window posts, and its one home: delivery never
// names it.
const CheckRunName = "merge-window"

// GitHubCaller is the caller kind of every call the merge window makes to GitHub
// (githubrate.WithCaller): the reconcile's complete passes and refreshes
// (delivery.WindowReconcile), and the evaluator's passes, its token mints, the conflict worker's
// among them, and its check-run reads and writes. Dispatch's GitHub rate reading counts the
// window's calls of each installation under it, apart from every other caller.
const GitHubCaller = "merge_window"

// MergeWindowChannel wakes the evaluator when a repository's facts or publications change.
// An issue write that owes a link read and the end of that read also notify it, since they
// change whether the evaluator takes the pull request's rank as read.
const MergeWindowChannel = "dispatch_merge_window"

// The facts a pull request's Unread can name: each one whose last read failed, until a read or
// an event carries it again. Dispatch stores these names in its facts row except for UnreadCarry,
// which the evaluator sets only in memory.
const (
	UnreadState   = "state"          // the head the facts were read at and its draft flag
	UnreadReviews = "reviews"        // the reviewers' opinions
	UnreadChecks  = "checks"         // the failed checks at the head
	UnreadStack   = "stack"          // the GitHub stack the pull request is in
	UnreadQueue   = "queue"          // whether it is in the merge queue
	UnreadCarry   = "approval_carry" // the worker's forward-merge proof
)

// DeliveryRank is a pull request's place in the delivery order: its issue's resolved priority,
// then the issue's board rank. Known is false while the issue could not be read, and Unread then
// says what was not read; HasIssue is false for a pull request with no Dispatch issue, which
// ranks lowest.
type DeliveryRank struct {
	Known             bool
	Unread            string
	HasIssue          bool
	IssueKey, Project string
	Priority          *int
	BoardRank         string
}

// Approval is one reviewer's standing approval, at the commit it was given on, and when it was
// given (At, GitHub's submission time; zero where no record holds it).
type Approval struct {
	Reviewer, Commit string
	At               time.Time
}

// StackPlace is a pull request's GitHub stack and that stack's trunk branch.
type StackPlace struct {
	Number int
	Trunk  string
}

// PullRequest is one pull request as the window judges it. Head is its head row's head and
// FactsHead the head its recorded facts were read at. CarriedFrom marks each approved commit
// from which Head adds only forward merges of the base (the conflict worker's answer).
// FailedChecks are every failed check name at ChecksHead. StackKnown says the stack was read at
// Head and BaseRef, and Stack nil then means no stack. Unread holds the facts' unread entries.
// QueueHead is the head the last queue read found it queued at, "" where no read found it queued:
// delivery marks UnreadQueue while a queued pull request's QueueHead differs from Head, and a
// QueueHead that is not "" and differs from Head makes the queue place unread on its own.
//
// QueueStay marks an unread queue place that the last complete read confirmed at the same
// head and base, including a layer in a stack that targets the default branch. A pending
// queue move clears the stay. The verdict does not treat an unread place as queued or ready.
// The evaluator keeps the published run at Head and posts no new one.
//
// Conflicting says GitHub's last read answered the pull request CONFLICTING (its mergeable field)
// at Head and BaseRef: its merge conflicts with its base, so it is not ready by its approval and
// holds nothing. A read at another head or base says nothing of this pair, a MERGEABLE answer
// ends it, and an UNKNOWN one leaves it as it was.
type PullRequest struct {
	Number                            int
	Head, FactsHead, HeadRef, BaseRef string
	Draft, Queued                     bool
	QueueHead                         string
	Approvals                         []Approval
	CarriedFrom                       map[string]bool
	FailedChecks                      []string
	ChecksHead                        string
	Stack                             *StackPlace
	StackKnown                        bool
	Rank                              DeliveryRank
	Unread                            []string
	QueueStay                         bool
	Conflicting                       bool
}

// Readiness is Ready's answer: whether the pull request is ready, on what Basis ("queued" or
// "approved at <sha7>"), or, when a fact Ready needs was not read, which one. Reason explains a
// settled refusal, such as GitHub's answer that the pull request conflicts with its base; it is
// "" for a refusal with nothing more to say. Basis is for ready only. Since is when a pull request
// ready on its approval became ready: the time of the earliest standing approval that makes it
// ready, zero on the queued basis or where no such approval's time is recorded.
type Readiness struct {
	Ready                 bool
	Basis, Unread, Reason string
	Since                 time.Time
}

// QueueEntry is one entry of a repository's merge queue as the reconcile's last read of the
// queue found it: the pull request it names (Number, 0 where GitHub named none) at the head it
// names (Head), the entry's head commit (Group, "" where GitHub answered none), its place as
// GitHub numbers it (Position, 0 where none was read) and its state (State, GitHub's
// MergeQueueEntryState, or "" where none was read), and AgainstHeld, whether a client put it
// in the queue against a held verdict: the window's check posted at Head
// was a failure when a read of the queue first found it there.
type QueueEntry struct {
	Number, Position   int
	Head, Group, State string
	AgainstHeld        bool
}
