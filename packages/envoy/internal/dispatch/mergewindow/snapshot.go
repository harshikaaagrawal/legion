package mergewindow

import (
	"fmt"
	"slices"
	"time"
)

// GitHubReadBound limits the age of a completed repository read's start time.
// The reconciler stores that start time as read_at only after the read completes.
// Partial reads do not renew it. A read_at older than this bound makes the repository unread
// as a whole (Snapshot.Unread), and the window gives way (Snapshot.GiveWay, GivesWay).
// Before any complete read, GiveWayUnreadSince uses persistent merge_window_passes.watched_at.
// The first evaluator pass sets it. Pre-existing rows use the migration's time.
// Each head the window would hold gets a success saying it could not judge and why.
// Holds can apply again after a fresh complete read.
// Within the bound, a repository never read completely is Not judged.
// Startup then posts no success to withdraw at its first complete read.
const GitHubReadBound = 15 * time.Minute

// IssueFacts is what the window reads of one Dispatch issue: its project, its own board rank
// and its resolved priority (its own, else its nearest ancestor's; nil for none).
type IssueFacts struct {
	Project, Rank string
	Priority      *int
}

// SnapshotPullRequest is one pull request as Dispatch read it, with the facts of its issue link:
// IssueKey is the issue its head row names ("" for none), CheckedAt when a read of GitHub last
// decided that link (nil when none has), and LinkReadOwed whether an issue link changed since and
// the read that change owes the window has not answered it (delivery's pull_request_link_reads), so
// IssueKey is the answer of a read the links have overtaken.
type SnapshotPullRequest struct {
	PullRequest
	IssueKey     string
	CheckedAt    *time.Time
	LinkReadOwed bool
}

// SnapshotInput is every fact the snapshot's rules read: the start time of the repository's
// last completed read (ReadAt, nil before the first), its default branch and that branch's head,
// the checks its rules require, the heads of its open merge groups, its merge queue as the last
// recorded read of it found it, front first, and when that read began (QueueReadAt, nil before the
// first), its pull requests, and the issues they name.
type SnapshotInput struct {
	Repo                   string
	ReadAt                 *time.Time
	DefaultBranch, BaseSHA string
	RequiredChecks         []string
	MergeGroups            []string
	Queue                  []QueueEntry
	QueueReadAt            *time.Time
	PullRequests           []SnapshotPullRequest
	Issues                 map[string]IssueFacts
}

// BuildSnapshot applies the snapshot's rules to in at now. A pull request's rank is known
// when its head row names an issue Dispatch holds, or when a read decided it names none, and no
// read an issue link asked for is owed; an issue link no read has decided, a read a link change
// still owes, or an issue Dispatch does not hold, is the unread fact "the Dispatch issue of #<n>",
// never no issue and never the issue of the overtaken read. A repository gives way when its
// ReadAt is older than GitHubReadBound at now; with no ReadAt it is unread as a whole, "GitHub not
// read yet" (GiveWayUnreadSince). The snapshot keeps ReadAt for the moment it gives way (giveWayAt).
// A merge queue is the unread fact "the merge queue of <repo>", never an empty queue, where no read
// of it is recorded, where the recorded read is older than the repository's last complete read (a
// replica of an older release completes reads that record no queue), where it is older than
// GitHubReadBound, where it is older than a queue fact written after it: a pull request queued by a
// read of its queue place that the recorded queue does not name, which a replica of an older
// release leaves when it refreshes the queue alone (a read of this release writes both in one
// transaction, so they agree), and where its order and GitHub's positions disagree (queueDisorder),
// the check the tail removal makes too.
func BuildSnapshot(in SnapshotInput, now time.Time) Snapshot {
	s := Snapshot{
		Repo: in.Repo, DefaultBranch: in.DefaultBranch, BaseSHA: in.BaseSHA,
		RequiredChecks: in.RequiredChecks, MergeGroups: in.MergeGroups, Queue: in.Queue, readAt: in.ReadAt,
		PullRequests: make([]PullRequest, len(in.PullRequests)),
	}
	switch {
	case in.ReadAt == nil:
		s.Unread = notReadYet
	case now.Sub(*in.ReadAt) > GitHubReadBound:
		giveWay(&s, *in.ReadAt)
	}
	newer := false
	for i, p := range in.PullRequests {
		pr := p.PullRequest
		pr.Rank = rankOf(p, in.Issues)
		s.PullRequests[i] = pr
		newer = newer || queuedAndRead(pr) && !slices.ContainsFunc(in.Queue, func(e QueueEntry) bool { return e.Number == pr.Number })
	}
	if in.QueueReadAt == nil || in.ReadAt != nil && in.QueueReadAt.Before(*in.ReadAt) || now.Sub(*in.QueueReadAt) > GitHubReadBound || newer || queueDisorder(in.Queue) != "" {
		s.QueueUnread = "the merge queue of " + in.Repo
	}
	return s
}

// notReadYet is Snapshot.Unread for a repository with no complete read.
const notReadYet = "GitHub not read yet"

// GiveWayUnreadSince applies GitHubReadBound to a repository not read yet (Unread notReadYet): it
// gives way when now is more than the bound after watched, with an unread reason that names
// watched. Otherwise, s is unchanged.
func GiveWayUnreadSince(s Snapshot, watched, now time.Time) Snapshot {
	if s.Unread == notReadYet && now.Sub(watched) > GitHubReadBound {
		giveWay(&s, watched)
	}
	return s
}

// giveWay makes s unread as a whole since since, the time GitHubReadBound counts from, and gives
// way (GiveWay). Both bounds, the last complete read's and watched_at's, give way through it.
func giveWay(s *Snapshot, since time.Time) {
	s.Unread, s.GiveWay = "GitHub not read since "+since.UTC().Format(time.RFC3339), true
}

// giveWayAt is the first moment s gives way unless a complete read comes first: the first moment
// more than GitHubReadBound after the start of its last complete read, or, before any complete
// read (Unread notReadYet), after watched (GiveWayUnreadSince). It is the zero time where s gives
// way already, and where BuildSnapshot did not build s, which then never gives way. No event marks
// the moment a repository gives way, so a pass is due then (Evaluator.Pass); a complete read before
// it wakes the evaluator itself, and the snapshot that pass reads has a later bound.
func giveWayAt(s Snapshot, watched time.Time) time.Time {
	switch {
	case s.GiveWay:
		return time.Time{}
	case s.readAt != nil:
		return s.readAt.Add(GitHubReadBound + time.Nanosecond)
	case s.Unread == notReadYet:
		return watched.Add(GitHubReadBound + time.Nanosecond)
	}
	return time.Time{}
}

// rankOf is p's delivery rank from the issues Dispatch holds.
func rankOf(p SnapshotPullRequest, issues map[string]IssueFacts) DeliveryRank {
	unread := DeliveryRank{Unread: fmt.Sprintf("the Dispatch issue of #%d", p.Number)}
	if p.LinkReadOwed {
		return unread
	}
	if p.IssueKey == "" {
		if p.CheckedAt == nil {
			return unread
		}
		return DeliveryRank{Known: true}
	}
	issue, ok := issues[p.IssueKey]
	if !ok {
		return unread
	}
	return DeliveryRank{Known: true, HasIssue: true, IssueKey: p.IssueKey, Project: issue.Project, Priority: issue.Priority, BoardRank: issue.Rank}
}
