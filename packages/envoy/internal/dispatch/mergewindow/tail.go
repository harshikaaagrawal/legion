package mergewindow

import "fmt"

// QueuePlace is a queue entry with its place in the queue, 1 at the front.
type QueuePlace struct {
	Place int
	QueueEntry
}

// TailPlan is TailRemovals' answer: the entries to take out of the queue, tail first, the order
// to dequeue them in, and the entries whose merge group GitHub is building, front first; or, in
// Refused, why it lists nothing.
type TailPlan struct {
	Refused  string
	Remove   []QueuePlace
	Building []QueuePlace
}

// QueuedState is the state of a merge queue entry waiting for a merge group.
const QueuedState = "QUEUED"

// TailRemovals plans the one removal of a queue's tail that comes when a cap first applies to
// a repository. The plan treats every state but QUEUED as built: AWAITING_CHECKS, MERGEABLE,
// LOCKED, UNMERGEABLE (conservatively) and a state GitHub names that the window does not know.
// It lists entries behind the hindmost entry treated as built, tail first, each with its place,
// and entries treated as built, front first. It lists none at or ahead of an entry treated as
// built, and every entry where none is. Removed entries wait outside the queue by rank, as the
// cap judges every pull request. It lists nothing for a repository with no cap,
// nothing while the snapshot's GitHub facts or its queue are not read, nothing while an entry's
// state is not recorded, and nothing where an entry's place in the recorded order is not the
// position GitHub gave it, as a read torn across pages would leave it, and says why. It reads only
// s, and removes nothing: a role dequeues the entries it lists.
func TailRemovals(s Snapshot) TailPlan {
	disorder := queueDisorder(s.Queue)
	switch {
	case s.QueueCap == 0:
		return TailPlan{Refused: s.Repo + " has no queue cap"}
	case s.Unread != "":
		return TailPlan{Refused: s.Unread}
	case disorder != "":
		return TailPlan{Refused: disorder}
	case s.QueueUnread != "":
		return TailPlan{Refused: s.QueueUnread + " not read"}
	}
	var plan TailPlan
	hindmost := -1
	for k, entry := range s.Queue {
		switch {
		case entry.State == "":
			return TailPlan{Refused: fmt.Sprintf("the state of the merge queue entry at place %d was not recorded", k+1)}
		case entry.State != QueuedState:
			plan.Building = append(plan.Building, QueuePlace{Place: k + 1, QueueEntry: entry})
			hindmost = k
		}
	}
	for k := len(s.Queue) - 1; k > hindmost; k-- {
		plan.Remove = append(plan.Remove, QueuePlace{Place: k + 1, QueueEntry: s.Queue[k]})
	}
	return plan
}

// queueDisorder says where the recorded order of queue and the positions GitHub gave its entries
// disagree, as a read torn across pages would leave them, or "" where they agree. The evaluator
// then holds the queue as not read (BuildSnapshot), and the tail removal lists nothing.
func queueDisorder(queue []QueueEntry) string {
	for k, entry := range queue {
		if entry.Position != k+1 {
			return fmt.Sprintf("the recorded order and GitHub's positions disagree: the entry at place %d is at position %d", k+1, entry.Position)
		}
	}
	return ""
}
