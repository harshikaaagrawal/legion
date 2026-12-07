package mergewindow

import (
	"cmp"
	"math"
)

// Order is how one delivery rank stands against another.
type Order int

const (
	// Equal: neither delivers first.
	Equal Order = iota
	// Above: the first delivers before the second.
	Above
	// Below: the second delivers before the first.
	Below
)

// CompareRank orders a against b by delivery rank: a pull request with an issue
// is above one with none, and two with none are equal; a lower priority number is above a higher
// one, and an issue with no priority is below P3; at equal priority, two issues of one project
// compare their board ranks as bytes, the smaller above, and two issues of different projects are
// equal. It reads no Known: a rank that was not read has no order, so a caller asks Known first.
func CompareRank(a, b DeliveryRank) Order {
	switch {
	case !a.HasIssue && !b.HasIssue:
		return Equal
	case !b.HasIssue:
		return Above
	case !a.HasIssue:
		return Below
	}
	if pa, pb := priorityOf(a), priorityOf(b); pa != pb {
		if pa < pb {
			return Above
		}
		return Below
	}
	switch {
	case a.Project != b.Project, a.BoardRank == b.BoardRank:
		return Equal
	case a.BoardRank < b.BoardRank:
		return Above
	}
	return Below
}

// postOrder orders a before b (-1), after it (1) or with it (0), as the evaluator posts
// verdicts (installationOrder): a rank read before one not read, then CompareRank's order, and two
// ranks CompareRank leaves equal, two projects at one priority, by board rank and then project.
// It keeps every order CompareRank gives and makes the rest total, so a sort by it is the same
// at every pass whatever order the ranks came in.
func postOrder(a, b DeliveryRank) int {
	switch {
	case a.Known != b.Known:
		if a.Known {
			return -1
		}
		return 1
	case !a.Known:
		return 0
	}
	switch CompareRank(a, b) {
	case Above:
		return -1
	case Below:
		return 1
	}
	return cmp.Or(cmp.Compare(a.BoardRank, b.BoardRank), cmp.Compare(a.Project, b.Project))
}

// noPriority is where an issue with no priority sorts: after every priority Dispatch assigns.
const noPriority = math.MaxInt

func priorityOf(r DeliveryRank) int {
	if r.Priority == nil {
		return noPriority
	}
	return *r.Priority
}
