package record

import (
	"slices"
	"sort"
)

// LineBeforeRank is line, as Waiting built it over issues and facts, in the order the daemon gave
// its waiting line before the reader release (cybermonklabs/legion#6726, merge 47a8e017): the
// order of Waiting at that merge's first parent, kept here as the one statement of it.
// blockers.JudgeLine takes it for a line whose Dispatch serves no delivery-rank route
// (RankReasonNoRoute, LineFacts.RankFallback), and for no other.
//
// Priority is the first key: each entry stands in the band of the priority that places it
// (priorityBeforeRank), P0 first and an entry with no priority after P3. Within one band the
// returned part comes first, in the slot rule's order, which Waiting already gave it, and then the
// starting part, by the board rank of its tree root and then by its own (RankLess), where Waiting
// leaves it in key order for Dispatch's decision to place.
//
// It moves entries and changes no field of any, so a reader of an entry reads what it reads of
// any line with no current decision. line itself is left as it was.
func LineBeforeRank(issues []Issue, line []LineEntry, facts LineFacts) []LineEntry {
	byKey := passOver(issues, facts).own()
	ordered := slices.Clone(line)
	// Waiting lays the returned part out first and the starting part after it.
	if first := slices.IndexFunc(ordered, func(entry LineEntry) bool { return entry.Part == PartStarting }); first >= 0 {
		starting := ordered[first:]
		sort.SliceStable(starting, func(i, j int) bool {
			left, right := starting[i].Issue, starting[j].Issue
			if left.Tree != right.Tree {
				return RankLess(byKey[left.Tree], byKey[right.Tree])
			}
			return RankLess(left, right)
		})
	}
	bands := make(map[string]uint8, len(ordered))
	for _, entry := range ordered {
		bands[entry.Issue.Key] = bandBeforeRank(priorityBeforeRank(entry.Issue, byKey[entry.Issue.Tree]))
	}
	sort.SliceStable(ordered, func(i, j int) bool { return bands[ordered[i].Issue.Key] < bands[ordered[j].Issue.Key] })
	return ordered
}

// priorityBeforeRank is the priority that placed issue in the line before the reader release: the
// one Dispatch resolves it to where Dispatch sent one (Issue.AdmissionPriority), else its own, else
// its tree root's, else NoPriority. root is the record of issue's tree root. The tree root's
// priority orders the line alone: it never makes an issue P0 for a start (Issue.StartsNow).
func priorityBeforeRank(issue, root Issue) Priority {
	if issue.Resolved.Known || issue.Priority != NoPriority {
		return issue.AdmissionPriority()
	}
	return root.Priority
}

// bandBeforeRank is where priority's band stood in the line before the reader release, lower
// first: P0 to P3 in their order, and NoPriority after P3.
func bandBeforeRank(priority Priority) uint8 {
	if priority == NoPriority {
		return uint8(P3) + 1
	}
	return uint8(priority)
}
