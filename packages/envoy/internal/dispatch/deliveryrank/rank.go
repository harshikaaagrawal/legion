// Package deliveryrank reads and compares the ranks of Dispatch issues.
package deliveryrank

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Setting is the way a project reads its issues' base ranks.
type Setting string

const (
	PriorityFirst  Setting = "priority_first"
	BoardRankAlone Setting = "board_rank_alone"
)

// SettingColumn is the SQL of a project's setting with its default, for a query that reads the
// projects table as p and joins SettingJoin, or for a statement that reads the setting off
// SettingTable's own row, as an insert into it returns the row: a project with no row of
// project_rank_orders, or with a row that holds null, reads priority_first. A query of projects
// names both, SettingJoin right after its projects p.
const SettingColumn = "coalesce(rank_setting.rank_order, 'priority_first')"

// SettingTable is project_rank_orders under the alias SettingColumn reads.
const SettingTable = "project_rank_orders as rank_setting"

// SettingJoin joins a query's projects p to its row of project_rank_orders, which SettingColumn
// reads. It is a join, not a subquery in SettingColumn, so a list of projects reads every setting
// in one join rather than a subquery per project row (api's
// TestTheProjectListRunsNoSubqueryPerProject). The alias rank_setting is no alias of a query
// that names it.
const SettingJoin = `
		left join ` + SettingTable + ` on rank_setting.project_key = p.key`

// ParseSetting accepts the two stored settings. The database read supplies the default for a
// project with no stored setting (SettingColumn).
func ParseSetting(value string) (Setting, error) {
	switch setting := Setting(value); setting {
	case PriorityFirst, BoardRankAlone:
		return setting, nil
	default:
		return "", fmt.Errorf("unknown delivery rank setting %q", value)
	}
}

// Base is one issue's rank as its own project's setting reads it.
type Base struct {
	Issue    string
	Project  string
	Setting  Setting
	Priority *int   // Resolved priority from 0 to 3, or nil for none.
	Board    string // The smaller rank in byte order is higher.
}

// Order is the relation between two base ranks. None means they are incomparable.
type Order int

const (
	Higher Order = -1
	Same   Order = 0
	Below  Order = 1
	None   Order = 2
)

// Compare reads each rank under the setting of its source project. Ranks of one
// project must carry the same setting.
func Compare(a, b Base) Order {
	if a.Issue == b.Issue {
		return Same
	}
	if a.Project != b.Project {
		if a.Setting == PriorityFirst && b.Setting == PriorityFirst {
			if order := cmp.Compare(priority(a), priority(b)); order != 0 {
				return Order(order)
			}
		}
		return None
	}
	if a.Setting == PriorityFirst {
		if order := cmp.Compare(priority(a), priority(b)); order != 0 {
			return Order(order)
		}
	}
	return Order(strings.Compare(a.Board, b.Board))
}

const noPriority = 4

func priority(base Base) int {
	if base.Priority == nil {
		return noPriority
	}
	return *base.Priority
}

// Effective is a normalized set of an issue's base and inherited ranks.
type Effective []Base

// Normalize drops ranks strictly below another member and keeps one rank from each
// group of equal ranks. It does not remove incomparable ranks.
func Normalize(ranks []Base) Effective {
	if len(ranks) < 2 {
		return slices.Clone(ranks)
	}
	// Between projects only differing priorities compare. Within a project only
	// its best rank survives, so no pairwise scan of the input is necessary.
	bestByProject := make(map[string]int)
	bestPriority := noPriority
	for i, rank := range ranks {
		if rank.Setting == PriorityFirst {
			bestPriority = min(bestPriority, priority(rank))
		}
		if best, ok := bestByProject[rank.Project]; !ok || Compare(rank, ranks[best]) == Higher {
			bestByProject[rank.Project] = i
		}
	}
	result := make(Effective, 0, len(bestByProject))
	for i, rank := range ranks {
		if bestByProject[rank.Project] == i && (rank.Setting != PriorityFirst || priority(rank) == bestPriority) {
			result = append(result, rank)
		}
	}
	return result
}

// Above reports whether one rank of a ranks strictly above every rank of b.
func Above(a, b Effective) bool {
	for _, rank := range a {
		if !slices.ContainsFunc(b, func(other Base) bool { return Compare(rank, other) != Higher }) {
			return true
		}
	}
	return false
}

// Band is the group of keys at one priority, or all keys under BoardRankAlone.
type Band string

const (
	P0            Band = "P0"
	P1            Band = "P1"
	P2            Band = "P2"
	P3            Band = "P3"
	Unprioritized Band = "none"
	All           Band = "all"
)

const allBandIndex = noPriority + 1

var orderedBands = [allBandIndex + 1]Band{P0, P1, P2, P3, Unprioritized, All}

// BandOf uses the highest priority from a PriorityFirst source, unless the
// requested project's setting places every key in one band.
func BandOf(setting Setting, effective Effective) Band {
	return orderedBands[bandIndex(setting, effective)]
}

func bandIndex(setting Setting, effective Effective) int {
	if setting == BoardRankAlone {
		return allBandIndex
	}
	best := noPriority
	for _, rank := range effective {
		if rank.Setting == PriorityFirst {
			best = min(best, priority(rank))
		}
	}
	return best
}

// Candidate carries the ranks of one issue in the set that StartOrder orders.
type Candidate struct {
	Base      Base
	Effective Effective
}

// StartOrder orders the exact set of candidates from one project. It takes a key
// with no remaining higher effective rank, breaking ties by own base rank and key.
func StartOrder(candidates []Candidate) []string {
	n := len(candidates)
	order := make([]string, 0, n)
	if n == 0 {
		return order
	}
	incoming := make([]int, n)
	lower := make([][]int, n)
	for i, a := range candidates {
		for j := i + 1; j < n; j++ {
			b := candidates[j]
			if Above(a.Effective, b.Effective) {
				lower[i] = append(lower[i], j)
				incoming[j]++
			} else if Above(b.Effective, a.Effective) {
				lower[j] = append(lower[j], i)
				incoming[i]++
			}
		}
	}
	for range candidates {
		next := -1
		for i, count := range incoming {
			if count == 0 && (next < 0 || earlier(candidates[i].Base, candidates[next].Base)) {
				next = i
			}
		}
		order = append(order, candidates[next].Base.Issue)
		incoming[next] = -1
		for _, j := range lower[next] {
			incoming[j]--
		}
	}
	return order
}

func earlier(a, b Base) bool {
	switch Compare(a, b) {
	case Higher:
		return true
	case Below:
		return false
	default:
		return issueKeyLess(a.Issue, b.Issue)
	}
}

func issueKeyLess(a, b string) bool {
	left := strings.LastIndexByte(a, '-')
	right := strings.LastIndexByte(b, '-')
	if left >= 0 && right >= 0 && a[:left] == b[:right] {
		x, xerr := strconv.Atoi(a[left+1:])
		y, yerr := strconv.Atoi(b[right+1:])
		if xerr == nil && yerr == nil && x != y {
			return x < y
		}
	}
	return a < b
}
