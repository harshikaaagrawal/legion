// Package mergegroupcancel decides which ci.yaml runs a merge queue event must
// force-cancel. It reads no clock or external state and changes none of its inputs.
// The header of .github/scripts/merge-group-cancels.sh explains the shared rules;
// .github/merge-group-cancels.cases.json holds both implementations to one table.
package mergegroupcancel

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"
)

// Run is one listed ci.yaml run. CreatedAt is its GitHub creation time, not its
// start time. Only status "completed" has ended. An empty Event is merge_group,
// as in the bash acts' merge-group-only listings. Actor is actor.login.
// HeadSha, DisplayTitle and Actor may be absent in a started-mode listing; an
// incomplete workflow_dispatch run is kept, never treated as a replacement.
type Run struct {
	ID           int64
	HeadBranch   string
	HeadSha      string
	Status       string
	CreatedAt    time.Time
	Event        string
	DisplayTitle string
	Actor        string
}

// Asking identifies the run whose start may supersede older groups of its pull
// request. HeadBranch is the queue branch without refs/heads/. The run's own
// creation time must come from the listing, not from the event's arrival time.
type Asking struct {
	ID         int64
	HeadBranch string
}

// Removed identifies a queue branch without refs/heads/. HeadSha is the destroyed
// event's head, or empty for a delete event. Reason "merged" keeps every run
// before any read is judged; all other reasons use the same keep rules.
type Removed struct {
	Ref     string
	HeadSha string
	Reason  string
}

// Read holds the branch and base tips from one ref snapshot. BranchTip is empty when the
// removed branch is absent. An empty BaseTip means the read cannot establish a
// ref change, not that the removed branch is gone.
type Read struct {
	BranchTip string
	BaseTip   string
}

// Verdict keeps a run beside the reason to cancel or keep it, for the actor's log.
type Verdict struct {
	Run    Run
	Reason string
}

// Decision partitions the input runs into Cancels, in createdAt then databaseId
// act order, and Kept, in input order. Every verdict includes its reason. Unknown
// means a removal read listed no base: Cancels is empty. The caller performs the
// cancellations; this package performs none.
type Decision struct {
	Cancels []Verdict
	Kept    []Verdict
	Unknown bool
}

var (
	queueBranch = regexp.MustCompile(`^gh-readonly-queue/(.+)/pr-([0-9]+)-[0-9a-f]{7,40}$`)
	// jq's started parser also accepts a shorter parent and a final newline.
	groupBranch = regexp.MustCompile(`^gh-readonly-queue/(.+)/pr-([0-9]+)-[0-9a-f]+\n?$`)
	// Go's non-multiline $ is end-of-text, so a final newline is rejected as
	// jq's \z rejects it.
	replacementTitle = regexp.MustCompile(`^CI replacement: run ([0-9]+), work [a-z0-9_-]+, attempt [12], head ([0-9a-f]{40})$`)
)

// DecideStarted cancels unfinished groups of the asking pull request created
// strictly before the asking run, including valid replacements. The comparison
// drops fractional seconds as the bash ts helper does. A missing asking run
// cancels nothing: without its creation time a listed group may be newer.
func DecideStarted(asking Asking, runs []Run) Decision {
	var self *Run
	for i := range runs {
		if runs[i].ID == asking.ID {
			self = &runs[i]
			break
		}
	}
	if self == nil {
		return keepAll(runs, "the asking run is not listed yet, so no listed group is known to be older")
	}
	me := queueBranch.FindStringSubmatch(asking.HeadBranch)
	if me == nil {
		return keepAll(runs, "the asking branch is not a queue branch")
	}
	var decision Decision
	for _, run := range runs {
		why := keptWhy(run, runs)
		if why == "" {
			switch {
			case run.ID == asking.ID:
				why = "this is the asking run"
			case run.Status == "completed":
				why = "the run has completed"
			case !ofPullRequest(run.HeadBranch, me[2]):
				why = "the run is not a queue group of the asking pull request"
			case run.CreatedAt.Unix() >= self.CreatedAt.Unix():
				why = "the run was not created strictly before the asking run, at whole-second precision"
			}
		}
		if why != "" {
			decision.Kept = append(decision.Kept, Verdict{run, why})
		} else {
			decision.Cancels = append(decision.Cancels, Verdict{run, "an unfinished older group of the same pull request tests a tree that will not land"})
		}
	}
	orderCancels(decision.Cancels)
	return decision
}

// DecideRemoval cancels only unfinished runs of the removed branch and, when
// HeadSha is set, that head. A merged head or a branch at the run's head in either
// read is kept. Both reads must list the base to establish a ref change, unless
// Reason is "merged", which keeps everything without judging either read.
func DecideRemoval(removed Removed, runs []Run, reads [2]Read, merged []string) Decision {
	if removed.Reason == "merged" {
		return keepAll(runs, "the removed group merged, so its runs tested the tree that landed")
	}
	for i, read := range reads {
		if read.BaseTip == "" {
			decision := keepAll(runs, fmt.Sprintf("read %d listed no base branch, so no ref change is established", i+1))
			decision.Unknown = true
			return decision
		}
	}
	var decision Decision
	for _, run := range runs {
		why := "the run is on another branch"
		if run.HeadBranch == removed.Ref {
			why = keptWhy(run, runs)
		}
		if why == "" {
			switch {
			case run.Status == "completed":
				why = "the run has completed"
			case removed.HeadSha != "" && run.HeadSha != removed.HeadSha:
				why = "the run tests another head of the reused branch, not the removed group's head"
			case slices.Contains(merged, run.HeadSha):
				why = "the base contains this head, so the run tested a tree that landed"
			case run.HeadSha == reads[0].BranchTip || run.HeadSha == reads[1].BranchTip:
				why = "a read names the branch at this head, so the queue still holds that group"
			}
		}
		if why != "" {
			decision.Kept = append(decision.Kept, Verdict{run, why})
		} else {
			decision.Cancels = append(decision.Cancels, Verdict{run, "neither read names the branch at this unfinished run's unmerged head, so it tests a tree that will not land"})
		}
	}
	orderCancels(decision.Cancels)
	return decision
}

func mergeGroup(run Run) bool {
	return run.Event == "" || run.Event == "merge_group"
}

// ofPullRequest reports whether headBranch is a queue group branch of pull
// request pr, read as jq's started parser reads one.
func ofPullRequest(headBranch, pr string) bool {
	branch := groupBranch.FindStringSubmatch(headBranch)
	return branch != nil && branch[2] == pr
}

// A replacement must name a listed merge-group run on its own branch and head;
// another dispatch cannot vouch for it.
func keptWhy(run Run, runs []Run) string {
	switch {
	case mergeGroup(run):
		return ""
	case run.Event != "workflow_dispatch":
		return fmt.Sprintf("event %q is neither merge_group nor a replacement workflow_dispatch", run.Event)
	case run.Actor != "github-actions[bot]":
		return "the workflow_dispatch actor is not github-actions[bot], so this is no replacement"
	}
	title := replacementTitle.FindStringSubmatch(run.DisplayTitle)
	if title == nil {
		return "the whole workflow_dispatch title is not a replacement title"
	}
	if title[2] != run.HeadSha {
		return "the replacement title's head differs from the run's own head"
	}
	id, err := strconv.ParseInt(title[1], 10, 64)
	if err == nil {
		for _, named := range runs {
			if mergeGroup(named) && named.ID == id && named.HeadBranch == run.HeadBranch && named.HeadSha == run.HeadSha {
				return ""
			}
		}
	}
	return "the title names no listed merge-group run on the replacement's own branch and head"
}

func keepAll(runs []Run, why string) Decision {
	var decision Decision
	decision.Kept = slices.Grow(decision.Kept, len(runs))
	for _, run := range runs {
		decision.Kept = append(decision.Kept, Verdict{run, why})
	}
	return decision
}

func orderCancels(cancels []Verdict) {
	slices.SortStableFunc(cancels, func(a, b Verdict) int {
		if order := cmp.Compare(a.Run.CreatedAt.Unix(), b.Run.CreatedAt.Unix()); order != 0 {
			return order
		}
		// jq sorts the UTC createdAt text, not ts. Compare fractional digits
		// as RFC3339Nano writes them: an ending Z sorts after any next digit,
		// and a whole-second Z sorts after a fractional dot. No formatting
		// or allocation is needed to compare these canonical timestamps.
		an, bn := a.Run.CreatedAt.Nanosecond(), b.Run.CreatedAt.Nanosecond()
		for place := 100_000_000; an != bn; place /= 10 {
			if an == 0 {
				return 1
			}
			if bn == 0 {
				return -1
			}
			if order := cmp.Compare(an/place, bn/place); order != 0 {
				return order
			}
			an, bn = an%place, bn%place
		}
		return cmp.Compare(a.Run.ID, b.Run.ID)
	})
}
