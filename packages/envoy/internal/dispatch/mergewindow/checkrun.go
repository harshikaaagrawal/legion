package mergewindow

import (
	"fmt"
	"slices"
	"strings"

	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// The copy of the merge-window check run: its titles, and each pull request's line of its
// summary. skills and role prompts read the titles' prefixes (heldPrefix, notJudgedPrefix,
// queueCapPrefix, layerWaitPrefix and gaveWayPrefix, a success the merger may merge on).
const (
	heldPrefix      = "Held by "
	notJudgedPrefix = "Not judged: "
	gaveWayPrefix   = "Could not judge, holds nothing: "
	queueCapPrefix  = "Waiting for the queue cap: "
	layerWaitPrefix = "Waiting for #"
	mergeGroupTitle = "Merge group: the queued pull requests land"
)

// MaxSummaryBytes bounds a check run's summary, below GitHub's 65,535 characters.
const MaxSummaryBytes = 60_000

// maxTitleBytes bounds a check run's title, which GitHub shows on one line.
const maxTitleBytes = 255

// headTitle is the title for a head with no queued pull request: a hold names every holder;
// else the first unread fact or give-way names its reason; else the first pull request that waits
// gives the title, naming the layer below it in its stack where it waits for that layer, and itself
// and the cap where it waits for the queue cap; else a pass names a pull request, preferring a top
// one. No wait's title names anything that moves as the queue does, so a new queue length or count
// above is a patch of the summary, never a new run that wakes a merger.
func headTitle(verdicts []PullRequestVerdict, defaultBranch string, tops []int) string {
	var holders []int
	for _, v := range verdicts {
		if v.Kind != Held {
			continue
		}
		for _, h := range v.Holders {
			if !slices.Contains(holders, h.Number) {
				holders = append(holders, h.Number)
			}
		}
	}
	if len(holders) > 0 {
		slices.Sort(holders)
		return clipTitle(heldPrefix, pullNames(holders, nil))
	}
	for _, v := range verdicts {
		var prefix string
		switch v.Kind {
		case NotJudged:
			prefix = notJudgedPrefix
		case GivesWay:
			prefix = gaveWayPrefix
		default:
			continue
		}
		if len(v.Unread) > 0 {
			title, _ := text.HeadBytes(prefix+v.Unread[0], maxTitleBytes)
			return title
		}
	}
	for _, v := range verdicts {
		switch v.Kind {
		case WaitsForLayer:
			return fmt.Sprintf("%s%d, a layer below it, to enter first", layerWaitPrefix, v.LowerLayer)
		case WaitsForCap:
			return fmt.Sprintf("%s#%d waits for a place in a queue capped at %d", queueCapPrefix, v.Number, v.Wait.Cap)
		}
	}
	for _, kind := range []VerdictKind{ConflictsWithBase, Free} {
		chosen := -1
		for k, v := range verdicts {
			if v.Kind == kind && (chosen < 0 || slices.Contains(tops, v.Number) && !slices.Contains(tops, verdicts[chosen].Number)) {
				chosen = k
			}
		}
		if chosen < 0 {
			continue
		}
		n := verdicts[chosen].Number
		switch kind {
		case ConflictsWithBase:
			return fmt.Sprintf("#%d conflicts with %s: GitHub holds it until %s is merged in", n, defaultBranch, defaultBranch)
		}
		return fmt.Sprintf("No ready pull request of higher delivery rank conflicts with #%d", n)
	}
	return ""
}

// clipTitle is prefix and names joined, within maxTitleBytes: the names that fit, then how many
// more there are.
func clipTitle(prefix string, names []string) string {
	title := prefix + strings.Join(names, ", ")
	if len(title) <= maxTitleBytes {
		return title
	}
	for kept := len(names) - 1; kept > 0; kept-- {
		title = fmt.Sprintf("%s%s and %d more", prefix, strings.Join(names[:kept], ", "), len(names)-kept)
		if len(title) <= maxTitleBytes {
			return title
		}
	}
	title, _ = text.HeadBytes(title, maxTitleBytes)
	return title
}

// pullNames formats pull request numbers, mapping window places to numbers when prs is set.
func pullNames(numbers []int, prs []PullRequest) []string {
	names := make([]string, len(numbers))
	for k, n := range numbers {
		if prs != nil {
			n = prs[n].Number
		}
		names[k] = fmt.Sprintf("#%d", n)
	}
	return names
}

// entriesText is n queue entries in words.
func entriesText(n int) string {
	if n == 1 {
		return "1 entry"
	}
	return fmt.Sprintf("%d entries", n)
}

// aboveText is how many pull requests wait above one for the queue cap, as the subject and verb
// of a clause.
func aboveText(n int) string {
	switch n {
	case 0:
		return "no pull request waits"
	case 1:
		return "1 pull request waits"
	}
	return fmt.Sprintf("%d pull requests wait", n)
}

// capWaitText is what a pull request that waits for the queue cap waits on, as its line says it:
// the queue's length, its cap and how many pull requests wait above it.
func capWaitText(w CapWait) string {
	return fmt.Sprintf("the queue holds %s and its cap is %d, and %s above it", entriesText(w.Length), w.Cap, aboveText(w.Above))
}

// layerWaitText is what a pull request that waits for below, a layer below it in its stack, waits
// for, as its line and its admission say it after "waits for ": that layer, and that it cannot
// enter the merge queue before that layer. It names no queue length, cap or count above: the wait
// is not for the cap, and a line with no number that moves is never patched as the queue moves.
func layerWaitText(below int) string {
	return fmt.Sprintf("#%d, a layer below it, to enter first: that layer of its stack is neither in the merge queue nor freed, and it cannot enter the merge queue before that layer", below)
}

// summary is the lines of a head's pull requests, one each, within MaxSummaryBytes: the lines
// that fit whole, then how many were left out.
func summary(verdicts []PullRequestVerdict) string {
	var b strings.Builder
	for k, v := range verdicts {
		line := v.Line
		if k > 0 {
			line = "\n\n" + line
		}
		left := len(verdicts) - k
		note := fmt.Sprintf("\n\nThe lines of %d more pull requests at this head are left out: a summary holds %d bytes at most.", left, MaxSummaryBytes)
		if b.Len()+len(line) > MaxSummaryBytes-len(note) && k < len(verdicts)-1 || b.Len()+len(line) > MaxSummaryBytes {
			if b.Len() == 0 {
				head, _ := text.HeadBytes(v.Line, MaxSummaryBytes-len(note))
				return head + note
			}
			b.WriteString(note)
			return b.String()
		}
		b.WriteString(line)
	}
	return b.String()
}

// queueStaySummary is the summary of the run a head keeps while the queue place of each pull
// request of stays, queued at the head when the queue was last read, is not read again
// (PullRequest.QueueStay): why the run stays as it was published, then v's lines, the verdict as
// judged with those queue places unread, within MaxSummaryBytes.
func queueStaySummary(v HeadVerdict, stays []int) string {
	who := strings.Join(pullNames(stays, nil), " and ")
	head := fmt.Sprintf("The merge queue could not be read again, and its last read found %s queued at this commit, with no queue move recorded since. "+
		"This check keeps the result it was given at this commit until a read of the queue says whether %s is still queued. "+
		"Judged without that queue place:", who, who)
	result, _ := text.HeadBytes(head+"\n\n"+v.Summary, MaxSummaryBytes)
	return result
}

// rankText is a rank as a line prints it: "P1, ACME-123", "no priority, ACME-9", "no Dispatch
// issue", or the fact not read.
func rankText(r DeliveryRank) string {
	switch {
	case !r.Known:
		return r.Unread + " not read"
	case !r.HasIssue:
		return "no Dispatch issue"
	case r.Priority == nil:
		return "no priority, " + r.IssueKey
	}
	return fmt.Sprintf("P%d, %s", *r.Priority, r.IssueKey)
}

// effectiveRankText is pull request i's rank as a line prints it: its own (rankText), then each
// ready layer above it in its stack whose rank it also counts at, as in "P3, ACME-3, at the
// rank of #2 above it".
func (w *window) effectiveRankText(i int) string {
	text := rankText(w.prs[i].Rank)
	lenders := w.sources[i][1:]
	if len(lenders) == 0 {
		return text
	}
	names := pullNames(lenders, w.prs)
	return text + ", at the rank of " + strings.Join(names, " and ") + " above it"
}

// admissionRank is pull request i's effective rank as the pass's log carries it: each rank it
// counts at (sources), its own first, with its board rank, so the log alone orders two of them.
func (w *window) admissionRank(i int) string {
	ranks := make([]string, len(w.sources[i]))
	for k, s := range w.sources[i] {
		r := w.prs[s].Rank
		ranks[k] = rankText(r)
		if r.Known && r.HasIssue && r.BoardRank != "" {
			ranks[k] += ", board rank " + r.BoardRank
		}
		if k > 0 {
			ranks[k] = fmt.Sprintf("at the rank of #%d above it, %s", w.prs[s].Number, ranks[k])
		}
	}
	return strings.Join(ranks, "; ")
}

// basisText is a pull request's readiness as a line prints it: the basis it holds others on
// ("approved at <sha7>", "queued"), the fact its readiness could not read, or why it is not ready.
func basisText(r Readiness) string {
	switch {
	case r.Ready:
		return r.Basis
	case r.Unread != "":
		return r.Unread + " not read"
	case r.Reason != "":
		return "not ready: " + r.Reason
	}
	return "not ready"
}

// line is pull request i's line of its head's summary, for its verdict v; tops are the numbers of
// the head's top ready pull requests, at whose rank the head is judged.
func (w *window) line(i int, v PullRequestVerdict, tops []int) string {
	p := w.prs[i]
	name := fmt.Sprintf("#%d (%s; %s)", p.Number, w.effectiveRankText(i), basisText(w.readiness[i]))
	shared := ""
	if len(tops) > 0 && !slices.Contains(tops, p.Number) && v.Kind != Queued {
		others := pullNames(tops, nil)
		shared = fmt.Sprintf(" It shares its head with %s, so the head is judged at that rank.", strings.Join(others, " and "))
	}
	switch v.Kind {
	case Queued:
		return name + " is in the merge queue and lands."
	case ConflictsWithBase:
		return fmt.Sprintf("%s conflicts with %s: GitHub holds it until %s is merged into it, and the window judges it then.%s", name, w.s.DefaultBranch, w.s.DefaultBranch, shared)
	case Held:
		var b strings.Builder
		for k, h := range v.Holders {
			if k > 0 {
				b.WriteString(" ")
			}
			b.WriteString(w.heldSentence(p, h))
		}
		return name + ": " + b.String() + shared
	case NotJudged:
		return fmt.Sprintf("%s is not judged. Not read: %s.%s", name, strings.Join(v.Unread, "; "), shared)
	case GivesWay:
		return fmt.Sprintf("%s: the window could not judge it, and holds nothing until it can. Not read: %s.%s", name, strings.Join(v.Unread, "; "), shared)
	case WaitsForCap:
		return fmt.Sprintf("%s waits for the queue cap: %s.%s", name, capWaitText(v.Wait), shared)
	case WaitsForLayer:
		return fmt.Sprintf("%s waits for %s.%s", name, layerWaitText(v.LowerLayer), shared)
	}
	return name + ": no ready pull request of higher delivery rank conflicts with it." + shared
}

// heldSentence is the sentences of one holder h in a held line of p.
func (w *window) heldSentence(p PullRequest, h Holder) string {
	files := "files git does not name"
	if len(h.Files) > 0 {
		var paths strings.Builder
		for k, path := range h.Files {
			if k > 0 {
				paths.WriteString(", ")
			}
			paths.WriteString(pathCode(path))
		}
		files = paths.String()
	}
	q := w.byNumber(h.Number)
	holder := fmt.Sprintf("#%d (%s; %s)", h.Number, w.effectiveRankText(q), basisText(w.readiness[q]))
	change := fmt.Sprintf("#%d would add a conflict to %s in %s.", p.Number, holder, files)
	if w.headOfNumber(h.Layer) != p.Head {
		change = fmt.Sprintf("its merge lands #%d, whose change would add a conflict to %s in %s.", h.Layer, holder, files)
	}
	return fmt.Sprintf("%s #%d merges first: wait for it to merge, then merge %s into this branch and resolve the conflict there.", change, h.Number, w.s.DefaultBranch)
}

// pathCode makes author-controlled paths inert Markdown. A delimiter longer than any run of
// backticks preserves the literal path; whitespace cannot escape onto another summary line.
func pathCode(path string) string {
	path = strings.Map(func(r rune) rune {
		if r == '\n' || r == '\r' || r == '\t' {
			return ' '
		}
		return r
	}, path)
	longest, run := 0, 0
	for _, r := range path {
		if r == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}
	delimiter := strings.Repeat("`", longest+1)
	if strings.HasPrefix(path, "`") || strings.HasSuffix(path, "`") || strings.HasPrefix(path, " ") && strings.HasSuffix(path, " ") {
		path = " " + path + " "
	}
	return delimiter + path + delimiter
}

// byNumber is the place of pull request n, or -1.
func (w *window) byNumber(n int) int {
	k, ok := slices.BinarySearchFunc(w.prs, n, func(p PullRequest, n int) int { return p.Number - n })
	if !ok {
		return -1
	}
	return k
}

// headOfNumber is pull request n's head, or "" where the snapshot holds no n.
func (w *window) headOfNumber(n int) string {
	if k := w.byNumber(n); k >= 0 {
		return w.prs[k].Head
	}
	return ""
}

// mergeGroupVerdict is a merge group's commit's verdict: GitHub holds each merge-group commit to
// every required check, and queued work lands, so it passes with no read of anything.
func mergeGroupVerdict(head string) HeadVerdict {
	return HeadVerdict{
		Head: head, Conclusion: "success", Title: mergeGroupTitle,
		Summary:      "This commit is a merge group of the merge queue: the pull requests queued in it land.",
		PullRequests: []PullRequestVerdict{{Kind: MergeGroup}},
	}
}
