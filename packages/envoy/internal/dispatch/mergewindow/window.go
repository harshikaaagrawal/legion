package mergewindow

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
)

// Snapshot is one repository's window as Dispatch read it: its default branch and that branch's
// head, the checks its rules require, its open pull requests the window reads (LoadWindowSnapshot
// in delivery), the heads of its open merge groups, its merge queue as the last read of the queue
// found it, front first, with QueueUnread naming the queue where no read of it is recorded ("" where
// one is), the repository's queue cap (QueueCaps.Apply; 0 for none), and, in Unread, why its
// GitHub facts cannot be trusted as a whole ("" when they can). GiveWay is whether GitHubReadBound
// has passed with no complete read (BuildSnapshot, GiveWayUnreadSince): every subject not queued
// then gives way (GivesWay). Published is, of the heads of the pull requests whose queue move
// waits for a read, those at which a merge-window run is published (merge_window_verdicts), which a
// keep needs (keptAsRecorded); the evaluator fills it.
type Snapshot struct {
	Repo, DefaultBranch, BaseSHA string
	RequiredChecks               []string
	PullRequests                 []PullRequest
	MergeGroups                  []string
	Queue                        []QueueEntry
	QueueUnread                  string // "", or "the merge queue of <repo>"
	QueueCap                     int
	Unread                       string // "", "GitHub not read yet", or "GitHub not read since <time>"
	GiveWay                      bool
	// readAt is the start of the last complete read (SnapshotInput.ReadAt) that BuildSnapshot
	// built the snapshot from, for the moment it gives way (giveWayAt).
	readAt    *time.Time
	Published []string
}

// ConflictKey names one conflict question at one base: does landing Head, on top of Below landed
// on Base ("" for nothing below), add a conflict to Protected.
type ConflictKey struct{ Base, Below, Head, Protected string }

// Answers holds the conflict worker's answers by their question.
type Answers map[ConflictKey]conflicts.Answer

func answered(a conflicts.Answer) bool {
	return a.Verdict == conflicts.VerdictConflict || a.Verdict == conflicts.VerdictClean || a.Verdict == conflicts.VerdictChangeConflictsBase
}

// VerdictKind is what the window says of one pull request.
type VerdictKind int

const (
	// Free: no ready pull request of higher delivery rank, and no merge-queue entry confirmed at its
	// head on the default branch outside its stack, conflicts with it.
	Free VerdictKind = iota
	// Queued: it is in the merge queue, and queued work lands.
	Queued
	// ConflictsWithBase: its change conflicts with the default branch, so GitHub holds it until
	// the branch is merged in, and the window cannot judge it until then.
	ConflictsWithBase
	// MergeGroup: a merge group's commit, whose queued pull requests land.
	MergeGroup
	// Held: its merge would add a conflict to a ready pull request of higher rank or to a
	// merge-queue entry confirmed at its head on the default branch (queueHolder).
	Held
	// NotJudged: a fact the verdict needs was not read.
	NotJudged
	// GivesWay: GitHubReadBound has passed with no complete read (Snapshot.GiveWay). The verdict
	// is a success that holds no head.
	GivesWay
	// WaitsForCap: every other rule frees it, and the merge queue has no place for it at its
	// rank under the repository's queue cap.
	WaitsForCap
	// WaitsForLayer: every other rule frees it, and under the repository's queue cap it waits for
	// a layer below it in its stack that is neither in the merge queue nor freed, since GitHub's
	// merge queue takes a stack bottom layer first: it waits for that layer, not for the cap.
	WaitsForLayer
)

// Holder is a ready pull request of higher rank on the default branch, or a merge-queue entry
// confirmed at its head on the default branch, that a pull request's merge would add a conflict
// to: Number is the holder, Layer the layer of the landing run whose change conflicts (the pull
// request itself outside a stack), and Files the files git names.
type Holder struct {
	Number, Layer int
	Files         []string
}

// PullRequestVerdict is the window's verdict of one pull request, and its line in its head's
// summary. Wait is what a pull request that waits for the queue cap (WaitsForCap) waits on.
type PullRequestVerdict struct {
	Number  int
	Kind    VerdictKind
	Holders []Holder
	Unread  []string
	Wait    CapWait
	// LowerLayer is, for a pull request that waits for a layer below it in its stack
	// (WaitsForLayer), the number of that layer, neither in the merge queue nor freed, which it
	// cannot enter the queue before; 0 for every other verdict.
	LowerLayer int
	Line       string
}

// CapWait is what a pull request that waits for the queue cap (WaitsForCap) waits on: the
// queue's length and its cap when it was judged, and Above, how many pull requests, ready or not,
// wait above it: each that waits for the cap before it, and each layer that waits for layers below
// it that each wait for the cap or are so counted, since that layer takes a place right after
// them. A layer that waits for a layer below it that cannot be freed in the pass, or that is Not
// judged, takes no next place and is not counted.
type CapWait struct{ Length, Cap, Above int }

// HeadVerdict is the check run one head gets: GitHub keeps one verdict for a commit, so the pull
// requests that share a head share it. Rank is the delivery rank its post is ordered by
// (installationOrder): the highest effective rank of a pull request at the head that was read, by
// postOrder, and a rank not read where none was read or the head is a merge group's. Kept is
// whether the run published at the head stays as it is, nothing posted there, whatever the rest
// says: under a queue cap, a pull request at it that the recorded queue names has a queue move that
// waits for a read, a run is published there, and the head's own verdict is one the cap alone
// decides (kept).
type HeadVerdict struct {
	Head, Conclusion, Title, Summary string
	Kept                             bool
	PullRequests                     []PullRequestVerdict
	Rank                             DeliveryRank
}

// Evaluation is Evaluate's answer: the verdict of each head, and the admission list, the pull
// requests every rule of the window but the queue cap frees. The pass's log carries the list
// (admissionLog), and it is what a later enqueuer or a page of the repository's queue would read.
// While places are short, the list is in the order the cap gives them places (admit); else it is
// in the order of the heads.
type Evaluation struct {
	Heads      []HeadVerdict
	Admissions []Admission
}

// Admission is one pull request of the admission list, at its head: Free where its head gets a
// success, WaitsForCap where it waits for a place, WaitsForLayer where it waits for a layer below
// it in its stack, NotJudged where the cap could not judge it or its head's check is Not judged,
// and Held where its head's check is held by another pull request at it; a pull request at a head
// kept as published (HeadVerdict.Kept) has none. Reason says why, in the words of its line. Rank
// is its effective rank, each rank it counts at with its board rank; Readiness is its readiness
// as its line says it; Since is when it became ready (zero where no time is recorded). The pass's
// log carries all of it (admissionLog).
type Admission struct {
	Number          int
	Head            string
	Kind            VerdictKind
	Reason          string
	Rank, Readiness string
	Since           time.Time
}

// maxChain is the most layers a landing run may have: a longer chain is broken.
const maxChain = 30

// window holds a snapshot's pull requests in number order, with the facts and effective ranks
// the rule reads. The evaluator uses one window for both the questions and the verdicts.
type window struct {
	s          Snapshot
	prs        []PullRequest
	readiness  []Readiness
	trunk      []string
	trunkKnown []bool
	// chain is each pull request's landing run, bottom first; nil where it is broken.
	chain [][]int
	// reach is every layer each pull request's chain walked onto, a broken chain's included.
	reach []map[int]bool
	// sources is each pull request's effective rank: the places whose ranks it counts at,
	// itself first, then each ready upper layer that lends it its rank (lend), in number order.
	sources [][]int
	// runSources is the effective ranks of the ready layers of each pull request's landing run,
	// each place once; nil where no layer of the run is ready.
	runSources [][]int
	// atHead is the places of the pull requests at each head.
	atHead map[string][]int
}

func newWindow(s Snapshot) *window {
	prs := slices.Clone(s.PullRequests)
	slices.SortFunc(prs, func(a, b PullRequest) int { return cmp.Compare(a.Number, b.Number) })
	w := &window{s: s, prs: prs, readiness: make([]Readiness, len(prs)), trunk: make([]string, len(prs)),
		trunkKnown: make([]bool, len(prs)), chain: make([][]int, len(prs)), reach: make([]map[int]bool, len(prs)),
		sources: make([][]int, len(prs)), runSources: make([][]int, len(prs)), atHead: map[string][]int{}}
	// LoadWindowSnapshot keeps a HeadRef only for the reader's selected in-repository layer.
	// This map consumes that choice; it does not choose among alternate branch candidates, so a
	// branch that two pull requests name is ambiguous, and no chain steps onto it.
	byHeadRef, ambiguous := map[string]int{}, map[string]bool{}
	for i, p := range prs {
		if p.HeadRef == "" {
			continue
		}
		if _, seen := byHeadRef[p.HeadRef]; seen {
			ambiguous[p.HeadRef] = true
		}
		byHeadRef[p.HeadRef] = i
	}
	for ref := range ambiguous {
		delete(byHeadRef, ref)
	}
	for i, p := range prs {
		w.readiness[i] = Ready(p, s.RequiredChecks)
		w.trunk[i], w.trunkKnown[i] = trunkOf(p, s.DefaultBranch)
		w.chain[i], w.reach[i] = w.walk(i, byHeadRef)
		w.sources[i] = []int{i}
		w.atHead[p.Head] = append(w.atHead[p.Head], i)
	}
	w.lend()
	for i := range prs {
		for _, layer := range w.chain[i] {
			if !w.readiness[layer].Ready {
				continue
			}
			for _, source := range w.sources[layer] {
				if !slices.Contains(w.runSources[i], source) {
					w.runSources[i] = append(w.runSources[i], source)
				}
			}
		}
	}
	return w
}

// lend adds to each pull request the ranks it inherits. A ready upper layer that lands on the
// default branch lends its own rank to each layer below it in its validated stack run
// (stackRun): GitHub reads a lower layer's one check for a request of that layer alone and for
// the whole stack, so the lower layer counts at that rank for both. A layer above the lender lends
// to the same layers, so a rank passes through every layer between. Every snapshot lends anew, so
// a layer that is no longer ready, or no longer lands the lower layer, lends nothing more.
func (w *window) lend() {
	for u := range w.prs {
		if !w.holder(u) {
			continue
		}
		run := w.stackRun(u)
		for _, layer := range run[:max(len(run)-1, 0)] {
			w.sources[layer] = append(w.sources[layer], u)
		}
	}
}

// stackRun is u's landing run where u's stack shows it now, else nil: u's intact chain of
// in-repository layers (walk) down to the trunk of u's GitHub stack as read now (nativeStack),
// with no layer of it read now in another stack. A layer below u needs no stack read of its own:
// the reconcile reads a stack only while a pull request is approved or queued, so a bottom layer
// can hold only the read of no stack its opening gave. A run of u alone needs no
// stack. A stack not read now, a broken or ambiguous chain, and a layer read now in another stack
// give no run, so no rank and no success come of a guessed membership.
func (w *window) stackRun(u int) []int {
	run := w.chain[u]
	if len(run) <= 1 {
		return run
	}
	stack, ok := w.nativeStack(u)
	if !ok {
		return nil
	}
	for _, x := range run {
		if other, read := w.nativeStack(x); read && other != stack {
			return nil
		}
	}
	return run
}

func stackReadNow(p PullRequest) bool {
	return p.StackKnown && !slices.Contains(p.Unread, UnreadStack)
}

// nativeStack is pull request i's GitHub stack as read now: read at its head and base, and no
// later read of it failed. A failed read leaves the earlier read in place, which is stale.
func (w *window) nativeStack(i int) (StackPlace, bool) {
	p := w.prs[i]
	if p.Stack == nil || !stackReadNow(p) {
		return StackPlace{}, false
	}
	return *p.Stack, true
}

// trunkOf is the branch p lands on. A failed stack read leaves the trunk unknown
// unless the pull request is directly based on the default branch.
func trunkOf(p PullRequest, defaultBranch string) (string, bool) {
	if stackReadNow(p) {
		if p.Stack != nil {
			return p.Stack.Trunk, true
		}
		return p.BaseRef, true
	}
	if defaultBranch != "" && p.BaseRef == defaultBranch {
		return p.BaseRef, true
	}
	return "", false
}

// walk follows pull request i's chain down by base branch to its trunk (the default branch
// where its trunk is unknown), and answers its layers bottom first, or nil where a step finds
// no open pull request or the chain passes maxChain, with every layer the walk reached.
func (w *window) walk(i int, byHeadRef map[string]int) ([]int, map[int]bool) {
	target := w.trunk[i]
	if !w.trunkKnown[i] {
		target = w.s.DefaultBranch
	}
	layers := []int{i}
	reach := map[int]bool{i: true}
	for at := i; w.prs[at].BaseRef != target; {
		below, ok := byHeadRef[w.prs[at].BaseRef]
		if !ok || len(layers) == maxChain || reach[below] {
			return nil, reach
		}
		layers = append(layers, below)
		reach[below] = true
		at = below
	}
	slices.Reverse(layers)
	return layers, reach
}

// subject is whether pull request i gets a verdict: open, not a draft, with a standing approval
// at any commit, its reviews not read, or a place in the queue, and landing on the default branch
// or a trunk not read. A pull request whose reviews were not read may hold an approval no read
// has returned yet, so it gets a verdict, Not judged while Ready answers its reviews unread,
// rather than leave a head it shares to the verdicts of the others alone; and its state is not
// read (unread), so a lower-ranked pull request whose change conflicts with it gets no new success.
// That holds unless GitHub answers it CONFLICTING at its head and base: outside the queue, Ready
// refuses it on that conflict before it reads its reviews (approvalReadiness), so it holds
// nothing, and a lower-ranked pull request whose change conflicts with it can get a success.
func (w *window) subject(i int) bool {
	p := w.prs[i]
	if !p.Queued && (p.Draft || len(p.Approvals) == 0 && !slices.Contains(p.Unread, UnreadReviews)) {
		return false
	}
	return w.mayLandOnDefault(i)
}

// mayLandOnDefault is whether pull request i lands on the default branch or a trunk not read.
func (w *window) mayLandOnDefault(i int) bool {
	return w.s.DefaultBranch == "" || !w.trunkKnown[i] || w.trunk[i] == w.s.DefaultBranch
}

// queued is whether pull request i is in the merge queue by a queue fact that was read.
func (w *window) queued(i int) bool {
	return queuedAndRead(w.prs[i])
}

// holder is whether pull request i holds lower ones: ready, and landing on the default branch.
func (w *window) holder(i int) bool {
	return w.readiness[i].Ready && w.trunkKnown[i] && w.trunk[i] == w.s.DefaultBranch
}

// unread is whether pull request i may hold lower ones but a fact that says so was not read:
// its readiness names one, or it is ready on a trunk not read. A pull request with no standing
// approval and no queue place, neither of them unread, cannot be ready, whatever else is unread.
func (w *window) unread(i int) bool {
	p := w.prs[i]
	maybe := p.Queued || len(p.Approvals) > 0 || slices.Contains(p.Unread, UnreadReviews) || queuePlaceUnread(p)
	return maybe && (w.readiness[i].Unread != "" || w.readiness[i].Ready && !w.trunkKnown[i])
}

// queueHolder is whether pull request i is an entry of the merge queue by a queue read that found
// it at its head, landing on the default branch: it holds a conflicting pull request outside the
// queue and outside its stack at any rank.
func (w *window) queueHolder(i int) bool {
	return w.queued(i) && w.holder(i)
}

// queueUnread is whether pull request i may land on the default branch and may be an entry of
// the queue, because its queue place was not read at its head or it is queued on a trunk not
// read.
func (w *window) queueUnread(i int) bool {
	p := w.prs[i]
	return w.mayLandOnDefault(i) && (queuePlaceUnread(p) || w.queued(i) && !w.trunkKnown[i])
}

// queueEntry is whether pull request q is a confirmed or unread entry of the merge queue: it is
// asked about at any rank.
func (w *window) queueEntry(q int) bool {
	return w.queueHolder(q) || w.queueUnread(q)
}

// stateUnread is whether a fact that decides whether pull request q holds by rank or by queue
// place was not read.
func (w *window) stateUnread(q int) bool {
	return w.unread(q) || w.queueUnread(q)
}

// sameStack is whether the current stack reads agree or one's chain reaches the other.
func (w *window) sameStack(i, j int) bool {
	if a, ok := w.nativeStack(i); ok {
		if b, ok := w.nativeStack(j); ok && a.Number == b.Number {
			return true
		}
	}
	return w.reach[i][j] || w.reach[j][i]
}

// joinsStack is whether q is in the stack of another pull request at i's head. i's merge lands
// that pull request's change, which q's stack lands as one of its layers, so q holds nothing of i
// through the head they share, as it holds nothing of that layer. It reads only facts read
// now (stackMates), so a stack or a chain that was not read gives no new success.
func (w *window) joinsStack(i, q int) bool {
	return slices.ContainsFunc(w.atHead[w.prs[i].Head], func(m int) bool { return m != i && w.stackMates(m, q) })
}

// stackMates is whether pull requests i and j are layers of one stack as their stacks show it
// now: one GitHub stack read now at both heads (nativeStack), or one's validated stack run
// (stackRun) lands the other.
func (w *window) stackMates(i, j int) bool {
	if a, ok := w.nativeStack(i); ok {
		if b, ok := w.nativeStack(j); ok && a == b {
			return true
		}
	}
	return slices.Contains(w.stackRun(i), j) || slices.Contains(w.stackRun(j), i)
}

func counts(q, x DeliveryRank) bool {
	return !q.Known || !x.Known || CompareRank(q, x) == Above
}

// question names a layer x of a subject's landing run and a possible holder q. byRank is
// countsAgainstRun for a question about q's Head, and false for a queueHead question. queueHead
// marks a question about q's last-read QueueHead; such a question never holds. noHead marks a q
// with no head commit (key is empty and Needed skips it, while judge reads q's state as not read).
type question struct {
	x, q      int
	key       ConflictKey
	byRank    bool
	queueHead bool
	noHead    bool
}

// ask is whether subject i's layer x asks about pull request q, and whether q counts against the
// run by delivery rank.
func (w *window) ask(i, x, q int) (byRank, ok bool) {
	p := w.prs[q]
	switch {
	case q == i:
		// A pull request does not hold itself.
		return false, false
	case p.Head != "" && (p.Head == w.prs[i].Head || p.Head == w.prs[x].Head):
		// Two pull requests at one head share one change and one verdict.
		return false, false
	case !w.holder(q) && !w.unread(q):
		// A pull request that is neither ready on the default branch nor unread holds nothing.
		return false, false
	case w.sameStack(i, q) || w.joinsStack(i, q):
		// Layers of one stack, or of another pull request's stack at i's head, do not hold one another.
		return false, false
	}
	byRank = w.countsAgainstRun(q, i, x)
	return byRank, byRank || w.queueEntry(q)
}

// askQueueHead is whether subject i's layer x also asks about pull request q's last-read
// QueueHead, beside q's Head.
func (w *window) askQueueHead(i, x, q int) bool {
	p := w.prs[q]
	return w.queueUnread(q) && p.QueueHead != "" && p.QueueHead != p.Head && p.QueueHead != w.prs[i].Head && p.QueueHead != w.prs[x].Head
}

// questions reads every layer a merge lands at the effective ranks of the run's ready layers
// (runRanks), and against every entry of the merge queue, and every pull request whose queue place
// was not read, that may land on the default branch, at any rank (ask, queueEntry). With no ready
// layer, each change keeps its own effective rank.
// A queued or broken landing run asks nothing, and no pull request in the run's stack, or in the
// stack of another pull request at its head, is asked about. A pull request with no head commit
// emits a noHead entry instead of a conflict question, so Needed skips it and judge reads its
// state as not read. A queue-unread pull request whose QueueHead is not empty and differs from its
// Head, from the subject's head and from layer x's head also gets a second question protecting
// QueueHead (askQueueHead).
func (w *window) questions(i int) []question {
	if w.queued(i) || !w.trunkKnown[i] || w.chain[i] == nil {
		return nil
	}
	var asked []question
	below := ""
	for _, x := range w.chain[i] {
		for q := range w.prs {
			byRank, ok := w.ask(i, x, q)
			if !ok {
				continue
			}
			p := w.prs[q]
			if p.Head == "" {
				asked = append(asked, question{x: x, q: q, noHead: true})
				continue
			}
			asked = append(asked, question{
				x: x, q: q, byRank: byRank,
				key: ConflictKey{Base: w.s.BaseSHA, Below: below, Head: w.prs[x].Head, Protected: p.Head},
			})
			if w.askQueueHead(i, x, q) {
				asked = append(asked, question{
					x: x, q: q, queueHead: true,
					key: ConflictKey{Base: w.s.BaseSHA, Below: below, Head: w.prs[x].Head, Protected: p.QueueHead},
				})
			}
		}
		below = w.prs[x].Head
	}
	return asked
}

// runRanks is the effective ranks layer x of i's run is judged at: those of the run's ready
// layers, or x's own when none is ready.
func (w *window) runRanks(i, x int) []int {
	if len(w.runSources[i]) == 0 {
		return w.sources[x]
	}
	return w.runSources[i]
}

// countsAgainstRun is whether q counts against layer x of i's run: one rank q counts at counts
// against every rank the run is judged at. Comparing a holder with every rank, never one chosen,
// keeps each layer's own rank and gives two projects at one priority no order.
func (w *window) countsAgainstRun(q, i, x int) bool {
	ranks := w.runRanks(i, x)
	return slices.ContainsFunc(w.sources[q], func(s int) bool {
		return !slices.ContainsFunc(ranks, func(r int) bool { return !counts(w.prs[s].Rank, w.prs[r].Rank) })
	})
}

// outranks is whether q's effective rank is above every rank of places, each read: one rank q
// counts at, read, is above each of them. A rank not read is above none and below none.
func (w *window) outranks(q int, places []int) bool {
	return w.ranksAbove(w.sources[q], places)
}

// ranksAbove is outranks of the ranks of sources: one of them, read, is above every rank of
// places, each read.
func (w *window) ranksAbove(sources, places []int) bool {
	return slices.ContainsFunc(sources, func(s int) bool {
		return w.prs[s].Rank.Known && !slices.ContainsFunc(places, func(r int) bool {
			return !w.prs[r].Rank.Known || CompareRank(w.prs[s].Rank, w.prs[r].Rank) != Above
		})
	})
}

func (w *window) addUnreadRanks(f *facts, places []int) {
	for _, r := range places {
		if !w.prs[r].Rank.Known {
			f.add(w.prs[r].Rank.Unread)
		}
	}
}

// Needed is every conflict question Evaluate reads for s, for holders and unread pull requests
// alike, each once, at s.BaseSHA.
func Needed(s Snapshot) []conflicts.Question {
	return newWindow(s).needed()
}

func (w *window) needed() []conflicts.Question {
	seen := map[conflicts.Question]bool{}
	var needed []conflicts.Question
	for i := range w.prs {
		if !w.subject(i) {
			continue
		}
		for _, q := range w.questions(i) {
			if q.noHead {
				continue
			}
			c := conflicts.Question{Below: q.key.Below, Head: q.key.Head, Protected: q.key.Protected}
			if !seen[c] {
				seen[c] = true
				needed = append(needed, c)
			}
		}
	}
	return needed
}

// judgement is one subject's own verdict before its head is judged, and, where the queue cap
// makes it wait, what it waits on: a place in the queue (wait, WaitsForCap) or a layer below it in
// its stack (lowerLayer, WaitsForLayer).
type judgement struct {
	kind          VerdictKind
	holders       []Holder
	unread        []string
	subjectUnread bool
	wait          CapWait
	lowerLayer    int
}

// facts collects unread facts in the order found, each once.
type facts []string

func (f *facts) add(fact string) {
	if fact != "" && !slices.Contains(*f, fact) {
		*f = append(*f, fact)
	}
}

// judge is subject i's verdict before subjects at a shared head are combined. A subject of a
// repository unread past GitHubReadBound (Snapshot.GiveWay) gives way before any rule that holds
// it is read, so no hold applies then; one unread within the bound, a repository not read yet, is
// Not judged; a queued one stays queued either way.
func (w *window) judge(i int, a Answers) judgement {
	p := w.prs[i]
	if w.queued(i) {
		return judgement{kind: Queued}
	}
	switch {
	case w.s.GiveWay:
		return judgement{kind: GivesWay, unread: []string{w.s.Unread}, subjectUnread: true}
	case w.s.Unread != "":
		return judgement{kind: NotJudged, unread: []string{w.s.Unread}, subjectUnread: true}
	}
	if !w.trunkKnown[i] || w.chain[i] == nil {
		return judgement{kind: NotJudged, unread: []string{fmt.Sprintf("the stack of #%d", p.Number)}, subjectUnread: true}
	}
	var unread facts
	if !p.Rank.Known {
		reason := p.Rank.Unread
		if reason == "" {
			reason = fmt.Sprintf("the delivery rank of #%d", p.Number)
		}
		unread.add(reason)
	}
	unread.add(w.readiness[i].Unread)
	subjectUnread := len(unread) > 0
	asked := w.questions(i)
	var holders []Holder
	baseConflict := false
	for _, q := range asked {
		x, other := w.prs[q.x], w.prs[q.q]
		if q.noHead {
			unread.add(fmt.Sprintf("the state of #%d", other.Number))
			continue
		}
		answer, ok := a[q.key]
		switch {
		case !ok || !answered(answer):
			if staleStack(answer) {
				unread.add(fmt.Sprintf("the stack of #%d, not up to date", x.Number))
			} else if w.stateUnread(q.q) {
				unread.add(fmt.Sprintf("the state of #%d", other.Number))
			} else {
				unread.add(fmt.Sprintf("the conflict of #%d with #%d", x.Number, other.Number))
			}
		case answer.Verdict == conflicts.VerdictChangeConflictsBase:
			baseConflict = true
		case answer.Verdict == conflicts.VerdictConflict:
			// A confirmed merge-queue holder holds at any rank, and a ready holder whose effective
			// rank is above every rank the run is judged at holds it, by its head commit (never by
			// an older QueueHead, whose queue place was not read); else a rank not read, or the
			// holder's state not read, is what is missing.
			ranks := w.runRanks(i, q.x)
			if !q.queueHead && (w.queueHolder(q.q) || w.holder(q.q) && w.outranks(q.q, ranks)) {
				holders = append(holders, Holder{Number: other.Number, Layer: x.Number, Files: slices.Clone(answer.Files)})
				continue
			}
			if q.byRank {
				w.addUnreadRanks(&unread, ranks)
				w.addUnreadRanks(&unread, w.sources[q.q])
			}
			if w.stateUnread(q.q) {
				unread.add(fmt.Sprintf("the state of #%d", other.Number))
			}
		}
	}
	switch {
	case len(holders) > 0:
		return judgement{kind: Held, holders: holders, unread: unread, subjectUnread: subjectUnread}
	case len(unread) > 0:
		return judgement{kind: NotJudged, unread: unread, subjectUnread: subjectUnread}
	case baseConflict:
		return judgement{kind: ConflictsWithBase}
	}
	return judgement{kind: Free}
}

// score orders a verdict's weight at a shared head: a hold above an unread fact above a pass.
func score(k VerdictKind) int {
	switch k {
	case Held:
		return 2
	case NotJudged:
		return 1
	}
	return 0
}

// Evaluate is the window's verdict of each head of s: one for each head a subject is at, and one
// for each merge group, with a in place of the conflict worker. Each pull request counts at its
// effective rank: its own, and that of each ready upper layer of its stack that lands it. A
// head several subjects share is judged once, at the effective rank of its highest-ranked ready
// subject: every subject at it but a queued one shows the verdict of that top subject, and
// with tied tops the head is held only when every top is. With no ready subject at it, each keeps
// its own verdict, and the head fails when one is Held or Not judged.
// If a subject is already queued, the shared check stays successful for that stay.
// The queue cap judges last (admit): of the heads every other rule passes, it frees those of the
// highest-ranked ready pull requests the queue has places for, and the others wait. Beside the
// verdicts, Evaluate answers that order, the admission list.
func Evaluate(s Snapshot, a Answers) Evaluation {
	return newWindow(s).evaluate(a)
}

func (w *window) evaluate(a Answers) Evaluation {
	var heads []string
	at := map[string][]int{}
	for i, p := range w.prs {
		if !w.subject(i) {
			continue
		}
		if _, ok := at[p.Head]; !ok {
			heads = append(heads, p.Head)
		}
		at[p.Head] = append(at[p.Head], i)
	}
	judged := make([]headJudgement, len(heads))
	for k, head := range heads {
		judged[k] = w.judgeHead(head, at[head], a)
	}
	admissions := w.admit(judged)
	verdicts := make([]HeadVerdict, 0, len(heads)+len(w.s.MergeGroups))
	for _, h := range judged {
		verdicts = append(verdicts, w.render(h))
	}
	for _, group := range w.s.MergeGroups {
		verdicts = append(verdicts, mergeGroupVerdict(group))
	}
	slices.SortFunc(verdicts, func(x, y HeadVerdict) int { return cmp.Compare(x.Head, y.Head) })
	return Evaluation{Heads: verdicts, Admissions: admissions}
}

// headJudgement is one head's verdict before its copy is written: its subjects (members, in
// number order), each one's judgement, the places in members of its top ready subjects (tops),
// the place of the queued subject that keeps its check successful (queued, -1 for none), and
// whether the queue cap keeps the run published there (kept, decided in admit).
type headJudgement struct {
	head    string
	members []int
	judged  []judgement
	tops    []int
	queued  int
	kept    bool
}

// judgeHead is the verdict of head, at which the subjects members are, in number order.
func (w *window) judgeHead(head string, members []int, a Answers) headJudgement {
	own := make([]judgement, len(members))
	for k, i := range members {
		own[k] = w.judge(i, a)
	}
	tops := w.tops(members)
	judged := slices.Clone(own)
	if len(tops) > 0 {
		best := 2
		for _, k := range tops {
			best = min(best, score(own[k].kind))
		}
		var holders []Holder
		var unread facts
		for _, k := range tops {
			if score(own[k].kind) != best {
				continue
			}
			// Tied tops at one head meet one holder through one change, which each names as its
			// own layer: the holder is kept once for each head of a layer it conflicts with.
			for _, h := range own[k].holders {
				if !slices.ContainsFunc(holders, func(o Holder) bool { return o.Number == h.Number && w.headOfNumber(o.Layer) == w.headOfNumber(h.Layer) }) {
					holders = append(holders, h)
				}
			}
			for _, f := range own[k].unread {
				unread.add(f)
			}
		}
		for k, i := range members {
			switch {
			// A shared passing check would let the unread member enter the queue, too.
			case w.queued(i), own[k].subjectUnread:
			case best == 2:
				judged[k] = judgement{kind: Held, holders: holders}
			case best == 1:
				judged[k] = judgement{kind: NotJudged, unread: unread}
			case score(own[k].kind) != 0:
				judged[k] = judgement{kind: Free}
			default:
				judged[k] = judgement{kind: own[k].kind}
			}
		}
	}
	queued := -1
	for k, j := range judged {
		if j.kind == Queued && (queued < 0 || slices.Contains(tops, k) && !slices.Contains(tops, queued)) {
			queued = k
		}
	}
	return headJudgement{head: head, members: members, judged: judged, tops: tops, queued: queued}
}

// render is the check run of a judged head: its conclusion, its title and each subject's line of
// its summary, and whether the run published there is kept as it is (kept).
func (w *window) render(h headJudgement) HeadVerdict {
	verdict := HeadVerdict{Head: h.head, Conclusion: "success", Kept: h.kept, PullRequests: make([]PullRequestVerdict, len(h.members)), Rank: w.postRank(h.members)}
	for k, i := range h.members {
		j := h.judged[k]
		verdict.PullRequests[k] = PullRequestVerdict{Number: w.prs[i].Number, Kind: j.kind, Holders: j.holders, Unread: j.unread, Wait: j.wait, LowerLayer: j.lowerLayer}
		if j.kind == Held || j.kind == NotJudged || j.kind == WaitsForCap || j.kind == WaitsForLayer {
			verdict.Conclusion = "failure"
		}
	}
	topNumbers := make([]int, len(h.tops))
	for n, k := range h.tops {
		topNumbers[n] = w.prs[h.members[k]].Number
	}
	queuedNumber := 0
	if h.queued >= 0 {
		queuedNumber = verdict.PullRequests[h.queued].Number
		verdict.Conclusion = "success"
		verdict.Title = fmt.Sprintf("In the merge queue: #%d lands", queuedNumber)
	} else {
		verdict.Title = headTitle(verdict.PullRequests, w.s.DefaultBranch, topNumbers)
	}
	for k, i := range h.members {
		v := &verdict.PullRequests[k]
		v.Line = w.line(i, *v, topNumbers)
		if h.queued >= 0 && (v.Kind == Held || v.Kind == NotJudged) {
			v.Line += fmt.Sprintf(" This shared check cannot hold #%d while #%d is queued.", v.Number, queuedNumber)
		}
	}
	verdict.Summary = summary(verdict.PullRequests)
	return verdict
}

// tops is the places in members of the ready subjects no ready subject at the head outranks: the
// effective rank the head is judged at. A rank not read is above none and below none.
func (w *window) tops(members []int) []int {
	var tops []int
	for k, i := range members {
		if !w.readiness[i].Ready {
			continue
		}
		above := slices.ContainsFunc(members, func(j int) bool {
			return w.readiness[j].Ready && w.outranks(j, w.sources[i])
		})
		if !above {
			tops = append(tops, k)
		}
	}
	return tops
}

// postRank is the rank a head's post is ordered by: the highest of the effective ranks of members
// that was read, by postOrder, and a rank not read where none was.
func (w *window) postRank(members []int) DeliveryRank {
	var top DeliveryRank
	for _, i := range members {
		for _, s := range w.sources[i] {
			if postOrder(w.prs[s].Rank, top) < 0 {
				top = w.prs[s].Rank
			}
		}
	}
	return top
}
