package mergewindow_test

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/conflicts"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/mergewindowtest"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// headOf is pull request #n's head in these tests' snapshots.
func headOf(n int) string { return fmt.Sprintf("h%d", n) }

// pull is open pull request #n at rank r: head h<n> on branch b<n>, based on main in no stack,
// approved at its head, its facts and its checks read there with nothing failed; change edits it.
func pull(n int, r mergewindow.DeliveryRank, change ...func(*mergewindow.PullRequest)) mergewindow.PullRequest {
	p := mergewindow.PullRequest{
		Number: n, Head: headOf(n), FactsHead: headOf(n), HeadRef: fmt.Sprintf("b%d", n), BaseRef: "main",
		Approvals: []mergewindow.Approval{{Reviewer: "alice", Commit: headOf(n)}}, ChecksHead: headOf(n),
		StackKnown: true, Rank: r,
	}
	for _, c := range change {
		c(&p)
	}
	return p
}

// approvedEarlier moves a pull request's approval to an older commit no forward merge carries.
func approvedEarlier(p *mergewindow.PullRequest) {
	p.Approvals = []mergewindow.Approval{{Reviewer: "alice", Commit: "older"}}
}

// queued puts a pull request in the merge queue with no approval.
func queued(p *mergewindow.PullRequest) { p.Queued = true; p.Approvals = nil }

// atHead moves a pull request to head, its facts and its checks with it.
func atHead(head string) func(*mergewindow.PullRequest) {
	return func(p *mergewindow.PullRequest) {
		for i := range p.Approvals {
			if p.Approvals[i].Commit == p.Head {
				p.Approvals[i].Commit = head
			}
		}
		p.Head, p.FactsHead, p.ChecksHead = head, head, head
	}
}

// layerOf makes a pull request a layer of stack number based on branch base, with trunk main.
func layerOf(number int, base string) func(*mergewindow.PullRequest) {
	return func(p *mergewindow.PullRequest) {
		p.BaseRef = base
		p.Stack = &mergewindow.StackPlace{Number: number, Trunk: "main"}
	}
}

// window is a snapshot of acme/widgets, whose rules require ci-ok, holding prs.
func window(prs ...mergewindow.PullRequest) mergewindow.Snapshot {
	return mergewindow.Snapshot{Repo: "acme/widgets", DefaultBranch: "main", BaseSHA: "base", RequiredChecks: []string{"ci-ok"}, PullRequests: prs}
}

// edge says landing the head change adds a conflict to the head protected.
type edge struct{ change, protected string }

// answer is the conflict worker's answer to every question Needed asks of s: a conflict in
// s.txt for each question an edge names, by its head and its protected head, and clean
// otherwise. A question Needed does not ask gets no answer, so a verdict that needs one it
// did not ask is Not judged.
func answer(s mergewindow.Snapshot, edges ...edge) mergewindow.Answers {
	a := mergewindow.Answers{}
	for _, q := range mergewindow.Needed(s) {
		verdict, files := conflicts.VerdictClean, []string{}
		if slices.Contains(edges, edge{q.Head, q.Protected}) {
			verdict, files = conflicts.VerdictConflict, []string{"s.txt"}
		}
		a[mergewindow.ConflictKey{Base: s.BaseSHA, Below: q.Below, Head: q.Head, Protected: q.Protected}] = conflicts.Answer{Question: q, Verdict: verdict, Files: files, Method: conflicts.MethodVersion}
	}
	return a
}

// asks is whether Needed asks of s whether landing head, on any layer below it, adds a conflict
// to protected.
func asks(s mergewindow.Snapshot, head, protected string) bool {
	return slices.ContainsFunc(mergewindow.Needed(s), func(q conflicts.Question) bool { return q.Head == head && q.Protected == protected })
}

// conflictEdges is an edge each way between a and b.
func conflictEdges(a, b string) []edge { return []edge{{a, b}, {b, a}} }

// verdictOf is pull request #n's verdict and its head's, failing the test where n has none.
func verdictOf(t *testing.T, verdicts []mergewindow.HeadVerdict, n int) (mergewindow.HeadVerdict, mergewindow.PullRequestVerdict) {
	t.Helper()
	for _, h := range verdicts {
		for _, p := range h.PullRequests {
			if p.Number == n && p.Kind != mergewindow.MergeGroup {
				return h, p
			}
		}
	}
	t.Fatalf("no verdict of #%d among %+v", n, verdicts)
	return mergewindow.HeadVerdict{}, mergewindow.PullRequestVerdict{}
}

// holders is the numbers of v's holders.
func holders(v mergewindow.PullRequestVerdict) []int {
	var numbers []int
	for _, h := range v.Holders {
		numbers = append(numbers, h.Number)
	}
	return numbers
}

// requireKind fails the test unless #n's verdict is kind, held by exactly holding where it is
// held, and its head's title is title (unchecked when empty).
func requireKind(t *testing.T, verdicts []mergewindow.HeadVerdict, n int, kind mergewindow.VerdictKind, title string, holding ...int) {
	t.Helper()
	head, v := verdictOf(t, verdicts, n)
	if v.Kind != kind || !slices.Equal(holders(v), holding) || title != "" && head.Title != title {
		t.Fatalf("#%d = kind %d held by %v, head %s %q; want kind %d held by %v, title %q\nsummary:\n%s", n, v.Kind, holders(v), head.Conclusion, head.Title, kind, holding, title, head.Summary)
	}
	wantConclusion := "success"
	if slices.ContainsFunc(head.PullRequests, func(p mergewindow.PullRequestVerdict) bool {
		return p.Kind == mergewindow.Held || p.Kind == mergewindow.NotJudged || p.Kind == mergewindow.WaitsForCap || p.Kind == mergewindow.WaitsForLayer
	}) {
		wantConclusion = "failure"
	}
	if head.Conclusion != wantConclusion {
		t.Fatalf("head %s conclusion %q, want %q", head.Head, head.Conclusion, wantConclusion)
	}
}

func TestWindowHoldsOnlyConflictsAboveIt(t *testing.T) {
	t.Parallel()
	p := pull(1, issueRank(2, "ACME", "M"))
	for _, row := range []struct {
		name  string
		other mergewindow.PullRequest
		kind  mergewindow.VerdictKind
		held  []int
	}{
		{"a ready P1 holds it", pull(2, issueRank(1, "ACME", "Z")), mergewindow.Held, []int{2}},
		{"a ready P3 does not", pull(2, issueRank(3, "ACME", "A")), mergewindow.Free, nil},
		{"a ready P2 below it on the board does not", pull(2, issueRank(2, "ACME", "N")), mergewindow.Free, nil},
		{"a P1 approved only at an older head does not", pull(2, issueRank(1, "ACME", "Z"), approvedEarlier), mergewindow.Free, nil},
		{"a ready P2 of another project does not", pull(2, issueRank(2, "OTHER", "A")), mergewindow.Free, nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			s := window(p, row.other)
			verdicts := mergewindow.Evaluate(s, answer(s, conflictEdges(headOf(1), headOf(2))...)).Heads
			title := freeTitle(1)
			if row.kind == mergewindow.Held {
				title = "Held by #2"
			}
			requireKind(t, verdicts, 1, row.kind, title, row.held...)
		})
	}
	t.Run("the lower one of one project is held by it", func(t *testing.T) {
		s := window(p, pull(2, issueRank(2, "ACME", "N")))
		verdicts := mergewindow.Evaluate(s, answer(s, conflictEdges(headOf(1), headOf(2))...)).Heads
		requireKind(t, verdicts, 2, mergewindow.Held, "Held by #1", 1)
	})
	t.Run("ranked below everything, it conflicts with nothing", func(t *testing.T) {
		s := window(pull(1, noIssue), pull(2, issueRank(0, "ACME", "A")), pull(3, issueRank(1, "OTHER", "A")))
		verdicts := mergewindow.Evaluate(s, answer(s)).Heads
		requireKind(t, verdicts, 1, mergewindow.Free, freeTitle(1))
	})
}

func TestQueuedPullRequestLands(t *testing.T) {
	t.Parallel()
	conflicting := conflictEdges(headOf(1), headOf(2))
	t.Run("a queued pull request keeps its success when a conflicting higher one turns ready", func(t *testing.T) {
		p := pull(1, issueRank(2, "ACME", "M"), queued)
		before := window(p, pull(2, issueRank(0, "ACME", "A"), approvedEarlier))
		requireKind(t, mergewindow.Evaluate(before, answer(before, conflicting...)).Heads, 1, mergewindow.Queued, queuedTitle(1))
		after := window(p, pull(2, issueRank(0, "ACME", "A")))
		requireKind(t, mergewindow.Evaluate(after, answer(after, conflicting...)).Heads, 1, mergewindow.Queued, queuedTitle(1))
	})
	t.Run("a queued pull request holds a lower one", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M")), pull(2, issueRank(1, "ACME", "A"), queued))
		requireKind(t, mergewindow.Evaluate(s, answer(s, conflicting...)).Heads, 1, mergewindow.Held, "Held by #2", 2)
	})
	t.Run("a queue place not read is no queue place", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M"), queued, func(p *mergewindow.PullRequest) { p.Unread = []string{mergewindow.UnreadQueue} }), pull(2, issueRank(0, "ACME", "A")))
		requireKind(t, mergewindow.Evaluate(s, answer(s, conflicting...)).Heads, 1, mergewindow.Held, "Held by #2", 2)
	})
}

func TestStackJudgedByWhatItLands(t *testing.T) {
	t.Parallel()
	l1Head, l2Head, qHead := headOf(1), headOf(2), headOf(3)
	q := pull(3, issueRank(2, "ACME", "M"))
	t.Run("the upper layer's own change", func(t *testing.T) {
		s := window(pull(1, issueRank(3, "ACME", "A"), layerOf(7, "main")), pull(2, issueRank(3, "ACME", "A"), layerOf(7, "b1")), q)
		verdicts := mergewindow.Evaluate(s, answer(s, edge{l2Head, qHead})).Heads
		requireKind(t, verdicts, 2, mergewindow.Held, "Held by #3", 3)
		requireKind(t, verdicts, 1, mergewindow.Free, "")
	})
	t.Run("a lower layer the merge lands", func(t *testing.T) {
		s := window(pull(1, issueRank(3, "ACME", "A"), layerOf(7, "main")), pull(2, issueRank(3, "ACME", "A"), layerOf(7, "b1")), q)
		verdicts := mergewindow.Evaluate(s, answer(s, edge{l1Head, qHead})).Heads
		requireKind(t, verdicts, 2, mergewindow.Held, "Held by #3", 3)
		_, v := verdictOf(t, verdicts, 2)
		if v.Holders[0].Layer != 1 || !strings.Contains(v.Line, "#1") {
			t.Fatalf("#2's hold = %+v, line %q; want the layer #1 named", v.Holders, v.Line)
		}
	})
	t.Run("two layers of one stack hold nothing against each other", func(t *testing.T) {
		s := window(pull(1, issueRank(1, "ACME", "A"), layerOf(7, "main")), pull(2, issueRank(3, "ACME", "A"), layerOf(7, "b1")))
		verdicts := mergewindow.Evaluate(s, answer(s, conflictEdges(l1Head, l2Head)...)).Heads
		requireKind(t, verdicts, 1, mergewindow.Free, "")
		requireKind(t, verdicts, 2, mergewindow.Free, "")
	})
	t.Run("a bottom layer with no stack fact", func(t *testing.T) {
		l1 := pull(1, issueRank(3, "ACME", "A"), func(p *mergewindow.PullRequest) { p.StackKnown = false })
		l2 := pull(2, issueRank(3, "ACME", "B"), layerOf(7, "b1"))
		s := window(l1, l2, q)
		verdicts := mergewindow.Evaluate(s, answer(s, append(conflictEdges(l1Head, l2Head), edge{l1Head, qHead})...)).Heads
		requireKind(t, verdicts, 2, mergewindow.Held, "Held by #3", 3)
		requireKind(t, verdicts, 1, mergewindow.Held, "Held by #3", 3)
		_, v := verdictOf(t, verdicts, 2)
		if v.Holders[0].Layer != 1 || !strings.Contains(v.Line, "#1") {
			t.Fatalf("#2's hold = %+v, line %q; want the layer #1 named", v.Holders, v.Line)
		}
	})
	for _, approved := range []bool{false, true} {
		t.Run(fmt.Sprintf("P1 top on P3 base approved %t", approved), func(t *testing.T) {
			l1 := pull(1, issueRank(3, "ACME", "A"), layerOf(7, "main"))
			if !approved {
				l1.Approvals = nil
			}
			s := window(l1, pull(2, issueRank(1, "ACME", "A"), layerOf(7, "b1")), q)
			v := mergewindow.Evaluate(s, answer(s, edge{l1Head, qHead}, edge{qHead, l2Head})).Heads
			requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
			requireKind(t, v, 3, mergewindow.Held, "Held by #2", 2)
			if approved {
				// A request of the lower layer alone is judged at the top layer's P1 too: GitHub
				// reads this one check for it and for the whole stack.
				requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
			}
		})
	}
	// Ready P1 B stands on ready P3 A, and ready P2 C conflicts with A both ways.
	// GitHub reads A's check for a request of A alone and for B's whole stack.
	// While B is ready and needs A, A takes B's P1 for both.
	// Judged at its own P3, A was held by C, and with it the run B lands, while C waited for B.
	t.Run("a ready upper layer lends its rank to the lower layer it needs", func(t *testing.T) {
		a, b, c, d := headOf(1), headOf(2), headOf(3), headOf(4)
		lower := func(r mergewindow.DeliveryRank, change ...func(*mergewindow.PullRequest)) mergewindow.PullRequest {
			return pull(1, r, append([]func(*mergewindow.PullRequest){layerOf(7, "main")}, change...)...)
		}
		upper := func(r mergewindow.DeliveryRank, change ...func(*mergewindow.PullRequest)) mergewindow.PullRequest {
			return pull(2, r, append([]func(*mergewindow.PullRequest){layerOf(7, "b1")}, change...)...)
		}
		p1, p2, p3 := issueRank(1, "ACME", "A"), issueRank(2, "ACME", "M"), issueRank(3, "ACME", "A")
		// C's change would add a conflict to A's head and to B's, which holds A's change; A's
		// change would add one to C's head.
		edges := append(conflictEdges(a, c), edge{c, b})
		t.Run("the lower layer alone and the whole stack", func(t *testing.T) {
			s := window(lower(p3), upper(p1), pull(3, p2))
			v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
			requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
			requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
			// A holds C at the rank it takes: C's merge would add a conflict to a ready P1.
			requireKind(t, v, 3, mergewindow.Held, "Held by #1, #2", 1, 2)
			if asks(s, a, c) {
				t.Fatalf("Needed asks whether A adds a conflict to C, which ranks below A's P1 from B: %+v", mergewindow.Needed(s))
			}
			_, av := verdictOf(t, v, 1)
			_, cv := verdictOf(t, v, 3)
			if !strings.Contains(av.Line, "at the rank of #2") || !strings.Contains(cv.Line, "at the rank of #2") {
				t.Fatalf("lines %q and %q; want each to say #1 is at the rank of #2", av.Line, cv.Line)
			}
		})
		t.Run("the lower layer approved only at an older head", func(t *testing.T) {
			s := window(lower(p3, approvedEarlier), upper(p1), pull(3, p2))
			v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
			requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
			requireKind(t, v, 3, mergewindow.Held, "Held by #2", 2)
		})
		// In production a bottom layer often holds only the read of no stack its opening gave, or a
		// read at an older head: the reconcile reads a pull request's stack only while it is
		// approved or queued. A's place in the stack follows from B's own: B's stack read now at its
		// head and base, and B's chain of in-repository layers down to that stack's trunk.
		for _, row := range []struct {
			name   string
			change func(*mergewindow.PullRequest)
		}{
			{"the lower layer read in no stack at its opening", func(p *mergewindow.PullRequest) { p.Stack = nil }},
			{"the lower layer's stack read at an older head", func(p *mergewindow.PullRequest) { p.StackKnown = false }},
		} {
			t.Run(row.name, func(t *testing.T) {
				s := window(lower(p3, row.change), upper(p1), pull(3, p2))
				v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
				requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
				requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
				requireKind(t, v, 3, mergewindow.Held, "Held by #1, #2", 1, 2)
				if asks(s, a, c) {
					t.Fatalf("Needed asks whether A adds a conflict to C, which ranks below A's P1 from B: %+v", mergewindow.Needed(s))
				}
			})
		}
		// A recomputed snapshot takes the rank back when B is no longer a ready layer that needs
		// A, and no guessed membership lends it: A read now in another stack, a fork's branch of
		// A's name, a chain that is broken, or B's stack read failed or read at an older head. A
		// then waits for C.
		for _, row := range []struct {
			name         string
			lower, upper mergewindow.PullRequest
			c            mergewindow.VerdictKind
			cTitle       string
			cHeld        []int
		}{
			{"the upper layer not ready", lower(p3), upper(p1, approvedEarlier), mergewindow.Free, freeTitle(3), nil},
			{"the upper layer no longer on it", lower(p3), pull(2, p1), mergewindow.Held, "Held by #2", []int{2}},
			{"the upper layer's stack read failed", lower(p3), upper(p1, func(p *mergewindow.PullRequest) { p.Unread = []string{mergewindow.UnreadStack} }), mergewindow.NotJudged, "Not judged: the state of #2", nil},
			{"the upper layer's stack read at an older head", lower(p3), upper(p1, func(p *mergewindow.PullRequest) { p.StackKnown = false }), mergewindow.NotJudged, "Not judged: the state of #2", nil},
			{"the upper layer's chain broken", lower(p3), upper(p1, func(p *mergewindow.PullRequest) { p.BaseRef = "gone" }), mergewindow.Held, "Held by #2", []int{2}},
			{"the lower layer read now in another stack", lower(p3, layerOf(8, "main")), upper(p1), mergewindow.Held, "Held by #2", []int{2}},
			// LoadWindowSnapshot keeps no HeadRef for a fork's pull request (windowPullRequest).
			{"a fork's branch of the lower layer's name", pull(1, p3, func(p *mergewindow.PullRequest) { p.HeadRef = "" }), upper(p1), mergewindow.Held, "Held by #2", []int{2}},
		} {
			t.Run(row.name, func(t *testing.T) {
				s := window(row.lower, row.upper, pull(3, p2))
				v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
				requireKind(t, v, 1, mergewindow.Held, "Held by #3", 3)
				requireKind(t, v, 3, row.c, row.cTitle, row.cHeld...)
				if !asks(s, a, c) {
					t.Fatalf("Needed does not ask whether A adds a conflict to C: %+v", mergewindow.Needed(s))
				}
			})
		}
		// Two pull requests name the branch B stands on: the chain is ambiguous, so B lends
		// nothing, and B's own run is not judged.
		t.Run("two pull requests on the branch the upper layer stands on", func(t *testing.T) {
			s := window(lower(p3), upper(p1), pull(3, p2), pull(5, p3, func(p *mergewindow.PullRequest) { p.HeadRef = "b1" }))
			v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
			requireKind(t, v, 1, mergewindow.Held, "Held by #3", 3)
			requireKind(t, v, 2, mergewindow.NotJudged, "Not judged: the stack of #2")
		})
		t.Run("an unrelated pull request above the lent rank", func(t *testing.T) {
			s := window(lower(p3), upper(p1), pull(3, p2), pull(4, issueRank(0, "ACME", "Z")))
			v := mergewindow.Evaluate(s, answer(s, slices.Concat(edges, []edge{{a, d}})...)).Heads
			requireKind(t, v, 1, mergewindow.Held, "Held by #4", 4)
			requireKind(t, v, 2, mergewindow.Held, "Held by #4", 4)
			requireKind(t, v, 3, mergewindow.Held, "Held by #1, #2", 1, 2)
			if _, bv := verdictOf(t, v, 2); bv.Holders[0].Layer != 1 {
				t.Fatalf("#2's hold = %+v; want it through the layer #1", bv.Holders)
			}
		})
		t.Run("the lower layer's own rank above the upper's", func(t *testing.T) {
			s := window(lower(p1), upper(p3), pull(3, p2))
			v := mergewindow.Evaluate(s, answer(s, edges...)).Heads
			requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
			requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
			requireKind(t, v, 3, mergewindow.Held, "Held by #1", 1)
		})
		// A is the project ACME's P1 at board B, B the project OTHER's P1 at board U, and C
		// ACME's P1 at board M. A's own rank is above C's and B's is equal to it, so C holds
		// nothing of A, and A still holds C: no one of the two equal projects is chosen.
		t.Run("two projects at one priority", func(t *testing.T) {
			s := window(lower(issueRank(1, "ACME", "B")), upper(issueRank(1, "OTHER", "U")), pull(3, issueRank(1, "ACME", "M")))
			v := mergewindow.Evaluate(s, answer(s, conflictEdges(a, c)...)).Heads
			requireKind(t, v, 1, mergewindow.Free, freeTitle(1))
			requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
			requireKind(t, v, 3, mergewindow.Held, "Held by #1", 1)
		})
	})
	// #3 is the layer under ready #2, and ready #4 shares #3's head. Judged at #4's rank, the head
	// would be held by #2, which is in #3's stack and lands #3's head with it, so #3's check would
	// fail and the stack could not merge.
	// A pull request at a layer's head imports no holder from that layer's stack; a holder outside
	// the stack still holds the head, and a stack whose facts were not read frees nothing.
	t.Run("a pull request at a layer's head imports no holder from its stack", func(t *testing.T) {
		const shared = "shared"
		upper := func(change ...func(*mergewindow.PullRequest)) mergewindow.PullRequest {
			return pull(2, issueRank(1, "ACME", "U"), append([]func(*mergewindow.PullRequest){layerOf(7, "b3")}, change...)...)
		}
		layer := pull(3, issueRank(1, "OTHER", "U"), atHead(shared), approvedEarlier)
		alias := pull(4, issueRank(-1, "ACME", "V"), atHead(shared))
		toUpper := edge{shared, headOf(2)}
		t.Run("the layer's own stack", func(t *testing.T) {
			s := window(upper(), layer, alias)
			v := mergewindow.Evaluate(s, answer(s, toUpper)).Heads
			requireKind(t, v, 3, mergewindow.Free, freeTitle(4))
			requireKind(t, v, 4, mergewindow.Free, freeTitle(4))
			requireKind(t, v, 2, mergewindow.Free, freeTitle(2))
			if asks(s, shared, headOf(2)) {
				t.Fatalf("Needed asks whether the shared head adds a conflict to #2: %+v", mergewindow.Needed(s))
			}
		})
		t.Run("a holder outside the stack", func(t *testing.T) {
			s := window(upper(), layer, alias, pull(5, issueRank(0, "ACME", "A")))
			v := mergewindow.Evaluate(s, answer(s, toUpper, edge{shared, headOf(5)})).Heads
			requireKind(t, v, 3, mergewindow.Held, "Held by #5", 5)
			requireKind(t, v, 4, mergewindow.Held, "Held by #5", 5)
		})
		t.Run("the upper layer's stack not read", func(t *testing.T) {
			s := window(upper(func(p *mergewindow.PullRequest) { p.StackKnown = false }), layer, alias)
			v := mergewindow.Evaluate(s, answer(s, toUpper)).Heads
			requireKind(t, v, 3, mergewindow.NotJudged, "Not judged: the state of #2")
			requireKind(t, v, 4, mergewindow.NotJudged, "Not judged: the state of #2")
		})
		// A failed read leaves #2's older stack in place, but it is not evidence
		// that #2 is a current holder or that it belongs to #3's stack.
		t.Run("the upper layer's stack read failed", func(t *testing.T) {
			s := window(upper(func(p *mergewindow.PullRequest) { p.Unread = []string{mergewindow.UnreadStack} }), layer, alias)
			v := mergewindow.Evaluate(s, answer(s, toUpper)).Heads
			requireKind(t, v, 3, mergewindow.NotJudged, "Not judged: the state of #2")
			requireKind(t, v, 4, mergewindow.NotJudged, "Not judged: the state of #2")
		})
	})
	t.Run("a chain that reaches no open pull request is broken", func(t *testing.T) {
		s := window(pull(2, issueRank(1, "ACME", "A"), layerOf(7, "gone")), q)
		requireKind(t, mergewindow.Evaluate(s, answer(s)).Heads, 2, mergewindow.NotJudged, "Not judged: the stack of #2")
	})
	// The ready top layer lands the unapproved lower layer at P1, above the conflicting P2.
	t.Run("through the intake", func(t *testing.T) {
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		w := &writes{h: h}
		base := h.Origin.SHA("main")
		l1 := h.Commit(base, "l1 edits s", map[string]string{"s.txt": "l1\n"})
		l2 := h.Commit(l1, "l2 adds a file", map[string]string{"l2.txt": "l2\n"})
		q := h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
		h.Issue("ACME-3", "ACME", 3, "A")
		h.Issue("ACME-1", "ACME", 1, "A")
		h.Issue("ACME-2", "ACME", 2, "A")
		h.Open(1, "ACME-3", l1, "l1", "main")
		h.Settle(1, l1)
		h.Open(2, "ACME-1", l2, "l2", "l1")
		h.Stack(2, 3, "main")
		h.Approve(2, l2)
		h.Settle(2, l2)
		h.Open(3, "ACME-2", q, "b3", "main")
		h.Approve(3, q)
		h.Settle(3, q)
		h.Pass()
		// Q, below L2, would add a conflict to L2's head, which holds L1's change: L2 holds Q.
		w.require(t, "the stack's top layer", create(l2, "success", freeTitle(2)), create(q, "failure", "Held by #2"))
	})
	// A request of the lower layer alone through the intake: L1 takes L2's P1 while L2 is ready
	// and stands on it, and Q, a P2 whose change conflicts with L1's, waits for both. Once L2's
	// approval is dismissed, L1 is back at its own P3 and waits for Q. L1 holds only the read of
	// no stack its opening gave (stack_read with no stack), as a bottom layer opened before its
	// stack does: its place in the stack follows from L2's stack and L2's chain.
	t.Run("the lower layer alone through the intake", func(t *testing.T) {
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		w := &writes{h: h}
		base := h.Origin.SHA("main")
		l1 := h.Commit(base, "l1 edits s", map[string]string{"s.txt": "l1\n"})
		l2 := h.Commit(l1, "l2 adds a file", map[string]string{"l2.txt": "l2\n"})
		q := h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
		h.Issue("ACME-3", "ACME", 3, "A")
		h.Issue("ACME-1", "ACME", 1, "A")
		h.Issue("ACME-2", "ACME", 2, "A")
		h.Open(1, "ACME-3", l1, "l1", "main")
		h.Deliver(map[string]any{"kind": "pr", "action": "opened", "number": "1", "head_sha": l1, "head_ref": "l1", "base_ref": "main", "draft": "false",
			"issue_key": "ACME-3", "title": "feat: pull request 1", "head_repo": mergewindowtest.Repo, "stack_read": "true"})
		h.Approve(1, l1)
		h.Settle(1, l1)
		h.Open(2, "ACME-1", l2, "l2", "l1")
		h.Stack(2, 3, "main")
		h.Approve(2, l2)
		h.Settle(2, l2)
		h.Open(3, "ACME-2", q, "b3", "main")
		h.Approve(3, q)
		h.Settle(3, q)
		h.Pass()
		w.require(t, "a ready stack", create(l1, "success", freeTitle(1)), create(l2, "success", freeTitle(2)), create(q, "failure", "Held by #1, #2"))
		h.Dismiss(2)
		h.Pass()
		w.require(t, "the upper layer's approval dismissed", create(l1, "failure", "Held by #3"), create(q, "success", freeTitle(3)))
	})
	// A pull request at a layer's head, through the intake: #4 is at the head of #3, the layer
	// under #2, and #2's change edits the file #3's change edits, so landing that head alone would
	// add a conflict to #2's head. #2's stack lands that head, so only an unrelated pull request
	// holds it: #5, once it is ready. #3's own reads show no stack, and #3 takes #2's P1 through
	// #2's chain, so the head is judged at #3, above #4's P2.
	t.Run("a pull request at a layer's head through the intake", func(t *testing.T) {
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		w := &writes{h: h}
		base := h.Origin.SHA("main")
		l3 := h.Commit(base, "l3 edits s", map[string]string{"s.txt": "l3\n"})
		l2 := h.Commit(l3, "l2 edits s again", map[string]string{"s.txt": "l2\n"})
		h.Issue("ACME-1", "ACME", 1, "A")
		h.Issue("ACME-2", "ACME", 2, "A")
		h.Issue("ACME-3", "ACME", 3, "A")
		h.Open(3, "ACME-3", l3, "l3", "main")
		h.Approve(3, l3)
		h.Settle(3, l3)
		h.Open(2, "ACME-1", l2, "l2", "l3")
		h.Stack(2, 5, "main")
		h.Approve(2, l2)
		h.Settle(2, l2)
		h.Open(4, "ACME-2", l3, "b4", "main")
		h.Approve(4, l3)
		h.Settle(4, l3)
		h.Pass()
		w.require(t, "a pull request at the layer's head", create(l2, "success", freeTitle(2)), create(l3, "success", freeTitle(3)))
		q := h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
		h.Issue("ACME-0", "ACME", 0, "A")
		h.Open(5, "ACME-0", q, "b5", "main")
		h.Approve(5, q)
		h.Settle(5, q)
		h.Pass()
		w.require(t, "an unrelated holder", create(l2, "failure", "Held by #5"), create(l3, "failure", "Held by #5"), create(q, "success", freeTitle(5)))
	})
	// A fork with the same branch name is not a layer of the landing run.
	t.Run("a fork's branch of a layer's name is no layer", func(t *testing.T) {
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		w := &writes{h: h}
		base := h.Origin.SHA("main")
		f := h.Commit(base, "a fork adds a file", map[string]string{"f.txt": "f\n"})
		l1 := h.Commit(base, "l1 edits s", map[string]string{"s.txt": "l1\n"})
		l2 := h.Commit(l1, "l2 adds a file", map[string]string{"l2.txt": "l2\n"})
		q := h.Commit(base, "q edits s", map[string]string{"s.txt": "q\n"})
		h.Issue("ACME-3", "ACME", 3, "A")
		h.Issue("ACME-4", "ACME", 3, "B")
		h.Issue("ACME-1", "ACME", 1, "A")
		h.Issue("ACME-2", "ACME", 2, "A")
		h.OpenFrom(1, "ACME-3", f, "l1", "main", "someone/r")
		h.Approve(1, f)
		h.Settle(1, f)
		h.Open(2, "ACME-4", l1, "l1", "main")
		h.Settle(2, l1)
		h.Open(3, "ACME-1", l2, "l2", "l1")
		h.Stack(3, 3, "main")
		h.Approve(3, l2)
		h.Settle(3, l2)
		h.Open(4, "ACME-2", q, "b4", "main")
		h.Approve(4, q)
		h.Settle(4, q)
		h.Pass()
		w.require(t, "a fork beside a stack", create(f, "success", freeTitle(1)), create(l2, "success", freeTitle(3)), create(q, "failure", "Held by #3"))
	})
}

// snapshotOf builds a snapshot of acme/widgets read at readAt, through BuildSnapshot at now, of
// prs, with the issues ACME-1 (P1) and ACME-2 (P2) and ACME-3 (P3).
func snapshotOf(readAt, now time.Time, prs ...mergewindow.SnapshotPullRequest) mergewindow.Snapshot {
	p := func(n int) *int { return &n }
	return mergewindow.BuildSnapshot(mergewindow.SnapshotInput{
		Repo: "acme/widgets", ReadAt: &readAt, DefaultBranch: "main", BaseSHA: "base", RequiredChecks: []string{"ci-ok"},
		PullRequests: prs,
		Issues: map[string]mergewindow.IssueFacts{
			"ACME-1": {Project: "ACME", Rank: "A", Priority: p(1)},
			"ACME-2": {Project: "ACME", Rank: "B", Priority: p(2)},
			"ACME-3": {Project: "ACME", Rank: "C", Priority: p(3)},
		},
	}, now)
}

// linked is pull request #n as the snapshot input holds it, linked to issue ("" for none), with
// the link read at checked (nil for never).
func linked(n int, issue string, checked *time.Time, change ...func(*mergewindow.PullRequest)) mergewindow.SnapshotPullRequest {
	return mergewindow.SnapshotPullRequest{PullRequest: pull(n, mergewindow.DeliveryRank{}, change...), IssueKey: issue, CheckedAt: checked}
}

func TestUnreadRankPostsNoSuccess(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	fresh, read := now.Add(-time.Minute), now.Add(-time.Hour)
	conflicting := conflictEdges(headOf(1), headOf(2))
	for _, row := range []struct {
		name   string
		readAt time.Time
		p, q   mergewindow.SnapshotPullRequest
		edges  []edge
		kind   mergewindow.VerdictKind
		title  string
	}{
		{"its issue unread", fresh, linked(1, "", nil), linked(2, "ACME-1", &read), conflicting, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1"},
		{"its issue read as none", fresh, linked(1, "", &read), linked(2, "ACME-3", &read), conflicting, mergewindow.Held, "Held by #2"},
		{"its issue unread and nothing it conflicts with", fresh, linked(1, "", nil), linked(2, "ACME-1", &read), nil, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1"},
		{"the holder's issue unread", fresh, linked(1, "ACME-2", &read), linked(2, "", nil), conflicting, mergewindow.NotJudged, "Not judged: the Dispatch issue of #2"},
		{"an issue Dispatch does not hold", fresh, linked(1, "ACME-404", &read), linked(2, "ACME-1", &read), conflicting, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1"},
		{"GitHub not read for 16 minutes, so the window gives way", now.Add(-16 * time.Minute), linked(1, "ACME-2", &read), linked(2, "ACME-1", &read), nil, mergewindow.GivesWay, gaveWayPrefix + "GitHub not read since 2026-11-29T11:44:00Z"},
		{"the holder's checks unread", fresh, linked(1, "ACME-2", &read), linked(2, "ACME-1", &read, func(p *mergewindow.PullRequest) { p.Unread = []string{mergewindow.UnreadChecks} }), conflicting, mergewindow.NotJudged, "Not judged: the state of #2"},
		{"the holder's checks unread and no conflict", fresh, linked(1, "ACME-2", &read), linked(2, "ACME-1", &read, func(p *mergewindow.PullRequest) { p.Unread = []string{mergewindow.UnreadChecks} }), nil, mergewindow.Free, freeTitle(1)},
		{"its stack unread", fresh, linked(1, "ACME-2", &read, func(p *mergewindow.PullRequest) { p.BaseRef, p.StackKnown = "feature", false }), linked(2, "ACME-1", &read), conflicting, mergewindow.NotJudged, "Not judged: the stack of #1"},
		{"its stack unread and queued", fresh, linked(1, "ACME-2", &read, queued, func(p *mergewindow.PullRequest) { p.BaseRef, p.StackKnown = "feature", false }), linked(2, "ACME-1", &read), conflicting, mergewindow.Queued, queuedTitle(1)},
	} {
		t.Run(row.name, func(t *testing.T) {
			s := snapshotOf(row.readAt, now, row.p, row.q)
			requireKind(t, mergewindow.Evaluate(s, answer(s, row.edges...)).Heads, 1, row.kind, row.title, map[bool][]int{true: {2}}[row.kind == mergewindow.Held]...)
		})
	}
	t.Run("an unread issue without another request", func(t *testing.T) {
		s := snapshotOf(fresh, now, linked(1, "", nil))
		requireKind(t, mergewindow.Evaluate(s, nil).Heads, 1, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1")
	})
	t.Run("expired repository facts without another request give way", func(t *testing.T) {
		s := snapshotOf(now.Add(-16*time.Minute), now, linked(1, "ACME-2", &read))
		requireKind(t, mergewindow.Evaluate(s, nil).Heads, 1, mergewindow.GivesWay, gaveWayPrefix+"GitHub not read since 2026-11-29T11:44:00Z")
	})
	t.Run("its own checks unread without another request", func(t *testing.T) {
		s := snapshotOf(fresh, now, linked(1, "ACME-2", &read, func(p *mergewindow.PullRequest) {
			p.Unread = []string{mergewindow.UnreadChecks}
		}))
		requireKind(t, mergewindow.Evaluate(s, nil).Heads, 1, mergewindow.NotJudged, "Not judged: the checks of #1 at h1")
	})
	t.Run("an unread issue at a shared head", func(t *testing.T) {
		s := snapshotOf(fresh, now, linked(1, "", nil), linked(2, "ACME-1", &read, atHead(headOf(1))))
		requireKind(t, mergewindow.Evaluate(s, nil).Heads, 1, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1")
		s.PullRequests[1].Queued = true
		h, _ := verdictOf(t, mergewindow.Evaluate(s, nil).Heads, 1)
		if h.Conclusion != "success" || h.Title != queuedTitle(2) {
			t.Fatalf("already queued alias: conclusion=%s title=%q", h.Conclusion, h.Title)
		}
	})
	t.Run("a failed stack read cannot replace a hold with success", func(t *testing.T) {
		lower := linked(1, "ACME-3", &read)
		upper := linked(2, "ACME-2", &read, layerOf(7, "b1"))
		higher := linked(3, "ACME-1", &read)
		edges := conflictEdges(headOf(2), headOf(3))
		s := snapshotOf(fresh, now, lower, upper, higher)
		_, held := verdictOf(t, mergewindow.Evaluate(s, answer(s, edges...)).Heads, 2)
		if held.Kind != mergewindow.Held || !slices.Equal(holders(held), []int{3}) {
			t.Fatalf("before the failed read, layer #2 must wait for #3: %+v", held)
		}

		// A refused read leaves the old stack and its head in the store.
		upper.Unread = []string{mergewindow.UnreadStack}
		higher.Approvals = nil
		s = snapshotOf(fresh, now, lower, upper, higher)
		h, unread := verdictOf(t, mergewindow.Evaluate(s, answer(s, edges...)).Heads, 2)
		if unread.Kind != mergewindow.NotJudged || h.Conclusion != "failure" {
			t.Fatalf("layer #2 after the failed read: verdict=%+v, conclusion=%s", unread, h.Conclusion)
		}
	})
	t.Run("a missing answer", func(t *testing.T) {
		s := snapshotOf(fresh, now, linked(1, "ACME-2", &read), linked(2, "ACME-1", &read))
		requireKind(t, mergewindow.Evaluate(s, nil).Heads, 1, mergewindow.NotJudged, "Not judged: the conflict of #1 with #2")
	})
	t.Run("an error answer", func(t *testing.T) {
		s := snapshotOf(fresh, now, linked(1, "ACME-2", &read), linked(2, "ACME-1", &read))
		a := answer(s)
		for key, v := range a {
			v.Verdict, v.Error = conflicts.VerdictError, "the stack is not up to date"
			a[key] = v
		}
		requireKind(t, mergewindow.Evaluate(s, a).Heads, 1, mergewindow.NotJudged, "Not judged: the conflict of #1 with #2")
	})
	// Q is approved at its head and no settlement of it arrives: its failed checks come from the
	// CI record alone, and a record that cannot be read, or is absent, is no clean record.
	t.Run("through the reconcile", func(t *testing.T) {
		reconciled := func(t *testing.T, pFile string) *pair {
			x := newPairWith(t, pFile, false)
			x.h.GitHub.SetPull(mergewindowtest.Pull{Number: 1, Head: x.p, HeadRef: "b1", BaseRef: "main", Approvals: []mergewindowtest.Review{{Reviewer: "alice", Commit: x.p, WriteAccess: true}}})
			x.h.GitHub.SetPull(mergewindowtest.Pull{Number: 2, Head: x.q, HeadRef: "b2", BaseRef: "main", Approvals: []mergewindowtest.Review{{Reviewer: "bob", Commit: x.q, WriteAccess: true}}})
			return x
		}
		notJudged := "Not judged: the state of #2"
		notJudgedChecks := func(head string) string { return "Not judged: the checks of #2 at " + head[:7] }
		t.Run("a record that cannot be read, then one, then one gone, then a settlement", func(t *testing.T) {
			x := reconciled(t, "s.txt")
			x.h.CI.Refuse(x.q)
			x.h.Reconcile()
			x.h.Pass()
			x.w.require(t, "a refused read", create(x.p, "failure", notJudged), create(x.q, "failure", notJudgedChecks(x.q)))
			x.h.CI.Failed(x.q)
			x.h.Reconcile()
			x.h.Pass()
			x.w.require(t, "a record with nothing failed", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
			x.h.CI.Absent(x.q)
			x.h.Reconcile()
			x.h.Pass()
			x.w.require(t, "the record expired", create(x.p, "failure", notJudged), create(x.q, "failure", notJudgedChecks(x.q)))
			x.h.Settle(2, x.q)
			x.h.Pass()
			x.w.require(t, "a settlement", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
		})
		t.Run("no record yet", func(t *testing.T) {
			x := reconciled(t, "s.txt")
			x.h.CI.Absent(x.q)
			x.h.Reconcile()
			x.h.Pass()
			x.w.require(t, "no record", create(x.p, "failure", notJudged), create(x.q, "failure", notJudgedChecks(x.q)))
		})
		t.Run("a record that cannot be read beside a clean answer", func(t *testing.T) {
			x := reconciled(t, "other.txt")
			x.h.CI.Refuse(x.q)
			x.h.Reconcile()
			x.h.Pass()
			x.w.require(t, "no conflict", create(x.p, "success", freeTitle(1)), create(x.q, "failure", notJudgedChecks(x.q)))
		})
	})
}

// gaveWayPrefix is the title prefix of a head the window gives way on: a success the merger may
// enter on (prompts/roles/merger.md, step 1), so the test holds it to its spelling.
const gaveWayPrefix = "Could not judge, holds nothing: "

// The window gives way when the last completed repository read's start time is over 15 minutes
// old (GitHubReadBound). Before any complete read, it uses persistent merge_window_passes.watched_at,
// set by the first evaluator pass (pre-existing rows use the migration's time).
// Partial reads do not renew the time. Each head it would hold gets a success whose title and
// line say it could not judge and why. No hold applies meanwhile, a queued pull request's included,
// nor the hold of a conflicting merge-queue entry of lower rank, which holds by its queue place
// alone. A queued pull request stays queued and a merge group lands. After a fresh complete read,
// every head is judged again: the head the higher pull request holds is held again, and the
// queued one is still queued. A single pull request whose rank cannot be read while the rest
// of the repository is read still gets no new success.
//
// Negative controls each fail a row. One fails the heads after the bound.
// Another keeps the hold during the read gap.
// The third still gives way after a fresh complete read, freeing the head the higher pull request holds.
// The fourth judges the queue entry's hold before the give-way, and holds the head in the gap.
func TestWindowGivesWayWhenItCannotRead(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	stale, fresh, read := now.Add(-16*time.Minute), now.Add(-time.Minute), now.Add(-time.Hour)
	const why = "GitHub not read since 2026-11-29T11:44:00Z"
	conflicting := conflictEdges(headOf(1), headOf(2))
	// P is #1, ACME-2 at P2, and Q #2, ACME-1 at P1: their changes conflict, and Q is ready.
	p, q, queuedQ := linked(1, "ACME-2", &read), linked(2, "ACME-1", &read), linked(2, "ACME-1", &read, queued)
	evaluate := func(s mergewindow.Snapshot) []mergewindow.HeadVerdict {
		return mergewindow.Evaluate(s, answer(s, conflicting...)).Heads
	}
	requireGaveWay := func(t *testing.T, verdicts []mergewindow.HeadVerdict, n int, why string) {
		t.Helper()
		head, v := verdictOf(t, verdicts, n)
		if head.Conclusion != "success" || head.Title != gaveWayPrefix+why || v.Kind == mergewindow.Held || v.Kind == mergewindow.NotJudged || len(v.Holders) != 0 ||
			!strings.Contains(v.Line, "could not judge") || !strings.Contains(v.Line, why) {
			t.Fatalf("#%d = kind %d held by %v, head %s %q, line %q; want a success whose title and line say it could not judge, and why: %s",
				n, v.Kind, holders(v), head.Conclusion, head.Title, v.Line, why)
		}
	}
	t.Run("after 15 minutes with no read, the head it would hold gives way", func(t *testing.T) {
		verdicts := evaluate(snapshotOf(stale, now, p, q))
		requireGaveWay(t, verdicts, 1, why)
		requireGaveWay(t, verdicts, 2, why)
	})
	// A repository never read is counted from when the window began reading it: within the bound a
	// start of Dispatch posts no success on a head it would hold, and past it the window gives way.
	neverRead := func(watched time.Duration) mergewindow.Snapshot {
		s := snapshotOf(fresh, now, p, q)
		unread := mergewindow.BuildSnapshot(mergewindow.SnapshotInput{Repo: s.Repo, PullRequests: []mergewindow.SnapshotPullRequest{p, q},
			Issues: map[string]mergewindow.IssueFacts{"ACME-1": {Project: "ACME", Rank: "A", Priority: new(1)}, "ACME-2": {Project: "ACME", Rank: "B", Priority: new(2)}}}, now)
		return mergewindow.GiveWayUnreadSince(unread, now.Add(-watched), now)
	}
	t.Run("never read, under 15 minutes since the window began reading it: no give-way", func(t *testing.T) {
		requireKind(t, evaluate(neverRead(14*time.Minute)), 1, mergewindow.NotJudged, "Not judged: GitHub not read yet")
	})
	t.Run("never read, over 15 minutes since the window began reading it: the head it would hold gives way", func(t *testing.T) {
		requireGaveWay(t, evaluate(neverRead(16*time.Minute)), 1, why)
	})
	t.Run("never read, through the evaluator: no give-way until 15 minutes after its first pass", func(t *testing.T) {
		t.Parallel()
		requireDatabaseInCI(t)
		x := newPair(t)
		x.h.Approve(2, x.q)
		if _, err := x.h.Store.Pool.Exec(t.Context(), `delete from merge_window_repositories`); err != nil {
			t.Fatal(err)
		}
		watched := time.Now().UTC().Truncate(time.Second)
		x.h.Clock = clocktest.New(watched)
		x.h.Evaluator.Clock = x.h.Clock
		x.h.Pass()
		x.w.require(t, "the first pass of a repository never read", create(x.p, "failure", "Not judged: GitHub not read yet"), create(x.q, "failure", "Not judged: GitHub not read yet"))
		x.h.Clock.Advance(14 * time.Minute)
		x.h.Pass()
		x.w.require(t, "14 minutes later, still never read")
		x.h.Clock.Advance(2 * time.Minute)
		x.h.Pass()
		since := gaveWayPrefix + "GitHub not read since " + watched.UTC().Format(time.RFC3339)
		x.w.require(t, "16 minutes after the first pass, still never read", create(x.p, "success", since), create(x.q, "success", since))
	})
	// Two evaluator replicas over one database, the second starting 10 minutes after the first:
	// both count the 15 minutes from the one time stored at the first replica's first pass
	// (merge_window_passes.watched_at), so at the second's minute 6 they post one verdict between
	// them, and once past the bound their titles are equal, so neither makes a new run. Negative
	// control: a replica's own start time in memory makes the second post Not judged again over the
	// first's give-way, and then a title of its own.
	t.Run("never read, two replicas starting 10 minutes apart give way alike", func(t *testing.T) {
		t.Parallel()
		requireDatabaseInCI(t)
		x := newPair(t)
		x.h.Approve(2, x.q)
		if _, err := x.h.Store.Pool.Exec(t.Context(), `delete from merge_window_repositories`); err != nil {
			t.Fatal(err)
		}
		watched := time.Now().UTC().Truncate(time.Second)
		x.h.Clock = clocktest.New(watched)
		x.h.Evaluator.Clock = x.h.Clock
		first, second := x.h.Evaluator, replica(x.h.Evaluator)
		first.Pass(t.Context())
		x.w.require(t, "the first replica's first pass", create(x.p, "failure", "Not judged: GitHub not read yet"), create(x.q, "failure", "Not judged: GitHub not read yet"))
		x.h.Clock.Advance(10 * time.Minute)
		second.Pass(t.Context())
		x.w.require(t, "the second replica's first pass, 10 minutes later")
		x.h.Clock.Advance(6 * time.Minute)
		first.Pass(t.Context())
		second.Pass(t.Context())
		first.Pass(t.Context())
		since := gaveWayPrefix + "GitHub not read since " + watched.UTC().Format(time.RFC3339)
		x.w.require(t, "the second replica's minute 6, 16 minutes after the stored time", create(x.p, "success", since), create(x.q, "success", since))
		x.h.Clock.Advance(10 * time.Minute)
		second.Pass(t.Context())
		first.Pass(t.Context())
		x.w.require(t, "both replicas past 15 minutes from their own starts")
	})
	t.Run("no hold applies in the gap, a queued pull request's included, and a queued one stays queued", func(t *testing.T) {
		s := snapshotOf(stale, now, p, queuedQ)
		s.MergeGroups = []string{"group"}
		verdicts := evaluate(s)
		requireGaveWay(t, verdicts, 1, why)
		requireKind(t, verdicts, 2, mergewindow.Queued, queuedTitle(2))
		if group := verdicts[slices.IndexFunc(verdicts, func(v mergewindow.HeadVerdict) bool { return v.Head == "group" })]; group.Conclusion != "success" || group.Title != mergeGroupTitle {
			t.Fatalf("the merge group in the gap = %+v, want it to land", group)
		}
	})
	t.Run("when the reads come back, every head is judged again and no queued entry leaves", func(t *testing.T) {
		requireKind(t, evaluate(snapshotOf(fresh, now, p, q)), 1, mergewindow.Held, "Held by #2", 2)
		verdicts := evaluate(snapshotOf(fresh, now, p, queuedQ))
		requireKind(t, verdicts, 1, mergewindow.Held, "Held by #2", 2)
		requireKind(t, verdicts, 2, mergewindow.Queued, queuedTitle(2))
	})
	t.Run("a single pull request whose rank cannot be read gets no new success while the rest is read", func(t *testing.T) {
		requireKind(t, evaluate(snapshotOf(fresh, now, linked(1, "", nil), q)), 1, mergewindow.NotJudged, "Not judged: the Dispatch issue of #1")
	})
	t.Run("a head a conflicting queue entry of lower rank holds gives way in the gap", func(t *testing.T) {
		above, entry := linked(1, "ACME-1", &read), linked(2, "ACME-2", &read, queued)
		requireKind(t, evaluate(snapshotOf(fresh, now, above, entry)), 1, mergewindow.Held, "Held by #2", 2)
		verdicts := evaluate(snapshotOf(stale, now, above, entry))
		requireGaveWay(t, verdicts, 1, why)
		requireKind(t, verdicts, 2, mergewindow.Queued, queuedTitle(2))
	})
	// A pull request whose reviews were not read gives way past the bound like every other head;
	// within it, the same pull request is Not judged on its reviews. Negative control: judging its
	// unread reviews before the give-way leaves #2 Not judged on its reviews in the gap, and the row
	// fails.
	t.Run("a pull request whose reviews were not read gives way too", func(t *testing.T) {
		reviewsUnread := func(p *mergewindow.PullRequest) { p.Approvals, p.Unread = nil, []string{mergewindow.UnreadReviews} }
		unreadQ := linked(2, "ACME-1", &read, reviewsUnread)
		verdicts := evaluate(snapshotOf(stale, now, p, unreadQ))
		requireGaveWay(t, verdicts, 2, why)
		requireGaveWay(t, verdicts, 1, why)
		requireKind(t, evaluate(snapshotOf(fresh, now, p, unreadQ)), 2, mergewindow.NotJudged, "Not judged: the reviews of #2")
	})
}

// No event marks the moment a repository gives way, so the evaluator's pass is due then: a pass
// before that moment answers it as its next pass, the first moment past GitHubReadBound after the
// start of the last complete read or, before any complete read, after watched_at, whether the pass
// judged the repository or skipped its unchanged input; and the pass at that moment posts the
// give-way. A complete read before it wakes the evaluator itself (dispatch_merge_window).
// Negative control: answering PassInterval alone, the pass at minute 14 answers minute 19, four
// minutes after the window should have given way, and the first two rows fail; dropping a held
// repository's own wake once its judgement in the pass fails answers a later moment, and the third
// row fails.
func TestEvaluatorGivesWayAtTheBound(t *testing.T) {
	t.Parallel()
	requireDatabaseInCI(t)
	// requireNext fails the test unless step answered its next pass no later than bound.
	requireNext := func(t *testing.T, step string, next, bound time.Time) {
		t.Helper()
		if next.After(bound) {
			t.Fatalf("%s answers its next pass at %s, after %s, the first moment past GitHubReadBound",
				step, next.Format(time.RFC3339Nano), bound.Format(time.RFC3339Nano))
		}
	}
	t.Run("after the last complete read", func(t *testing.T) {
		t.Parallel()
		x := newPair(t)
		x.h.Approve(2, x.q)
		read := time.Now().UTC().Truncate(time.Second)
		if _, err := x.h.Store.Pool.Exec(t.Context(), `update merge_window_repositories set read_at = $1`, read); err != nil {
			t.Fatalf("set the start of the last complete read: %v", err)
		}
		x.h.Clock = clocktest.New(read.Add(14 * time.Minute))
		x.h.Evaluator.Clock = x.h.Clock
		bound := read.Add(mergewindow.GitHubReadBound + time.Nanosecond)
		next := x.h.Pass()
		x.w.require(t, "the pass 14 minutes after the read began", create(x.p, "failure", "Held by #2"), create(x.q, "success", freeTitle(2)))
		requireNext(t, "the pass 14 minutes after the read began", next, bound)
		x.h.Clock.Advance(30 * time.Second)
		next = x.h.Pass()
		x.w.require(t, "the pass of the unchanged input 30 seconds later")
		requireNext(t, "the pass of the unchanged input 30 seconds later", next, bound)
		x.h.Clock.Set(next)
		x.h.Pass()
		since := gaveWayPrefix + "GitHub not read since " + read.Format(time.RFC3339)
		x.w.require(t, "the pass at the moment the last one answered", create(x.p, "success", since), create(x.q, "success", since))
	})
	t.Run("before any complete read", func(t *testing.T) {
		t.Parallel()
		x := newPair(t)
		x.h.Approve(2, x.q)
		if _, err := x.h.Store.Pool.Exec(t.Context(), `delete from merge_window_repositories`); err != nil {
			t.Fatal(err)
		}
		watched := time.Now().UTC().Truncate(time.Second)
		x.h.Clock = clocktest.New(watched)
		x.h.Evaluator.Clock = x.h.Clock
		bound := watched.Add(mergewindow.GitHubReadBound + time.Nanosecond)
		x.h.Pass()
		x.w.require(t, "the first pass of a repository never read", create(x.p, "failure", "Not judged: GitHub not read yet"), create(x.q, "failure", "Not judged: GitHub not read yet"))
		x.h.Clock.Advance(14 * time.Minute)
		next := x.h.Pass()
		x.w.require(t, "the pass of the unchanged input 14 minutes later")
		requireNext(t, "the pass of the unchanged input 14 minutes later", next, bound)
		x.h.Clock.Set(next)
		x.h.Pass()
		since := gaveWayPrefix + "GitHub not read since " + watched.Format(time.RFC3339)
		x.w.require(t, "the pass at the moment the last one answered", create(x.p, "success", since), create(x.q, "success", since))
	})
	// o/r waits out its backoff and gives way two seconds after the pass that judges it with o/q,
	// in which its posted verdicts cannot be read: its judgement settles it into a backoff of ten
	// seconds, and o/q's success, held back, into one of five. That pass still answers the moment
	// o/r gives way, and the pass then posts the give-way.
	t.Run("a held repository whose judgement fails", func(t *testing.T) {
		t.Parallel()
		h := mergewindowtest.NewHarness(t, storetest.Open(t))
		start := time.Now().UTC().Truncate(time.Second)
		h.Clock = clocktest.New(start)
		h.Evaluator.Clock = h.Clock
		w := &writes{h: h}
		base := h.Origin.SHA("main")
		// o/r was last read whole 15 minutes less three seconds before the first pass, o/q then.
		read := start.Add(3*time.Second - mergewindow.GitHubReadBound)
		bound := read.Add(mergewindow.GitHubReadBound + time.Nanosecond)
		held, free := strings.Repeat("a", 40), strings.Repeat("b", 40)
		failed := func(p *mergewindow.PullRequest) { p.FailedChecks = []string{"ci-ok"} }
		// o/r's #1 names no issue a read decided, so it is Not judged until o/r gives way.
		prs := map[string][]mergewindow.SnapshotPullRequest{
			"o/r": {{PullRequest: pull(1, mergewindow.DeliveryRank{}, atHead(held), failed)}},
		}
		h.Evaluator.Repos = []string{"o/r", "o/q"}
		h.Evaluator.Load = func(_ context.Context, repo string, now time.Time) (mergewindow.Snapshot, error) {
			readAt := start
			if repo == "o/r" {
				readAt = read
			}
			return mergewindow.BuildSnapshot(mergewindow.SnapshotInput{Repo: repo, ReadAt: &readAt, DefaultBranch: "main", BaseSHA: base,
				RequiredChecks: []string{"ci-ok"}, PullRequests: prs[repo]}, now), nil
		}
		h.GitHub.RefuseWrites(http.MethodPost, http.StatusBadGateway, 1)
		h.Pass()
		w.require(t, "the pass whose post of o/r's failure GitHub answered 502")
		prs["o/q"] = []mergewindow.SnapshotPullRequest{{PullRequest: pull(1, mergewindow.DeliveryRank{}, atHead(free), failed), CheckedAt: &start}}
		release := refuseVerdictReads(t, h, "o/r")
		h.Clock.Advance(time.Second)
		next := h.Pass()
		step := fmt.Sprintf("the pass at %s, which could not read the held o/r's posted verdicts", h.Clock.Now().Format(time.RFC3339Nano))
		w.require(t, step)
		requireNext(t, step, next, bound)
		release()
		h.Clock.Set(next)
		h.Pass()
		w.require(t, "the pass at the moment the last one answered",
			create(held, "success", gaveWayPrefix+"GitHub not read since "+read.Format(time.RFC3339)), create(free, "success", freeTitle(1)))
	})
}

func TestStatusNamesItsHolderAndItsPullRequest(t *testing.T) {
	t.Parallel()
	const shared = "shared"
	t.Run("two pull requests at one head, neither ready, one held", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M"), atHead(shared), approvedEarlier), pull(2, issueRank(0, "ACME", "M"), atHead(shared), approvedEarlier), pull(3, issueRank(1, "ACME", "A")))
		verdicts := mergewindow.Evaluate(s, answer(s, conflictEdges(shared, headOf(3))...)).Heads
		requireKind(t, verdicts, 1, mergewindow.Held, "Held by #3", 3)
		requireKind(t, verdicts, 2, mergewindow.Free, "Held by #3")
		head, _ := verdictOf(t, verdicts, 1)
		if len(head.PullRequests) != 2 || !strings.Contains(head.Summary, "#1 (") || !strings.Contains(head.Summary, "#2 (") || !strings.Contains(head.Summary, "#3 (") {
			t.Fatalf("the shared head's summary = %q; want a line for #1 and #2, naming #3", head.Summary)
		}
	})
	t.Run("two holders", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M")), pull(2, issueRank(1, "ACME", "A")), pull(3, issueRank(0, "OTHER", "A")))
		verdicts := mergewindow.Evaluate(s, answer(s, edge{headOf(1), headOf(2)}, edge{headOf(1), headOf(3)})).Heads
		requireKind(t, verdicts, 1, mergewindow.Held, "Held by #2, #3", 2, 3)
	})
	t.Run("an unqueued alias cannot fail a queued request's shared check", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M"), atHead(shared), queued), pull(2, issueRank(1, "ACME", "M"), atHead(shared)), pull(3, issueRank(0, "ACME", "A")))
		verdicts := mergewindow.Evaluate(s, answer(s, edge{shared, headOf(3)})).Heads
		head, queued := verdictOf(t, verdicts, 1)
		_, alias := verdictOf(t, verdicts, 2)
		if head.Conclusion != "success" || head.Title != queuedTitle(1) || queued.Kind != mergewindow.Queued {
			t.Fatalf("the shared check is %s %q with #1 verdict %d; want queued success", head.Conclusion, head.Title, queued.Kind)
		}
		if alias.Kind != mergewindow.Held || !slices.Equal(holders(alias), []int{3}) {
			t.Fatalf("#2 has verdict %d with holders %v; want Held by #3", alias.Kind, holders(alias))
		}
		if !strings.Contains(head.Summary, "cannot hold #2 while #1 is queued") {
			t.Fatalf("the summary does not disclose the limit of the shared check: %s", head.Summary)
		}
		head, alias = verdictOf(t, mergewindow.Evaluate(s, nil).Heads, 2)
		if head.Conclusion != "success" || alias.Kind != mergewindow.NotJudged || !strings.Contains(alias.Line, "cannot hold #2 while #1 is queued") {
			t.Fatalf("an unread conflict during the queued stay gave %s, verdict %d and line %q; want success with the alias still Not judged", head.Conclusion, alias.Kind, alias.Line)
		}
		s.PullRequests[0].Queued = false
		requireKind(t, mergewindow.Evaluate(s, answer(s, edge{shared, headOf(3)})).Heads, 2, mergewindow.Held, "Held by #3", 3)
	})
	// A deadlock case: ready #2 ranks highest and shares its head with ready #4; #3 ranks between
	// them and the head would add a conflict to it. Judged at #4's rank the head would be held by
	// #3, which #2 holds, and nothing would ever merge.
	t.Run("a shared head is judged at its top ready pull request's rank", func(t *testing.T) {
		s := window(pull(2, issueRank(0, "ACME", "A"), atHead(shared)), pull(3, issueRank(1, "ACME", "A")), pull(4, issueRank(2, "ACME", "A"), atHead(shared)))
		verdicts := mergewindow.Evaluate(s, answer(s, edge{shared, headOf(3)}, edge{headOf(3), shared})).Heads
		requireKind(t, verdicts, 2, mergewindow.Free, freeTitle(2))
		requireKind(t, verdicts, 4, mergewindow.Free, "")
		requireKind(t, verdicts, 3, mergewindow.Held, "Held by #2", 2)
	})
	// A layer at a shared head takes the rank of the ready layer above it that needs it, and the
	// head is judged at that rank: #4 ranks above the layer #3 by their own ranks, but not above
	// the P0 #3 takes from #2. So #5, a P1 that conflicts with the head both ways, cannot hold the
	// head, and #3 holds #5 at that P0.
	t.Run("a layer at a shared head is judged at the rank it takes", func(t *testing.T) {
		s := window(pull(2, issueRank(0, "ACME", "A"), layerOf(7, "b3")), pull(3, issueRank(3, "ACME", "A"), atHead(shared), layerOf(7, "main")),
			pull(4, issueRank(2, "ACME", "A"), atHead(shared)), pull(5, issueRank(1, "ACME", "A")))
		verdicts := mergewindow.Evaluate(s, answer(s, conflictEdges(shared, headOf(5))...)).Heads
		requireKind(t, verdicts, 3, mergewindow.Free, freeTitle(3))
		requireKind(t, verdicts, 4, mergewindow.Free, freeTitle(3))
		requireKind(t, verdicts, 5, mergewindow.Held, "Held by #3", 3)
	})
	t.Run("a summary past its bound", func(t *testing.T) {
		var prs []mergewindow.PullRequest
		for n := 1; n <= 1500; n++ {
			prs = append(prs, pull(n, noIssue, atHead(shared)))
		}
		s := window(prs...)
		head, _ := verdictOf(t, mergewindow.Evaluate(s, answer(s)).Heads, 1)
		if lines := strings.Count(head.Summary, "\n\n") + 1; len(head.Summary) > mergewindow.MaxSummaryBytes || lines >= len(prs) || lines < 2 {
			t.Fatalf("the summary of 1500 pull requests at one head is %d bytes in %d lines; want at most %d bytes, and fewer lines than pull requests",
				len(head.Summary), lines, mergewindow.MaxSummaryBytes)
		}
	})
	t.Run("tied tops: held only when every top is held", func(t *testing.T) {
		tops := []mergewindow.PullRequest{pull(1, issueRank(1, "ACME", "M"), atHead(shared)), pull(2, issueRank(1, "OTHER", "M"), atHead(shared))}
		s := window(append(tops, pull(3, issueRank(1, "ACME", "A")))...)
		verdicts := mergewindow.Evaluate(s, answer(s, edge{shared, headOf(3)})).Heads
		requireKind(t, verdicts, 1, mergewindow.Free, freeTitle(1))
		requireKind(t, verdicts, 2, mergewindow.Free, "")
		s = window(append(tops, pull(3, issueRank(0, "ACME", "A")))...)
		verdicts = mergewindow.Evaluate(s, answer(s, edge{shared, headOf(3)})).Heads
		requireKind(t, verdicts, 1, mergewindow.Held, "Held by #3", 3)
		requireKind(t, verdicts, 2, mergewindow.Held, "Held by #3", 3)
	})
}

func TestStaleApprovalStillGetsAVerdict(t *testing.T) {
	t.Parallel()
	s := window(pull(1, issueRank(2, "ACME", "M"), approvedEarlier), pull(2, issueRank(1, "ACME", "A")), pull(3, issueRank(3, "ACME", "A")))
	verdicts := mergewindow.Evaluate(s, answer(s, append(conflictEdges(headOf(1), headOf(2)), conflictEdges(headOf(1), headOf(3))...)...)).Heads
	requireKind(t, verdicts, 1, mergewindow.Held, "Held by #2", 2)
	requireKind(t, verdicts, 3, mergewindow.Free, freeTitle(3))
}

// A pull request whose reviews were not read may hold an approval no read has returned yet, as
// when a writer's later review event overwrote the approval a writers-only read returned: it gets
// a verdict, Not judged, so the head it shares with #2 posts no success on #2's verdict alone.
// Negative control: a subject rule that asks for an approval read gives #1 no verdict, and the
// shared head succeeds on #2.
func TestAPullRequestWhoseReviewsAreUnreadIsNotJudged(t *testing.T) {
	t.Parallel()
	reviewsUnread := func(p *mergewindow.PullRequest) { p.Approvals, p.Unread = nil, []string{mergewindow.UnreadReviews} }
	s := window(pull(1, issueRank(1, "ACME", "A"), reviewsUnread), pull(2, issueRank(2, "ACME", "A"), atHead(headOf(1))))
	verdicts := mergewindow.Evaluate(s, answer(s)).Heads
	requireKind(t, verdicts, 1, mergewindow.NotJudged, "")
	requireKind(t, verdicts, 2, mergewindow.Free, "")
}

func TestMergeGroupNeedsNoRead(t *testing.T) {
	t.Parallel()
	t.Run("the verdict", func(t *testing.T) {
		s := window(pull(1, issueRank(2, "ACME", "M")), pull(2, issueRank(1, "ACME", "A")))
		s.Unread, s.MergeGroups = "GitHub not read since 2026-11-29T09:00:00Z", []string{"group"}
		for _, h := range mergewindow.Evaluate(s, nil).Heads {
			if h.Head != "group" {
				continue
			}
			if h.Conclusion != "success" || h.Title != mergeGroupTitle {
				t.Fatalf("the merge group's verdict = %+v, want success", h)
			}
			return
		}
		t.Fatal("the merge group got no verdict")
	})
	// The evaluator posts a merge group's success with GitHub unread for 16 minutes and no
	// conflict worker at all, and the pull request that would need both gets the window's give-way.
	t.Run("through the evaluator", func(t *testing.T) {
		x := newPair(t)
		x.h.Approve(2, x.q)
		x.h.Evaluator.Worker = nil
		if _, err := x.h.Store.Pool.Exec(t.Context(), `update merge_window_repositories set read_at = now() - interval '16 minutes'`); err != nil {
			t.Fatal(err)
		}
		group := x.h.Commit(x.base, "a merge group", map[string]string{"g.txt": "g\n"})
		x.h.MergeGroup(group)
		x.h.Pass()
		runs := map[string]mergewindowtest.PostedCheckRun{}
		for _, p := range x.w.since() {
			runs[p.Head] = p
		}
		if g := runs[group]; g.Conclusion != "success" || g.Title != mergeGroupTitle {
			t.Fatalf("the merge group's run = %+v, want success", g)
		}
		if p := runs[x.p]; p.Conclusion != "success" || !strings.HasPrefix(p.Title, gaveWayPrefix+"GitHub not read since ") {
			t.Fatalf("P's run = %+v, want the window's give-way, GitHub not read", p)
		}
	})
}
