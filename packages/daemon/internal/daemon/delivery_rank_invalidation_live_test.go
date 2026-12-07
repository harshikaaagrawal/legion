//go:build e2e

package daemon

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

func (p *deliveryRankProof) linkDuringRead() {
	board := p.board()
	a, b := board.project("A", rankPriority, 1), board.project("B", rankPriority, 1)
	proxy := newRankProxy(p.t, board.server.base, nil)
	a.cfg.DispatchURL = proxy.url
	a.boot()
	b.boot()
	holder := a.putHolder("Occupied slot")
	n1, n2 := a.file("Earlier board place", 2, nil), a.file("Later board place", 2, nil)
	x := b.file("Initially unrelated P1 lender", 1, nil)
	a.todo(n1, n2)
	a.line(rankPriority, n1, n2)

	held := proxy.hold(p.t)
	a.before(n1.Key, holder.Key) // Trigger a read without changing the order or the line's keys.
	stale := p.rankDecision(p.snapshot(held, n1.Key, n2.Key))
	if _, found := stale.ReadSet.Issues[x.Key]; found {
		p.t.Fatalf("held answer already names the lender %s", x.Key)
	}
	updated := b.patch(x.Key, asPerson, map[string]any{"blocked_by": []string{n2.Key}})
	event := b.newestEvent(x.Key, "issue.updated", func(e scratchEvent) bool { return e.Seq == updated.LastSeq })
	var payload struct {
		Blockers []string `json:"blocked_by"`
	}
	if err := json.Unmarshal(event.Payload, &payload); err != nil || !slices.Equal(payload.Blockers, []string{n2.Key}) {
		p.t.Fatalf("Dispatch link event: %s, %v; want %s blocked by %s", event.Payload, err, x.Key, n2.Key)
	}
	// ForeignIssue has no issue row in A. The mark commits with the rank input fact.
	id := fmt.Sprintf("rank:%s:%s", a.cfg.Project, event.factID())
	testwait.WithinPolling(p.t, 10*time.Second, 50*time.Millisecond, "A to commit "+id, func() bool {
		applied, err := intake.Applied(p.t.Context(), a.pool, "dispatch", []string{id})
		if err != nil {
			p.t.Fatal(err)
		}
		return applied[id]
	})
	p.note("A committed %s at issue sequence %d before release: %s now waits on %s", id, event.Seq, x.Key, n2.Key)
	held.open()

	after := a.wait("a current answer after release of the pre-link read", func(s api.State) bool {
		rank := s.Admission.Rank
		return rank != nil && rank.Unread == nil && rank.ReadAt != nil && !rank.ReadAt.Before(stale.ReadAt)
	})
	if !slices.Equal(holders(after), []string{holder.Key}) {
		p.t.Fatalf("A freed a slot before its post-release decision: %v", holders(after))
	}
	readAt := *after.Admission.Rank.ReadAt
	if readAt.After(stale.ReadAt) {
		rank := p.rankFromCLI(a)
		line := after.Issues[n2.Key].WaitingLine
		reread := p.rankAt(proxy, readAt)
		if rank.Setting != record.PriorityFirst || rank.ReadAt == nil || !rank.ReadAt.Equal(readAt) || rank.Unread != nil ||
			!slices.Equal(rank.Order, []string{n2.Key, n1.Key}) ||
			line == nil || line.Priority == nil || record.Priority(*line.Priority) != record.P1 ||
			reread.ReadSet.Issues[x.Key] < event.Seq {
			p.t.Fatalf("reread did not put N2 first in P1 by X's rank: CLI %+v, line %+v, read set %+v", rank, line, reread.ReadSet)
		}
		p.note("legion state shows N2 first in P1 at %s; Dispatch read X at sequence %d", readAt, reread.ReadSet.Issues[x.Key])
	}
	// Even if the stale answer was accepted, free the slot to see which issue starts.
	a.free(holder, "backlog")
	winner := a.wait("a candidate to take the freed slot", func(s api.State) bool {
		active := holders(s)
		return slices.Equal(active, []string{n1.Key}) || slices.Equal(active, []string{n2.Key})
	})
	if slices.Contains(holders(winner), n1.Key) {
		awaitDispatchStatus(p.t, a.baseURL, n1.Key, "in_progress")
		p.t.Fatalf("N1 takes the freed slot: %s", n1.Key)
	}
	if !readAt.After(stale.ReadAt) {
		p.t.Fatalf("the held pre-link answer was accepted at %s", readAt)
	}
	awaitDispatchStatus(p.t, a.baseURL, n2.Key, "in_progress")
	p.note("N2 takes the freed slot; Dispatch shows %s in_progress", n2.Key)
}

func (p *deliveryRankProof) holderDuringRead() {
	board := p.board()
	a := board.project("A", rankBoard, 1)
	proxy := newRankProxy(p.t, board.server.base, nil)
	a.cfg.DispatchURL = proxy.url
	a.boot()
	g := a.putHolder("G: only slot holder")
	n1 := a.file("N1: first issue waiting for a slot", 2, nil)
	a.before(n1.Key, g.Key)
	a.todo(n1)
	a.line(rankBoard, n1)
	p.checkHolderSlots(a, n1.Key, 1, g.Key)

	held := proxy.hold(p.t)
	// Trigger a read without changing who waits or the order by board rank.
	a.patch(n1.Key, asPerson, map[string]any{"priority": 1})
	stale := p.rankDecision(p.snapshot(held, n1.Key))
	if stale.First != n1.Key || !belowFirst(stale, g.Key) {
		p.t.Fatalf("held answer names first %q and holders %+v, want %s first and %s below it", stale.First, stale.Holders, n1.Key, g.Key)
	}
	moved := a.before(g.Key, n1.Key)
	a.waitIssueApplied(moved)
	p.note("A committed the move of %s above %s at sequence %d before releasing the answer", g.Key, n1.Key, moved.LastSeq)
	held.open()

	// Inspect the first current answer: the held answer itself must not pass this check.
	after := a.wait("a current answer after release of the pre-move read", func(s api.State) bool {
		return rankCurrent(s, rankBoard, n1.Key) && !s.Admission.Rank.ReadAt.Before(stale.ReadAt)
	})
	readAt := *after.Admission.Rank.ReadAt
	slots := after.Admission.Slots
	if want := (record.BelowFirstWaiting{First: n1.Key}); slots == nil || slots.BelowFirstWaiting == nil || *slots.BelowFirstWaiting != want {
		p.t.Fatalf("slots at %s after releasing the held answer at %s: %+v, want %+v", readAt, stale.ReadAt, slots, want)
	}
	if !readAt.After(stale.ReadAt) {
		p.t.Fatalf("A accepted the held answer at %s instead of reading again", readAt)
	}
	reread := p.rankAt(proxy, readAt)
	if seq := reread.ReadSet.Issues[g.Key]; seq < moved.LastSeq {
		p.t.Fatalf("Dispatch reread %s at sequence %d, before the move at %d", g.Key, seq, moved.LastSeq)
	}
	p.note("A read again at %s after discarding the answer at %s", readAt, stale.ReadAt)
	p.checkHolderSlots(a, n1.Key, 0, g.Key)
}

// waitingDuringRead is c-unread's waiting step: a prerequisite finishes while the answer read for
// the issues that waited for a slot before is held, so one more issue waits for a slot. The daemon
// must discard that answer and read again before the slots line names the new first waiter. A
// second hold keeps the reread back, so the state shows why the held answer was discarded.
func (p *deliveryRankProof) waitingDuringRead() {
	board := p.board()
	a := board.project("A", rankBoard, 1)
	proxy := newRankProxy(p.t, board.server.base, nil)
	a.cfg.DispatchURL = proxy.url
	a.boot()
	g := a.putHolder("G: sole slot occupant")
	prereq := a.file("P: backlog prerequisite", 2, nil)
	a.setStatus(prereq.Key, "backlog")
	n1 := a.file("N1: start blocked by P", 2, map[string]any{"blocked_by": []string{prereq.Key}})
	n2 := a.file("N2: first start waiting for a slot", 2, nil)
	a.before(n2.Key, g.Key)
	a.before(n1.Key, n2.Key)
	a.todo(n1, n2)
	a.line(rankBoard, n1, n2)
	before := p.checkHolderSlots(a, n2.Key, 1, g.Key)
	if !slices.Equal(blockedBy(before, n1.Key), []string{prereq.Key}) {
		p.t.Fatalf("N1 (%s) does not wait on P (%s): %v", n1.Key, prereq.Key, before.Admission.Blocked)
	}

	held := proxy.hold(p.t)
	// Trigger a read without changing who waits or the order by board rank.
	a.patch(n2.Key, asPerson, map[string]any{"priority": 1})
	stale := p.rankDecision(p.snapshot(held, n1.Key, n2.Key))
	if stale.First != n2.Key || !belowFirst(stale, g.Key) {
		p.t.Fatalf("held answer names first %q and holders %+v, want %s first and %s below it", stale.First, stale.Holders, n2.Key, g.Key)
	}
	done := a.setStatus(prereq.Key, "done")
	a.waitIssueApplied(done)
	during := a.wait("N1 waiting for a slot while the answer is held", func(s api.State) bool {
		return blockedBy(s, n1.Key) == nil && slices.Contains(s.Admission.Waiting, n1.Key) &&
			s.Admission.Rank != nil && s.Admission.Rank.Unread != nil
	})
	heldReason := during.Admission.Rank.Unread.Reason
	if heldReason == record.RankReasonWaitingChanged {
		p.t.Fatalf("the rank state reads %q before the held answer is released", heldReason)
	}
	p.note("A committed %s done at sequence %d before releasing the answer; rank unread while held: %q", prereq.Key, done.LastSeq, heldReason)
	next := proxy.hold(p.t)
	held.open()

	outcome := a.wait("A to take or discard the held answer", func(s api.State) bool {
		rank := s.Admission.Rank
		return rank != nil && (rank.Unread == nil && rank.ReadAt != nil && !rank.ReadAt.Before(stale.ReadAt) ||
			rank.Unread != nil && rank.Unread.Reason != heldReason)
	})
	if rank := outcome.Admission.Rank; rank.Unread == nil {
		slots := outcome.Admission.Slots
		if slots == nil {
			p.t.Fatalf("A took the answer read at %s, before %s finished, and serves no slots reading", stale.ReadAt, prereq.Key)
		}
		p.t.Fatalf("A took the answer read at %s, before %s finished: slots line %q, belowFirstWaiting %+v",
			stale.ReadAt, prereq.Key, slots.Line, slots.BelowFirstWaiting)
	} else if rank.Unread.Reason != record.RankReasonWaitingChanged {
		p.t.Fatalf("A discarded the held answer with %q, want %q", rank.Unread.Reason, record.RankReasonWaitingChanged)
	}
	reread := p.rankDecision(p.snapshot(next, n1.Key, n2.Key))
	if reread.First != n1.Key || !belowFirst(reread, g.Key) || !reread.ReadAt.After(stale.ReadAt) {
		p.t.Fatalf("reread at %s names first %q and holders %+v, want %s first and %s below it", reread.ReadAt, reread.First, reread.Holders, n1.Key, g.Key)
	}
	p.note("A discarded the answer read at %s (%q) and read again at %s", stale.ReadAt, record.RankReasonWaitingChanged, reread.ReadAt)
	next.open()

	a.wait("a current answer after the discard", func(s api.State) bool {
		return rankCurrent(s, rankBoard, n1.Key, n2.Key) && s.Admission.Rank.ReadAt.After(stale.ReadAt)
	})
	if rank := p.rankFromCLI(a); rank.Unread != nil || rank.ReadAt == nil || !rank.ReadAt.After(stale.ReadAt) {
		p.t.Fatalf("legion state's rank after the reread: %+v, want no unread reason and a readAt after %s", rank, stale.ReadAt)
	}
	p.checkHolderSlots(a, n1.Key, 1, g.Key)
}

func (p *deliveryRankProof) scopeExpiry() {
	board, credential := p.scopedRankBoard()
	a, b := board.project("A", rankPriority, 1), board.project("B", rankPriority, 1)
	private := board.project("P", rankPriority, 1)
	d, e := a.file("Borrowing start", 2, nil), a.file("Independent start", 2, nil)
	a.before(e.Key, d.Key)
	private.file("Private P1 lender", 1, map[string]any{"blocked_by": []string{d.Key}})
	if _, err := board.pool.Exec(p.t.Context(), `update projects set visibility='private' where key=$1`, private.cfg.Project); err != nil {
		p.t.Fatal(err)
	}
	token, sign := credential(a.cfg.Project)
	aProxy := newRankProxy(p.t, a.baseURL, func(req *http.Request) {
		if req.Header.Get("Authorization") == "Bearer "+token {
			sign(req)
		}
	})
	a.cfg.DispatchTokenFile = writeSecret(p.t, "scoped-token", token)
	a.cfg.DispatchURL = aProxy.url
	var bReads atomic.Int64
	bProxy := newRankProxy(p.t, b.baseURL, func(req *http.Request) {
		if rankRequest(req) {
			bReads.Add(1)
		}
	})
	b.cfg.DispatchURL = bProxy.url
	b.boot()
	b.putHolder("Visible line occupant")
	visible := b.file("Visible waiting start", 2, nil)
	b.todo(visible)
	visibleAt := *b.line(rankPriority, visible).Admission.Rank.ReadAt
	if p.rankAt(bProxy, visibleAt).HiddenInputs {
		p.t.Fatal("B's comparison decision has hidden inputs")
	}
	baseline := bReads.Load()

	a.boot()
	a.putHolder("Hidden line occupant")
	a.todo(d, e)
	initial := p.rankAt(aProxy, *a.line(rankPriority, d, e).Admission.Rank.ReadAt)
	if !initial.HiddenInputs {
		p.t.Fatal("A's initial decision does not set hidden_inputs")
	}
	p.note("A read hidden inputs at %s; B read only visible inputs at %s (%d requests)", initial.ReadAt, visibleAt, baseline)

	const earliest, latest = 55 * time.Second, 75 * time.Second
	var next record.RankDecision
	checked := 0
	if !testwait.Holds(time.Until(initial.ReadAt.Add(latest)), 100*time.Millisecond, func() bool {
		if got := bReads.Load(); got != baseline {
			p.t.Fatalf("the no-hidden decision was read again: B had %d rank requests, now %d", baseline, got)
		}
		exchanges := aProxy.exchanges()
		for _, exchange := range exchanges[checked:] {
			read := p.rankDecision(exchange)
			if read.ReadAt.After(initial.ReadAt) {
				next = read
				return true
			}
		}
		checked = len(exchanges)
		return false
	}) {
		p.t.Fatalf("no read follows within 75 s of A's decision with hidden inputs at %s", initial.ReadAt)
	}
	refreshed := next.ReadAt
	if delay := refreshed.Sub(initial.ReadAt); delay < earliest || delay > latest {
		p.t.Fatalf("A read again after %s, want 55–75 s", delay)
	}
	if !next.HiddenInputs || !maps.Equal(initial.ReadSet.Issues, next.ReadSet.Issues) || !maps.Equal(initial.ReadSet.Projects, next.ReadSet.Projects) {
		p.t.Fatalf("A's rank inputs changed between the two reads: before %+v, after %+v", initial.ReadSet, next.ReadSet)
	}
	a.wait("A to apply the expiry reread", func(s api.State) bool {
		return rankCurrent(s, rankPriority, d.Key, e.Key) && s.Admission.Rank.ReadAt.Equal(refreshed)
	})
	rank := p.rankFromCLI(a)
	if rank.ReadAt == nil || !rank.ReadAt.Equal(refreshed) || rank.Unread != nil {
		p.t.Fatalf("legion state does not show A's later readAt %s: %+v", refreshed, rank)
	}
	if got := bReads.Load(); got != baseline {
		p.t.Fatalf("the no-hidden decision was read again: B had %d rank requests, now %d", baseline, got)
	}
	p.note("legion state shows A's later readAt %s (%s after the previous read); B's proxy still counts %d reads", refreshed, refreshed.Sub(initial.ReadAt), baseline)
}

func (p *deliveryRankProof) rankDecision(exchange rankExchange) record.RankDecision {
	p.t.Helper()
	var decision record.RankDecision
	if err := json.Unmarshal(exchange.body, &decision); err != nil || exchange.status != http.StatusOK || decision.ReadAt.IsZero() || decision.Setting == "" {
		p.t.Fatalf("expected a Dispatch decision: HTTP %d %s (%v)", exchange.status, exchange.body, err)
	}
	return decision
}

func (p *deliveryRankProof) rankAt(proxy *rankProxy, at time.Time) record.RankDecision {
	p.t.Helper()
	for _, exchange := range proxy.exchanges() {
		decision := p.rankDecision(exchange)
		if decision.ReadAt.Equal(at) {
			return decision
		}
	}
	p.t.Fatalf("proxy has no Dispatch decision at %s", at)
	return record.RankDecision{}
}

func (p *deliveryRankProof) rankFromCLI(project *rankProject) record.AdmissionRank {
	p.t.Helper()
	var rank record.AdmissionRank
	if err := json.Unmarshal(p.cliRank(project), &rank); err != nil {
		p.t.Fatalf("read legion state's rank: %v", err)
	}
	return rank
}
