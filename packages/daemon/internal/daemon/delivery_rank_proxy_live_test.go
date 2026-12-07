//go:build e2e

package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

type rankExchange struct {
	status int
	body   []byte
}

type rankGate struct {
	arrived chan rankExchange
	release chan struct{}
	once    sync.Once
}

func (g *rankGate) open() { g.once.Do(func() { close(g.release) }) }

// rankProxy forwards Dispatch calls unchanged, except for a one-shot answer hold or an explicit
// refusal of the rank route. A held answer already contains the server's snapshot.
type rankProxy struct {
	url    string
	mu     sync.Mutex
	next   *rankGate
	refuse bool
	rank   []rankExchange
}

func newRankProxy(t *testing.T, base string, decorate func(*http.Request)) *rankProxy {
	upstream, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	p := &rankProxy{}
	proxy := &httputil.ReverseProxy{Rewrite: func(req *httputil.ProxyRequest) {
		req.SetURL(upstream)
		if decorate != nil {
			decorate(req.Out)
		}
	}}
	proxy.ModifyResponse = func(resp *http.Response) error {
		if !rankRequest(resp.Request) {
			return nil
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			return err
		}
		answer := rankExchange{resp.StatusCode, body}
		p.mu.Lock()
		gate := p.next
		p.next = nil
		p.mu.Unlock()
		if gate != nil {
			gate.arrived <- answer
			select {
			case <-gate.release:
			case <-resp.Request.Context().Done():
				return resp.Request.Context().Err()
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
		p.mu.Lock()
		p.rank = append(p.rank, answer)
		p.mu.Unlock()
		return nil
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		refused := p.refuse && rankRequest(r)
		if refused {
			p.rank = append(p.rank, rankExchange{http.StatusServiceUnavailable, []byte(rankFixtureRefusal)})
		}
		p.mu.Unlock()
		if refused {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, rankFixtureRefusal)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	p.url = server.URL
	t.Cleanup(server.Close)
	return p
}

const rankFixtureRefusal = `{"code":"RANK_FIXTURE","error":"proof refuses this decision"}`

func rankRequest(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/v1/projects/") && strings.HasSuffix(r.URL.Path, "/delivery-rank")
}

func (p *rankProxy) exchanges() []rankExchange {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.rank)
}

func (p *rankProxy) refusing(value bool) { p.mu.Lock(); defer p.mu.Unlock(); p.refuse = value }

func (p *rankProxy) hold(t *testing.T) *rankGate {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.next != nil {
		t.Fatal("a rank answer hold is already armed")
	}
	g := &rankGate{arrived: make(chan rankExchange, 1), release: make(chan struct{})}
	p.next = g
	t.Cleanup(g.open)
	return g
}

func (p *deliveryRankProof) snapshot(g *rankGate, expected ...string) rankExchange {
	p.t.Helper()
	var answer rankExchange
	select {
	case answer = <-g.arrived:
	case <-time.After(testwait.Bounded(p.t, 15*time.Second, 5*time.Second)):
		p.t.Fatal("no Dispatch rank answer reached the proxy's hold")
	}
	p.note("proxy holds Dispatch's completed HTTP %d rank answer: %s", answer.status, answer.body)
	if answer.status != http.StatusOK {
		p.t.Fatalf("held rank reply: HTTP %d %s", answer.status, answer.body)
	}
	var wire struct {
		Bands []struct {
			Starting []string `json:"starting"`
			Returned []string `json:"returned"`
		} `json:"bands"`
	}
	if err := json.Unmarshal(answer.body, &wire); err != nil {
		p.t.Fatal(err)
	}
	var actual []string
	for _, band := range wire.Bands {
		actual = append(actual, band.Returned...)
		actual = append(actual, band.Starting...)
	}
	if !slices.Equal(expected, actual) {
		p.t.Fatalf("held snapshot order %v, want %v", actual, expected)
	}
	return answer
}

func (r *rankProject) putGates(steps ...string) {
	dispatchCallAs(r.t, r.baseURL, http.MethodPut, "/api/v1/projects/"+r.cfg.Project+"/gated-steps", map[string]any{"steps": append([]string{}, steps...)}, nil, asPerson)
	r.board.note("PUT gated-steps for %s: %v", r.cfg.Project, steps)
}

func (p *deliveryRankProof) ownEvent() {
	board := p.board()
	a, b := board.project("A", rankPriority, 1), board.project("B", rankPriority, 1)
	a.boot()
	b.boot()
	ha, hb := a.putHolder("Alpha occupant"), b.putHolder("Beta occupant")
	n1, n2 := a.file("First Alpha place", 2, nil), a.file("First Alpha priority", 1, nil)
	m1, m2 := b.file("First Beta place", 2, nil), b.file("First Beta priority", 1, nil)
	a.todo(n1, n2)
	b.todo(m1, m2)
	before := a.line(rankPriority, n2, n1)
	reason := before.Issues[n2.Key].WaitingLine.Reason
	if !strings.Contains(reason, "at P1") {
		p.t.Fatalf("priority_first reason %q does not name a priority band", reason)
	}
	p.note("%s's reason before the event: %q", n2.Key, reason)
	b.line(rankPriority, m2, m1)
	a.setOrder(rankBoard)
	a.putGates("criteria")
	after := a.line(rankBoard, n1, n2)
	if !slices.Equal(holders(after), []string{ha.Key}) {
		p.t.Fatalf("A freed a slot before reading the new line: %v", holders(after))
	}
	for _, issue := range []scratchIssue{n1, n2} {
		line := after.Issues[issue.Key].WaitingLine
		if line == nil || line.Priority != nil || slices.ContainsFunc([]string{"at P0", "at P1", "at P2", "at P3", "with no priority", "has no priority"}, func(band string) bool {
			return strings.Contains(line.Reason, band)
		}) {
			p.t.Fatalf("board rank alone reason for %s has a priority band: %+v", issue.Key, line)
		}
		p.note("%s's reason after the event (no restart): %q", issue.Key, line.Reason)
	}
	a.free(ha, "backlog")
	a.newWinner(n1)
	b.free(hb, "backlog")
	b.newWinner(m2)
	b.line(rankPriority, m1)
}

func (p *deliveryRankProof) lenderEvent() {
	board := p.board()
	a, q := board.project("A", rankPriority, 1), board.project("Q", rankPriority, 1)
	a.boot()
	q.boot()
	a.putHolder("Occupied capacity")
	// E is P2: equal P1 ranks from different projects are incomparable and the
	// own-rank tiebreak would then put E first even before the setting changes.
	e, d := a.file("Independent earlier place", 2, nil), a.file("Borrowing later place", 2, nil)
	lender := q.file("Foreign rank lender", 1, map[string]any{"blocked_by": []string{d.Key}})
	q.todo(lender)
	a.todo(d, e)
	before := a.line(rankPriority, d, e)
	if band := before.Issues[d.Key].WaitingLine.Priority; band == nil || record.Priority(*band) != record.P1 {
		p.t.Fatalf("%s did not borrow P1 from %s", d.Key, lender.Key)
	}
	p.waitProjectSubject(workflowJetStream(p.t, p.broker), a, q.cfg.Project)
	q.setOrder(rankBoard)
	q.putGates("criteria")
	after := a.line(rankPriority, e, d)
	for _, candidate := range []scratchIssue{e, d} {
		if band := after.Issues[candidate.Key].WaitingLine.Priority; band == nil || record.Priority(*band) != record.P2 {
			p.t.Fatalf("%s did not stand in P2 after Q stopped lending priority", candidate.Key)
		}
	}
}

// lenderDuringRead is c-event's lender step with Q's setting changed while the first read that
// names Q's setting is out. The answer is held while Q's project.updated goes onto the stream and
// an unrelated issue event moves A's durable past it. A takes the held answer only then,
// so A must read again and put E first, as the lender step does.
func (p *deliveryRankProof) lenderDuringRead() {
	board := p.board()
	a, q := board.project("A", rankPriority, 1), board.project("Q", rankPriority, 1)
	proxy := newRankProxy(p.t, board.server.base, nil)
	a.cfg.DispatchURL = proxy.url
	a.boot()
	q.boot()
	a.putHolder("Occupied capacity")
	e, d := a.file("Independent earlier place", 2, nil), a.file("Borrowing later place", 2, nil)
	a.todo(d, e)
	a.line(rankPriority, e, d)
	held := proxy.hold(p.t)
	// The new link makes A read again, and that read is the first that names Q's setting.
	q.file("Foreign rank lender", 1, map[string]any{"blocked_by": []string{d.Key}})
	p.snapshot(held, d.Key, e.Key)
	q.setOrder(rankBoard)
	q.putGates("criteria")
	q.file("Cursor filler", 3, nil)
	js := workflowJetStream(p.t, p.broker)
	stream, err := js.Stream(p.t.Context(), "ENVOY_NOTIFICATIONS")
	if err != nil {
		p.t.Fatal(err)
	}
	subject := "notifications.dispatch.project." + q.cfg.Project + ".project.updated"
	event, err := stream.GetLastMsgForSubject(p.t.Context(), subject)
	if err != nil {
		p.t.Fatalf("%s is not on the stream: %v", subject, err)
	}
	info, err := stream.Info(p.t.Context())
	if err != nil {
		p.t.Fatal(err)
	}
	last := info.State.LastSeq
	consumer, err := js.Consumer(p.t.Context(), "ENVOY_NOTIFICATIONS", "legion-go-"+a.cfg.Project+"-dispatch")
	if err != nil {
		p.t.Fatal(err)
	}
	testwait.WithinPolling(p.t, 15*time.Second, 50*time.Millisecond, "A's durable to acknowledge the stream's last sequence", func() bool {
		ci, err := consumer.Info(p.t.Context())
		return err == nil && ci.AckFloor.Stream >= last
	})
	p.note("Q's project.updated is stream sequence %d; A's durable acknowledged through %d before the held answer went", event.Sequence, last)
	released := time.Now()
	held.open()
	after := a.line(rankPriority, e, d)
	elapsed := time.Since(released)
	if elapsed > 10*time.Second {
		p.t.Fatalf("rank line took %v after release, want at most 10s: %s", elapsed, rankStateText(after))
	}
	p.note("%s first %v after release, %s", e.Key, elapsed, rankStateText(after))
	for _, candidate := range []scratchIssue{e, d} {
		if band := after.Issues[candidate.Key].WaitingLine.Priority; band == nil || record.Priority(*band) != record.P2 {
			p.t.Fatalf("%s did not stand in P2 after Q stopped lending priority", candidate.Key)
		}
	}
}

func (p *deliveryRankProof) unreadBoards(cap int) (*rankProject, *rankProject, *rankProxy) {
	board := p.board()
	a, b := board.project("A", rankBoard, cap), board.project("B", rankBoard, 1)
	proxy := newRankProxy(p.t, board.server.base, nil)
	a.cfg.DispatchURL = proxy.url
	return a, b, proxy
}

func (r *rankProject) putWorkerHolder(title string) scratchIssue {
	working := r.file(title, 2, nil)
	grant := r.admit(working.Key)
	r.registerGate(working.Key, working.PrimaryArtifactID, grant)
	r.approve(working.PrimaryArtifactID)
	r.workerTask(working, claim.RolePlanner, phase.Planning)
	return working
}

func (p *deliveryRankProof) refusal() {
	a, b, proxy := p.unreadBoards(2)
	a.boot()
	b.boot()
	working := a.putWorkerHolder("Continuing worker")
	other := a.file("Slot about to free", 2, nil)
	a.todo(other)
	a.newWinner(other, working.Key)
	bh := b.putHolder("Beta holder")
	n1, n2 := a.file("First Alpha candidate", 2, nil), a.file("Second Alpha candidate", 2, nil)
	m := b.file("Only Beta candidate", 2, nil)
	a.todo(n1, n2)
	b.todo(m)
	a.line(rankBoard, n1, n2)
	b.line(rankBoard, m)
	proxy.refusing(true)
	a.before(n1.Key, other.Key)
	a.wait("rank read refused with HTTP 503", func(s api.State) bool {
		return s.Admission.Rank != nil && s.Admission.Rank.Unread != nil && strings.Contains(s.Admission.Rank.Unread.Reason, "RANK_FIXTURE")
	})
	if !slices.ContainsFunc(proxy.exchanges(), func(answer rankExchange) bool {
		return answer.status == http.StatusServiceUnavailable
	}) {
		p.t.Fatal("the proxy did not answer a rank read with HTTP 503")
	}
	p.checkUncountedSlots(a)
	a.free(other, "backlog")
	b.free(bh, "backlog")
	b.newWinner(m)
	a.wait("free slot after refusal, with its worker still slotted and no candidate admitted", func(s api.State) bool {
		return slices.Equal(holders(s), []string{working.Key}) && s.Issues[working.Key].Phase == phase.Planning && s.Admission.Rank != nil && s.Admission.Rank.Unread != nil && slices.Contains(s.Admission.Waiting, n1.Key) && slices.Contains(s.Admission.Waiting, n2.Key)
	})
	proxy.refusing(false)
	p.note("stopped refusing Alpha's rank read")
	a.newWinner(n1, working.Key)
}

func (p *deliveryRankProof) moveDuringRead() {
	a, b, proxy := p.unreadBoards(1)
	a.boot()
	b.boot()
	holder := a.putWorkerHolder("Slot holder")
	b.putHolder("Beta slot holder")
	n1, n2 := a.file("Earlier board place", 2, nil), a.file("Later board place", 2, nil)
	m := b.file("Beta line member", 2, nil)
	a.todo(n1, n2)
	b.todo(m)
	a.line(rankBoard, n1, n2)
	b.line(rankBoard, m)
	held := p.holdAfterFree(a, proxy, holder, n1.Key, n2.Key)
	moved := a.before(n2.Key, n1.Key)
	a.waitIssueApplied(moved)
	held.open()
	p.note("released the pre-move answer after Alpha recorded %s at sequence %d", n2.Key, moved.LastSeq)
	a.newWinner(n2)
}

// waitIssueApplied waits for the daemon to commit the issue fact from Dispatch.
func (r *rankProject) waitIssueApplied(issue scratchIssue) {
	r.t.Helper()
	testwait.WithinPolling(r.t, 10*time.Second, 50*time.Millisecond, "the Dispatch fact for "+issue.Key+" to commit", func() bool {
		seq, err := store.ReadOnly(r.t.Context(), r.pool, "read the applied Dispatch sequence", func(ctx context.Context, tx pgx.Tx) (int64, error) {
			return record.NewStore().DispatchIssueApplied(ctx, tx, issue.Key)
		})
		if err != nil {
			r.t.Fatal(err)
		}
		return seq >= issue.LastSeq
	})
}

func (p *deliveryRankProof) returnDuringRead() {
	a, b, proxy := p.unreadBoards(1)
	returned := a.file("Returned work", 2, nil)
	a.seedTree(returned, phase.Accepting)
	a.boot()
	b.boot()
	holder := a.putWorkerHolder("Occupied slot")
	b.putHolder("Beta occupant")
	n1, n2 := a.file("Earlier new work", 2, nil), a.file("Later new work", 2, nil)
	m := b.file("Beta pending start", 2, nil)
	a.before(n2.Key, returned.Key)
	a.before(n1.Key, n2.Key)
	a.todo(n1, n2)
	b.todo(m)
	a.line(rankBoard, n1, n2)
	b.line(rankBoard, m)
	held := p.holdAfterFree(a, proxy, holder, n1.Key, n2.Key)
	a.sendBack(returned)
	held.open()
	p.note("released the answer to the line without %s", returned.Key)
	a.returnedWinner(returned)
}

// holdAfterFree holds the answer requested by the pass that frees the slot, not an
// earlier answer that the change of holders would make stale by itself.
func (p *deliveryRankProof) holdAfterFree(a *rankProject, proxy *rankProxy, holder scratchIssue, order ...string) *rankGate {
	p.t.Helper()
	held := proxy.hold(p.t)
	a.free(holder, "backlog")
	answer := p.rankDecision(p.snapshot(held, order...))
	if len(answer.Holders) != 0 {
		p.t.Fatalf("held answer lists holders %+v, want none after freeing %s", answer.Holders, holder.Key)
	}
	a.wait("slot free with the new answer held", func(s api.State) bool { return len(holders(s)) == 0 })
	return held
}

// oldDispatch runs the daemon against a Dispatch before the reader release, which answers the
// rank route 404: the daemon records the read unread, and its line takes the order before that
// release (record.RankReasonNoRoute), so it starts the one root waiting for the one slot.
func (p *deliveryRankProof) oldDispatch() {
	board := p.oldBoard()
	a := board.project("A", rankPriority, 1)
	a.boot()
	newRoot := a.file("Old server cannot rank", 2, nil)
	a.todo(newRoot)
	status, body := dispatchAnswerWith(p.t, a.baseURL, http.MethodPost, "/api/v1/projects/"+a.cfg.Project+"/delivery-rank", rankRequestBody(newRoot.Key), bearing(board.server.token))
	p.note("base Dispatch's rank endpoint: HTTP %d %s", status, body)
	if status != http.StatusNotFound {
		p.t.Fatalf("base Dispatch has a delivery-rank route: HTTP %d", status)
	}
	a.wait("missing decision route, the root started in the order before the reader release", func(s api.State) bool {
		return slices.Equal(holders(s), []string{newRoot.Key}) && s.Admission.Rank != nil && s.Admission.Rank.Unread != nil && strings.Contains(s.Admission.Rank.Unread.Reason, "no delivery-rank route")
	})
}

func rankRequestBody(issues ...string) map[string][]string {
	return map[string][]string{"returned": {}, "starting": append([]string{}, issues...)}
}

func (p *deliveryRankProof) projectWrite() {
	r := p.board().project("A", rankPriority, 1)
	var answer struct {
		RankOrder string `json:"rank_order"`
	}
	dispatchCallAs(p.t, r.baseURL, http.MethodPatch, "/api/v2/projects/"+r.cfg.Project, map[string]any{"gated_steps": []string{"criteria"}, "rank_order": rankBoard}, &answer, asPerson)
	if answer.RankOrder != rankPriority {
		p.t.Fatalf("project write changed rank_order to %q", answer.RankOrder)
	}
	r.projectMode(rankPriority)
	p.note("PATCH requested %s and changed gated_steps; project still reads %s", rankBoard, answer.RankOrder)
}

func (r *rankProject) projectMode(want string) {
	var projects []struct {
		Key   string `json:"key"`
		Order string `json:"rank_order"`
	}
	dispatchCall(r.t, r.baseURL, http.MethodGet, "/api/v1/projects", nil, &projects)
	for _, project := range projects {
		if project.Key != r.cfg.Project {
			continue
		}
		if project.Order != want {
			r.t.Fatalf("project %s rank_order=%q, want %q", project.Key, project.Order, want)
		}
		r.board.note("Dispatch project %s rank_order=%s", project.Key, project.Order)
		return
	}
	r.t.Fatalf("missing project %s in Dispatch", r.cfg.Project)
}

func (p *deliveryRankProof) requireUnreadBoot(r *rankProject) api.State {
	return r.wait("first rank read outstanding", func(s api.State) bool {
		rank := s.Admission.Rank
		return rank != nil && rank.Setting == "" && rank.Order != nil && len(rank.Order) == 0 && rank.ReadAt == nil && rank.Unread != nil
	})
}

func (p *deliveryRankProof) waitProjectSubject(js jetstream.JetStream, a *rankProject, project string) {
	name := "legion-go-" + a.cfg.Project + "-dispatch"
	subject := "notifications.dispatch.project." + project + ".project.updated"
	testwait.WithinPolling(p.t, 15*time.Second, 50*time.Millisecond, "durable "+name+" to hear "+subject, func() bool {
		consumer, err := js.Consumer(p.t.Context(), "ENVOY_NOTIFICATIONS", name)
		if err != nil {
			return false
		}
		return slices.Contains(consumer.CachedInfo().Config.FilterSubjects, subject)
	})
	p.note("%s listens to %s", name, subject)
}
