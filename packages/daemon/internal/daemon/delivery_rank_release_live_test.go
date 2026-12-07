//go:build e2e

package daemon

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testport"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

const admissionBlocksPath = "/api/v2/legion/admission-blocks"

type rankStoredBlock struct {
	Project    string     `json:"project"`
	ObservedAt *time.Time `json:"observed_at"`
	Admission  *struct {
		Active  []string        `json:"active"`
		Waiting []string        `json:"waiting"`
		Rank    json.RawMessage `json:"rank,omitempty"`
	} `json:"admission"`
}

func (b *rankBoardRig) block(project string) rankStoredBlock {
	var answer struct {
		Projects []rankStoredBlock `json:"projects"`
	}
	dispatchCall(b.t, b.server.base, http.MethodGet, admissionBlocksPath, nil, &answer)
	for _, block := range answer.Projects {
		if block.Project == project {
			return block
		}
	}
	b.t.Fatalf("Dispatch omitted configured project %s: %+v", project, answer.Projects)
	return rankStoredBlock{}
}

func (r *rankProject) stored(what string, want func(rankStoredBlock) bool) rankStoredBlock {
	r.t.Helper()
	var got rankStoredBlock
	if !testwait.Holds(testwait.Bounded(r.t, 25*time.Second, 5*time.Second), 100*time.Millisecond, func() bool { got = r.board.block(r.cfg.Project); return want(got) }) {
		r.t.Fatalf("%s: Dispatch stored %s", what, rankBlockText(got))
	}
	r.board.note("%s: Dispatch stored %s", what, rankBlockText(got))
	return got
}

func rankBlockText(b rankStoredBlock) string {
	raw, _ := json.Marshal(b)
	return string(raw)
}

func (r *rankProject) legionSetting(base string) {
	dispatchCallAs(r.t, r.baseURL, http.MethodPut, "/api/v1/projects/"+r.cfg.Project+"/legion/daemon", map[string]string{"state_url": base}, nil, asPerson)
}

// stateOnlyOnce attributes later changes to state messages: after the whole read establishes
// the state cursor, the proxy refuses any more whole reads, but leaves the daemon's API alone.
func (r *rankProject) stateOnlyOnce() (*atomic.Bool, *atomic.Int64) {
	endpoint, err := url.Parse(r.d.base)
	if err != nil {
		r.t.Fatal(err)
	}
	blocked, reads := &atomic.Bool{}, &atomic.Int64{}
	proxy := httputil.NewSingleHostReverseProxy(endpoint)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path == "/legion/v1/state" {
			if blocked.Load() {
				http.Error(w, "proof requires a state message", http.StatusServiceUnavailable)
				return
			}
			reads.Add(1)
		}
		proxy.ServeHTTP(w, req)
	}))
	r.t.Cleanup(server.Close)
	r.legionSetting(server.URL)
	return blocked, reads
}

func (r *rankProject) projectEvent(setting string) {
	var events []struct {
		Type    string `json:"type"`
		Payload struct {
			Key   string `json:"key"`
			Order string `json:"rank_order"`
		} `json:"payload"`
	}
	dispatchCall(r.t, r.baseURL, http.MethodGet, "/api/v1/events/log", nil, &events)
	for i := len(events) - 1; i >= 0; i-- {
		event := events[i]
		if event.Type != "project.updated" || event.Payload.Key != r.cfg.Project {
			continue
		}
		if event.Payload.Order != setting {
			r.t.Fatalf("project.updated rank_order=%q, want %q", event.Payload.Order, setting)
		}
		r.board.note("project.updated of %s carried rank_order=%s", r.cfg.Project, setting)
		return
	}
	r.t.Fatalf("no project.updated for %s", r.cfg.Project)
}

// stateListener runs the real listener for the steps that need the daemon's state
// outbox on JetStream. It inherits no credentials or endpoints from the caller.
func (p *deliveryRankProof) stateListener() string {
	for _, value := range os.Environ() {
		name, _, _ := strings.Cut(value, "=")
		if strings.HasPrefix(name, "ENVOY_") || strings.HasPrefix(name, "NATS_") || strings.HasPrefix(name, "DISPATCH_") || name == "XDG_CONFIG_HOME" {
			fixtureenv.Unset(p.t, name)
		}
	}
	return startIdleRigListener(p.t, p.broker, "delivery-rank-proof").url
}

func (p *deliveryRankProof) mixed() {
	board := p.board()
	a, b := board.project("A", rankPriority, 1), board.project("B", rankPriority, 1)
	listener := p.stateListener()
	a.cfg.EnvoyURL, b.cfg.EnvoyURL = listener, listener
	p.startBase(a)
	b.boot()
	for _, r := range []*rankProject{a, b} {
		r.projectMode(rankPriority)
		r.putGates("criteria")
		r.projectEvent(rankPriority)
	}
	deny, reads := a.stateOnlyOnce()
	a.stored("whole-state read of the base daemon", func(b rankStoredBlock) bool {
		return b.Admission != nil && b.ObservedAt != nil && len(b.Admission.Rank) == 0 && reads.Load() > 0
	})
	deny.Store(true)
	holder := a.putHolder("Base slot holder")
	low, high := a.file("Base earlier place", 2, nil), a.file("Base higher priority", 1, nil)
	a.todo(low, high)
	a.wait("base line orders by its own priority", func(s api.State) bool { return slices.Equal(s.Admission.Waiting, []string{high.Key, low.Key}) })
	a.free(holder, "backlog")
	a.newWinner(high)
	a.wait("base OMP stand-in registered and readied "+high.Key+"'s architect", func(s api.State) bool {
		architect := s.Issues[high.Key].Architect
		return architect != nil && architect.Session != "" && supervise.SaidReady(supervise.ClaimState(architect.State))
	})
	a.stored("base daemon's later state message", func(b rankStoredBlock) bool {
		return b.Admission != nil && slices.Equal(b.Admission.Active, []string{high.Key}) && len(b.Admission.Rank) == 0
	})
	b.line(rankPriority)
}

func (p *deliveryRankProof) firstRead() {
	board := p.board()
	b := board.project("B", rankPriority, 1)
	b.cfg.EnvoyURL = p.stateListener()
	proxy := newRankProxy(p.t, b.baseURL, nil)
	b.cfg.DispatchURL = proxy.url
	held := proxy.hold(p.t)
	b.boot()
	p.snapshot(held)
	p.requireUnreadBoot(b)
	cli := p.cliRank(b)
	if !p.rankIsFirst(cli) {
		p.t.Fatalf("legion state --json before first read: %s", cli)
	}
	p.note("branch legion state --json before the first read: %s", cli)
	deny, reads := b.stateOnlyOnce()
	isFirst := func(block rankStoredBlock) bool {
		if block.Admission == nil || len(block.Admission.Rank) == 0 {
			return false
		}
		return p.rankIsFirst(block.Admission.Rank)
	}
	b.stored("whole-state read before B's first decision", func(block rankStoredBlock) bool { return reads.Load() > 0 && isFirst(block) })
	deny.Store(true)
	// A new todo changes B's waiting line while the first answer is still held.
	// The changed block also proves the state-message path kept the unread rank object.
	first := b.file("First start", 2, nil)
	second := b.file("Second start", 2, nil)
	b.todo(first)
	b.stored("state message before B's first decision", func(block rankStoredBlock) bool {
		return isFirst(block) && slices.Contains(block.Admission.Waiting, first.Key)
	})
	held.open()
	b.newWinner(first)
	b.todo(second)
	b.line(rankPriority, second)
	b.stored("state message after B's decision", func(block rankStoredBlock) bool {
		if block.Admission == nil {
			return false
		}
		rank := rankDecode(p, block.Admission.Rank)
		return string(rank.Setting) == rankPriority && rank.ReadAt != nil && rank.Unread == nil && slices.Equal(rank.Order, []string{second.Key})
	})
}

func (p *deliveryRankProof) rankIsFirst(raw json.RawMessage) bool {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	rank := rankDecode(p, raw)
	return len(fields["setting"]) == 0 && string(fields["order"]) == "[]" &&
		string(fields["readAt"]) == "null" && rank.Unread != nil
}

func rankDecode(p *deliveryRankProof, body json.RawMessage) api.AdmissionRankView {
	p.t.Helper()
	var rank api.AdmissionRankView
	if len(body) > 0 {
		if err := json.Unmarshal(body, &rank); err != nil {
			p.t.Fatalf("stored rank is malformed: %s (%v)", body, err)
		}
	}
	return rank
}

func (p *deliveryRankProof) releaseRead(mode string) {
	board := p.board()
	since := time.Now().UTC()
	keys := []string{}
	want, status := "CLEAR", 0
	counts := ""
	ready := func(project string) *rankProject {
		b := board.project(project, rankPriority, 1)
		b.boot()
		b.line(rankPriority)
		b.legionSetting(b.d.base)
		b.stored("current reader block", func(block rankStoredBlock) bool {
			return block.ObservedAt != nil && block.Admission != nil && rankDecode(p, block.Admission.Rank).ReadAt != nil
		})
		return b
	}
	switch mode {
	case "mixed", "omitted":
		a := board.project("A", rankPriority, 1)
		p.startBase(a)
		a.legionSetting(a.d.base)
		a.stored("base daemon block", func(block rankStoredBlock) bool {
			return block.ObservedAt != nil && block.Admission != nil && len(block.Admission.Rank) == 0
		})
		since = time.Now().UTC()
		b := ready("B")
		keys = append(keys, a.cfg.Project)
		want, status, counts = "NAMED 1", 1, "listed 2 projects with a Legion setting; read 2 admission blocks"
		if mode == "omitted" {
			c := board.project("C", rankPriority, 1)
			c.legionSetting("http://" + testport.Refused(p.t))
			if block := board.block(c.cfg.Project); block.Admission != nil || block.ObservedAt != nil {
				p.t.Fatalf("never-run daemon has a block: %s", rankBlockText(block))
			}
			keys = append(keys, c.cfg.Project)
			want, counts = "NAMED 2", "listed 3 projects with a Legion setting; read 2 admission blocks"
		}
		p.note("%s's branch daemon started at the threshold %s; only %v should be named", b.cfg.Project, since.Format(time.RFC3339Nano), keys)
	case "stale":
		b := ready("B2")
		b.d.stop()
		since = time.Now().UTC()
		if got := board.block(b.cfg.Project); got.ObservedAt == nil || !got.ObservedAt.Before(since) {
			p.t.Fatalf("block is not stale: %s", rankBlockText(got))
		}
		keys = append(keys, b.cfg.Project)
		want, status, counts = "NAMED 1", 1, "listed 1 projects with a Legion setting; read 1 admission blocks"
		p.note("stopped %s before the threshold %s", b.cfg.Project, since.Format(time.RFC3339Nano))
	case "clear":
		ready("B")
		counts = "listed 1 projects with a Legion setting; read 1 admission blocks"
	case "no-list":
		p.rankReaders(board.server.base, board.server.token, since, 3, "UNKNOWN: Dispatch listed no projects with a Legion setting", "listed 0 projects with a Legion setting; read 0 admission blocks")
		p.rankReaders(board.server.base, "invalid-proof-bearer", since, 3, "UNKNOWN: Dispatch returned HTTP", "")
		return
	default:
		p.t.Fatalf("unknown release case %q", mode)
	}
	p.rankReaders(board.server.base, board.server.token, since, status, want, counts, keys...)
}

func (p *deliveryRankProof) rankReaders(base, token string, since time.Time, wantCode int, verdict, counts string, keys ...string) {
	p.t.Helper()
	file := writeSecret(p.t, "release-token", token)
	cmd := exec.CommandContext(p.t.Context(), p.legion, "rank-readers", "--dispatch-url", base, "--dispatch-token-file", file, "--since", since.Format(time.RFC3339Nano))
	out, err := cmd.CombinedOutput()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		p.t.Fatalf("run legion rank-readers: %v", err)
	}
	text := strings.TrimSpace(string(out))
	p.note("legion rank-readers (exit %d):\n%s", code, text)
	lines := strings.Split(text, "\n")
	last := lines[len(lines)-1]
	if code != wantCode || !(last == verdict || strings.HasPrefix(last, verdict+" ")) || counts != "" && !strings.Contains(text, counts) {
		p.t.Fatalf("release verdict = %q (exit %d), want %q (exit %d), count line %q", text, code, verdict, wantCode, counts)
	}
	if wantCode != 0 && slices.Contains(lines, "CLEAR") {
		p.t.Fatal("non-clear result also printed CLEAR")
	}
	var named []string
	for _, line := range lines {
		key, _, ok := strings.Cut(line, ": ")
		if ok && key != "UNKNOWN" {
			named = append(named, key)
		}
	}
	slices.Sort(named)
	slices.Sort(keys)
	if !slices.Equal(named, keys) {
		p.t.Fatalf("rank-readers named %v, want %v", named, keys)
	}
}
