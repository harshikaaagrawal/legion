// The seams the whole-daemon tests of a next change's own todo write hold the daemon at
// (next_change_write_scratch_dispatch_test.go), which newNextChangeWriteRig boots the done-by-checks
// rig with (doneByChecksOptions.tune and dispatchURL): the gate of the outbox's status rows
// (statusRowGate), the hold of an event the consumers deliver (consumedEventHold), the failure of a
// row's finish (finishFailure), and a proxy between the daemon's Dispatch client and the scratch
// Dispatch that answers one issue's marked status write as its test chooses (doneByChecksProxy).
package daemon

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/testnats"
)

// doneByChecksProxy is the rig's proxy between the daemon's Dispatch client and the scratch
// Dispatch (nextChangeWriteRig.proxy, through doneByChecksOptions.dispatchURL): a reverse proxy
// (net/http/httputil) that forwards every request but the marked status write of the issue it
// watches (dispatch.Client.SetStatusMarked, POST /api/v2/issues/{key}/status-writes), which it
// answers as the test chose (markedReply). It keeps each status write of that issue, marked or on
// PATCH, in the order it was sent (writesOf).
// It serves at a loopback address of its own (testnats.ListenLoopback, docs/testing.md) with
// keep-alives off, so the daemon's client sends every request on a connection of its own:
// net/http's transport sends a request that carries an Idempotency-Key again, unasked, when a
// connection it reused breaks before the answer, and that second send would hide the break from the
// row that made the request. It forwards through a transport of its own
// (docs/testing/a-request-on-httpdefaulttransport-beside-other-tests-servers.md).
type doneByChecksProxy struct {
	t     *testing.T
	url   string
	proxy *httputil.ReverseProxy
	// notServed is the router's 404 that a Dispatch which does not serve the marked write answers
	// it with (routerNotFoundBody).
	notServed []byte

	mu sync.Mutex
	// issue is the issue whose status writes the proxy keeps and whose marked write it answers as
	// answer says, "" for none (watch).
	issue  string
	answer markedReply
	// release is closed to let a held answer go (releaseHeld).
	release chan struct{}
	writes  []proxiedWrite
}

// markedReply is how the proxy answers the marked status write of the issue it watches.
type markedReply int

const (
	// markedForwarded forwards it and answers Dispatch's answer, as every other request.
	markedForwarded markedReply = iota
	// markedHeld forwards it, then holds Dispatch's answer until the test lets it go
	// (releaseHeld), so the write's event comes back before the row that made it finishes.
	markedHeld
	// markedDropped forwards it, then breaks the connection before the answer: a reply lost after
	// Dispatch committed the write.
	markedDropped
	// markedNotServed answers the router's 404 without forwarding: a Dispatch that does not serve
	// the route.
	markedNotServed
	// markedLostThenNotServed breaks the connection without forwarding the first, and answers the
	// router's 404 to each after it: the first answer of a Dispatch that does not serve the route,
	// lost.
	markedLostThenNotServed
)

// proxiedWrite is one status write of the watched issue the proxy was sent: its method and path,
// the members of its body the tests read, what the proxy did with it, and Dispatch's status for it
// where the proxy forwarded it (0 for none).
type proxiedWrite struct {
	method, path     string
	status           string
	expectedSequence int64
	writeID          string
	did              string
	answered         int
}

// What the proxy did with a status write (proxiedWrite.did).
const (
	proxyForwarded = "forwarded"
	proxyHeld      = "held, then forwarded"
	proxyDropped   = "forwarded, then the connection broken before the answer"
	proxyLost      = "the connection broken, not forwarded"
	proxyNotServed = "answered the router's 404, not forwarded"
)

// String is the write as the log shows it.
func (w proxiedWrite) String() string {
	text := fmt.Sprintf("%s %s status %s at expected_sequence %d", w.method, w.path, w.status, w.expectedSequence)
	if w.writeID != "" {
		text += " write_id " + w.writeID
	}
	text += ": " + w.did
	if w.answered != 0 {
		text += fmt.Sprintf(", Dispatch answered %d", w.answered)
	}
	return text
}

// newDoneByChecksProxy serves the proxy in front of the Dispatch at dispatchURL until the test
// ends, watching no issue.
func newDoneByChecksProxy(t *testing.T, dispatchURL string) *doneByChecksProxy {
	t.Helper()
	target, err := url.Parse(dispatchURL)
	if err != nil {
		t.Fatalf("parse the scratch Dispatch's address %s: %v", dispatchURL, err)
	}
	notServed := routerNotFoundBody(t)
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	p := &doneByChecksProxy{t: t, notServed: notServed, release: make(chan struct{}), proxy: &httputil.ReverseProxy{
		Rewrite:   func(request *httputil.ProxyRequest) { request.SetURL(target) },
		Transport: transport,
		ErrorHandler: func(w http.ResponseWriter, request *http.Request, err error) {
			t.Logf("dispatch proxy: %s %s reached no answer of Dispatch: %v", request.Method, request.URL.Path, err)
			w.WriteHeader(http.StatusBadGateway)
		},
	}}
	listener, err := testnats.ListenLoopback()
	if err != nil {
		t.Fatalf("listen for the rig's proxy to Dispatch: %v", err)
	}
	server := httptest.NewUnstartedServer(p)
	// The unstarted server has bound 127.0.0.1 itself, which a stray client of another test can
	// reach; that socket is closed unused, and the proxy serves on its own address.
	_ = server.Listener.Close()
	server.Listener = listener
	server.Config.SetKeepAlivesEnabled(false)
	server.Start()
	t.Cleanup(server.Close)
	p.url = server.URL
	return p
}

// watch keeps the status writes of issue from now on and answers its marked write as answer says.
func (p *doneByChecksProxy) watch(issue string, answer markedReply) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.issue, p.answer = issue, answer
}

// writesOf is every status write of the watched issue the proxy was sent, oldest first.
func (p *doneByChecksProxy) writesOf() []proxiedWrite {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.writes)
}

// releaseHeld lets the held answer go, and every answer held after it.
func (p *doneByChecksProxy) releaseHeld() {
	p.mu.Lock()
	defer p.mu.Unlock()
	select {
	case <-p.release:
	default:
		close(p.release)
	}
}

// open is releaseHeld at the test's end, so no answer is held past it.
func (p *doneByChecksProxy) open() { p.releaseHeld() }

// keep records write, one status write of the watched issue, and logs it.
func (p *doneByChecksProxy) keep(write proxiedWrite) {
	p.mu.Lock()
	p.writes = append(p.writes, write)
	p.mu.Unlock()
	p.t.Logf("dispatch proxy: %s", write)
}

// lostBefore says whether the proxy has broken a marked write of the watched issue unforwarded.
func (p *doneByChecksProxy) lostBefore() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.ContainsFunc(p.writes, func(write proxiedWrite) bool { return write.did == proxyLost })
}

func (p *doneByChecksProxy) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	p.mu.Lock()
	issue, answer, release := p.issue, p.answer, p.release
	p.mu.Unlock()
	marked := issue != "" && req.Method == http.MethodPost && req.URL.Path == "/api/v2/issues/"+issue+"/status-writes"
	patched := issue != "" && req.Method == http.MethodPatch && req.URL.Path == "/api/v1/issues/"+issue
	if !marked && !patched {
		p.proxy.ServeHTTP(w, req)
		return
	}
	body, err := io.ReadAll(req.Body)
	_ = req.Body.Close()
	if err != nil {
		http.Error(w, "read the request", http.StatusBadRequest)
		return
	}
	req.Body, req.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	var members struct {
		Status           string `json:"status"`
		ExpectedSequence int64  `json:"expected_sequence"`
		WriteID          string `json:"write_id"`
	}
	_ = json.Unmarshal(body, &members)
	if patched && members.Status == "" {
		// A PATCH of the issue that writes no status is no status write.
		p.proxy.ServeHTTP(w, req)
		return
	}
	write := proxiedWrite{method: req.Method, path: req.URL.Path, status: members.Status, expectedSequence: members.ExpectedSequence,
		writeID: members.WriteID}
	if patched {
		answer = markedForwarded
	}
	switch {
	case answer == markedNotServed, answer == markedLostThenNotServed && p.lostBefore():
		write.did = proxyNotServed
		p.keep(write)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write(p.notServed)
		return
	case answer == markedLostThenNotServed:
		write.did = proxyLost
		p.keep(write)
		breakConnection(w)
		return
	}
	answered := httptest.NewRecorder()
	p.proxy.ServeHTTP(answered, req)
	write.answered = answered.Code
	switch answer {
	case markedHeld:
		write.did = proxyHeld
		p.keep(write)
		select {
		case <-release:
		case <-req.Context().Done():
		}
	case markedDropped:
		write.did = proxyDropped
		p.keep(write)
		breakConnection(w)
		return
	default:
		write.did = proxyForwarded
		p.keep(write)
	}
	result := answered.Result()
	for name, values := range result.Header {
		w.Header()[name] = values
	}
	w.WriteHeader(result.StatusCode)
	_, _ = io.Copy(w, result.Body)
}

// breakConnection closes the connection of w's request with nothing written on it, as a network
// that lost the answer leaves the request. A writer that cannot be hijacked is aborted instead,
// which the server ends the same way.
func breakConnection(w http.ResponseWriter) {
	if hijacker, ok := w.(http.Hijacker); ok {
		if conn, _, err := hijacker.Hijack(); err == nil {
			_ = conn.Close()
			return
		}
	}
	panic(http.ErrAbortHandler)
}

// statusRowGate holds the outbox's status rows a test names before each runs
// (overrides.beforeOutboxStatusWrite): told of every status row on the row's lane, before the row
// reads or writes anything of Dispatch, it holds each run of a row of the issue and kind a test
// armed (hold) until the test lets it through, and lets every other row run at once. Its end
// (open) lets every held run through.
type statusRowGate struct {
	mu     sync.Mutex
	held   map[statusRowKey]*heldStatusRow
	opened chan struct{}
	once   sync.Once
}

// statusRowKey names the status rows of one issue and one kind.
type statusRowKey struct {
	issue string
	kind  record.StatusRowKind
}

// heldStatusRow is the gate's hold of one issue's status rows of one kind: each run of such a row
// is told on runs and waits at the gate for one pass (letThrough), or for the hold's end (free).
type heldStatusRow struct {
	what  string
	runs  chan record.OutboxRow
	pass  chan struct{}
	freed chan struct{}
	once  sync.Once
}

func newStatusRowGate() *statusRowGate {
	return &statusRowGate{held: map[statusRowKey]*heldStatusRow{}, opened: make(chan struct{})}
}

// hold arms the gate for issue's status rows of kind, and answers the hold.
func (g *statusRowGate) hold(issue string, kind record.StatusRowKind) *heldStatusRow {
	h := &heldStatusRow{what: fmt.Sprintf("%s's %s status row", issue, kind), runs: make(chan record.OutboxRow, 16),
		pass: make(chan struct{}, 16), freed: make(chan struct{})}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held[statusRowKey{issue: issue, kind: kind}] = h
	return h
}

// before is the outbox's seam (overrides.beforeOutboxStatusWrite).
func (g *statusRowGate) before(row record.OutboxRow) {
	write, ok := statusWriteOf(row)
	if !ok {
		return
	}
	g.mu.Lock()
	h := g.held[statusRowKey{issue: row.Issue, kind: write.Kind}]
	g.mu.Unlock()
	if h == nil {
		return
	}
	select {
	case h.runs <- row:
	case <-h.freed:
		return
	case <-g.opened:
		return
	}
	select {
	case <-h.pass:
	case <-h.freed:
	case <-g.opened:
	}
}

// open lets every run the gate holds through, and every run after it.
func (g *statusRowGate) open() { g.once.Do(func() { close(g.opened) }) }

// reached waits for the next run of a held row to reach the gate, and answers that run's row; a
// run that does not come within stepRecordsWait fails the test, naming what the test waits for.
func (h *heldStatusRow) reached(t *testing.T, what string) record.OutboxRow {
	t.Helper()
	select {
	case row := <-h.runs:
		t.Logf("the run of %s (outbox row %d, %d attempts before it) waits at the gate before it reads Dispatch: %s", h.what, row.ID, row.Attempts, what)
		return row
	case <-time.After(stepRecordsWait):
		t.Fatalf("no run of %s reached the gate within %s: %s", h.what, stepRecordsWait, what)
		return record.OutboxRow{}
	}
}

// letThrough lets one run held at the gate, or the next to reach it, go on.
func (h *heldStatusRow) letThrough() { h.pass <- struct{}{} }

// free ends the hold: every run held at the gate goes on, and every later run passes it.
func (h *heldStatusRow) free() { h.once.Do(func() { close(h.freed) }) }

// consumedEventHold holds an event the daemon's consumers deliver (overrides.dropConsumedEvent),
// inside the transaction that applies it, until the test lets it through, and drops nothing: the
// event then applies as every other does. A test names the event by its issue (hold): the next
// event of that issue that a marked status write made (intake.DispatchIssue.WriteID). That
// transaction holds the lock every fact applies under (intake.SerializeFacts), so no other fact
// applies while the event waits, and the outbox runs its rows beside it. Its end (open) lets the
// event through.
type consumedEventHold struct {
	mu      sync.Mutex
	issue   string
	reached chan intake.DispatchIssue
	release chan struct{}
	opened  chan struct{}
	once    sync.Once
}

func newConsumedEventHold() *consumedEventHold {
	return &consumedEventHold{opened: make(chan struct{})}
}

// hold arms the hold for the next event of issue that a marked status write made.
func (h *consumedEventHold) hold(issue string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.issue, h.reached, h.release = issue, make(chan intake.DispatchIssue, 1), make(chan struct{})
}

// drops is the consumers' seam (overrides.dropConsumedEvent): it holds the event the hold names,
// once, and answers false for every fact.
func (h *consumedEventHold) drops(fact intake.Fact) bool {
	event, ok := fact.(intake.DispatchIssue)
	if !ok || event.WriteID == "" {
		return false
	}
	h.mu.Lock()
	armed := h.issue != "" && event.Key == h.issue
	reached, release := h.reached, h.release
	if armed {
		h.issue = ""
	}
	h.mu.Unlock()
	if !armed {
		return false
	}
	reached <- event
	select {
	case <-release:
	case <-h.opened:
	}
	return false
}

// held waits for the event the hold names to reach it, and answers the event; one that does not
// come within stepRecordsWait fails the test.
func (h *consumedEventHold) held(t *testing.T) intake.DispatchIssue {
	t.Helper()
	h.mu.Lock()
	reached := h.reached
	h.mu.Unlock()
	select {
	case event := <-reached:
		t.Logf("the consumers' delivery of %s's event at sequence %d (status %s, write_id %s) waits inside its transaction, before the workflow's handlers",
			event.Key, event.Seq, event.Status, event.WriteID)
		return event
	case <-time.After(stepRecordsWait):
		t.Fatalf("no event of a marked status write reached the consumers' hold within %s", stepRecordsWait)
		return intake.DispatchIssue{}
	}
}

// letThrough lets the held event apply.
func (h *consumedEventHold) letThrough() {
	h.mu.Lock()
	defer h.mu.Unlock()
	select {
	case <-h.release:
	default:
		close(h.release)
	}
}

// open lets the held event through at the test's end.
func (h *consumedEventHold) open() { h.once.Do(func() { close(h.opened) }) }

// finishFailure fails the outbox's finish of the one row a test names, once
// (overrides.failOutboxFinish): the row is left leased and runs again once its lease lapses, as
// after a finish whose transaction did not commit. Every other finish runs.
type finishFailure struct {
	mu     sync.Mutex
	row    int64
	failed int
}

// failOnce names row, whose next finish fails.
func (f *finishFailure) failOnce(row int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.row = row
}

// fails is the outbox's seam (overrides.failOutboxFinish).
func (f *finishFailure) fails(row record.OutboxRow) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.row == 0 || row.ID != f.row || f.failed > 0 {
		return nil
	}
	f.failed++
	return errors.New("the test fails this finish once (overrides.failOutboxFinish)")
}

// count is how many finishes the failure failed.
func (f *finishFailure) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.failed
}
