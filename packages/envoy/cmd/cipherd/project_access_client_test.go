package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/cipher/projectaccess"
	"github.com/sjawhar/envoy/internal/cipher/requests"
	"github.com/sjawhar/envoy/internal/testwait"
)

// heldRounds is a stand-in Dispatch that holds every answer until a whole round of
// requests.MaySeeAtOnce questions has arrived, so each round is that many questions at once, and
// counts the connections opened to it. Each answer is a public project's.
type heldRounds struct {
	server  *httptest.Server
	opened  atomic.Int32
	arrived chan struct{}
	mu      sync.Mutex
	release chan struct{}
}

func newHeldRounds(t *testing.T) *heldRounds {
	t.Helper()
	h := &heldRounds{arrived: make(chan struct{}), release: make(chan struct{})}
	h.server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		wait := h.release
		h.mu.Unlock()
		select {
		case h.arrived <- struct{}{}:
		case <-wait:
			return
		case <-r.Context().Done():
			return
		}
		select {
		case <-wait:
		case <-r.Context().Done():
			return
		}
		project := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		_, _ = fmt.Fprintf(w, `{"project":%q,"visibility":"public","owner":"alice@example.com","visible":true}`, project)
	}))
	h.server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			h.opened.Add(1)
		}
	}
	h.server.Start()
	t.Cleanup(h.server.Close)
	t.Cleanup(func() {
		h.mu.Lock()
		select {
		case <-h.release:
		default:
			close(h.release)
		}
		h.mu.Unlock()
	})
	return h
}

// runRound asks requests.MaySeeAtOnce questions at once through ask, releases them once all have
// arrived or an ask fails early, keeps the release channel closed until every goroutine finishes so
// late-starting handlers never block on the next round, and answers how many connections the round
// opened alongside the joined errors.
func (h *heldRounds) runRound(t *testing.T, ask func(i int) error) (int, error) {
	t.Helper()
	before := h.opened.Load()
	var (
		wg     sync.WaitGroup
		errs   = make([]error, requests.MaySeeAtOnce)
		hasErr atomic.Bool
	)
	for i := range requests.MaySeeAtOnce {
		wg.Go(func() {
			if err := ask(i); err != nil {
				errs[i] = err
				hasErr.Store(true)
			}
		})
	}
	arrived := 0
	testwait.Until(t, fmt.Sprintf("all %d held round requests to arrive or an ask error", requests.MaySeeAtOnce), func() (int, bool) {
		for arrived < requests.MaySeeAtOnce {
			if hasErr.Load() {
				return arrived, true
			}
			select {
			case <-h.arrived:
				arrived++
			default:
				return arrived, false
			}
		}
		return arrived, true
	})
	h.mu.Lock()
	close(h.release)
	h.mu.Unlock()
	wg.Wait()
	h.mu.Lock()
	h.release = make(chan struct{})
	h.mu.Unlock()
	return int(h.opened.Load() - before), errors.Join(errs...)
}

// round asks requests.MaySeeAtOnce questions at once through ask, releases them once all have
// arrived, fails t if any ask returned an error, and answers how many connections the round opened.
func (h *heldRounds) round(t *testing.T, ask func(i int) error) int {
	t.Helper()
	n, err := h.runRound(t, ask)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// TestHeldRoundsDoesNotDeadlockOnEarlyError proves that heldRounds.runRound does not hang when one
// ask fails before reaching the server while another handler is arriving and a late request starts
// only after the early-error release has fired: the closed release unblocks both stages and stays
// closed until wg.Wait completes, so the late request completes cleanly and server.Close never hangs.
func TestHeldRoundsDoesNotDeadlockOnEarlyError(t *testing.T) {
	t.Parallel()
	dispatch := newHeldRounds(t)
	client := projectAccessHTTPClient()
	t.Cleanup(client.CloseIdleConnections)

	dispatch.mu.Lock()
	release := dispatch.release
	dispatch.mu.Unlock()

	ctx := testwait.Context(t)
	errEarly := errors.New("early ask failure before reaching server")
	sent := make(chan struct{})
	var sentOnce sync.Once
	var lateCompleted atomic.Bool

	_, err := dispatch.runRound(t, func(i int) error {
		switch i {
		case 0:
			select {
			case <-sent:
				return errEarly
			case <-ctx.Done():
				return ctx.Err()
			}
		case requests.MaySeeAtOnce - 1:
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, dispatch.server.URL+"/late", nil)
			if err != nil {
				return err
			}
			res, err := client.Do(req)
			if err != nil {
				return err
			}
			_, _ = io.Copy(io.Discard, res.Body)
			if err := res.Body.Close(); err != nil {
				return err
			}
			lateCompleted.Store(true)
			return nil
		default:
			reqCtx := ctx
			if i == 1 {
				reqCtx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
					WroteRequest: func(httptrace.WroteRequestInfo) {
						sentOnce.Do(func() { close(sent) })
					},
				})
			}
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, dispatch.server.URL+"/arriving", nil)
			if err != nil {
				return err
			}
			res, err := client.Do(req)
			if err != nil {
				return err
			}
			_, _ = io.Copy(io.Discard, res.Body)
			return res.Body.Close()
		}
	})
	if !errors.Is(err, errEarly) {
		t.Fatalf("runRound error = %v, want %v", err, errEarly)
	}
	if !lateCompleted.Load() {
		t.Fatal("late request started after early-error release did not complete cleanly")
	}
}

// TestTheProjectAccessClientReusesItsConnectionsRoundAfterRound: the client the broker reads
// Dispatch's project access with (projectAccessHTTPClient) asks requests.MaySeeAtOnce questions at
// once, the most one row or one list asks, twice over, and the second round opens no connection:
// each of the first round's is kept and taken again. Go's default client keeps two, so its second
// round opens all but two again, which the control row shows.
func TestTheProjectAccessClientReusesItsConnectionsRoundAfterRound(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		client *http.Client
		opened int
	}{
		{"the broker's client", projectAccessHTTPClient(), 0},
		{"Go's default transport, the control", &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}, requests.MaySeeAtOnce - 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			dispatch := newHeldRounds(t)
			t.Cleanup(c.client.CloseIdleConnections)
			get := func(int) error {
				res, err := c.client.Get(dispatch.server.URL)
				if err != nil {
					return err
				}
				_, _ = io.Copy(io.Discard, res.Body)
				return res.Body.Close()
			}
			if first := dispatch.round(t, get); first != requests.MaySeeAtOnce {
				t.Fatalf("the first round opened %d connections; want %d, one for each question at once", first, requests.MaySeeAtOnce)
			}
			if second := dispatch.round(t, get); second != c.opened {
				t.Errorf("the second round opened %d connections; want %d", second, c.opened)
			}
		})
	}
}

// TestTheBrokerAsksProjectAccessOnTheClientThatKeepsItsConnections: main's project access is the
// one projectAccessClients builds, and its questions go over projectAccessHTTPClient: two rounds
// of requests.MaySeeAtOnce questions at once, each about projects the client has not asked about,
// and the second round opens no connection. Built on Go's default client, as a nil client would
// build it, the second round opens all but two again, and this test fails. With no
// BROKER_PROJECT_ACCESS_URL there is neither client: a nil *projectaccess.Client and a nil reader.
func TestTheBrokerAsksProjectAccessOnTheClientThatKeepsItsConnections(t *testing.T) {
	t.Parallel()
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("the-broker-account-token\n"), 0o600); err != nil {
		t.Fatalf("write the token file: %v", err)
	}
	if access, repositories := projectAccessClients("", tokenFile, 0); access != nil || repositories != nil {
		t.Fatalf("projectAccessClients with no URL = %v, %v; want nil, nil", access, repositories)
	}

	dispatch := newHeldRounds(t)
	if custom, _ := projectAccessClients(dispatch.server.URL, tokenFile, 50*time.Millisecond); custom == nil || custom.FailureTTL != 50*time.Millisecond {
		t.Fatalf("projectAccessClients(..., 50ms) FailureTTL = %v, want 50ms", custom)
	}
	access, repositories := projectAccessClients(dispatch.server.URL, tokenFile, 0)
	if access == nil || repositories == nil {
		t.Fatalf("projectAccessClients(%s) = %v, %v; want both clients", dispatch.server.URL, access, repositories)
	}
	if access.FailureTTL != 0 {
		t.Fatalf("projectAccessClients(..., 0) FailureTTL = %s, want 0", access.FailureTTL)
	}
	ask := func(round int) func(i int) error {
		return func(i int) error {
			project := fmt.Sprintf("R%dP%d", round, i)
			answer, err := access.Access(context.Background(), project, "")
			if err == nil && (answer.Project != project || !answer.Visible) {
				err = fmt.Errorf("answered %+v; want %s public", answer, project)
			}
			return err
		}
	}
	if first := dispatch.round(t, ask(1)); first != requests.MaySeeAtOnce {
		t.Fatalf("the first round opened %d connections; want %d, one for each question at once", first, requests.MaySeeAtOnce)
	}
	if second := dispatch.round(t, ask(2)); second != 0 {
		t.Errorf("the second round opened %d connections; want 0: main's project access must keep requests.MaySeeAtOnce idle connections (projectAccessHTTPClient), where Go's default client keeps two", second)
	}
}

// TestEndUnrecordedSignInsFollowsProjectAccess holds the production choice that a trade ends a
// pre-0047 sign-in only where the broker can ask Dispatch. The setting's project-access client is
// nil without BROKER_PROJECT_ACCESS_URL and non-nil with it; dropping either half of that choice
// ends old sign-ins on every broker or on none.
func TestEndUnrecordedSignInsFollowsProjectAccess(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name          string
		projectAccess projectaccess.Access
		want          bool
	}{
		{name: "without project access", want: false},
		{name: "with project access", projectAccess: &projectaccess.Client{}, want: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := endUnrecordedSignIns(c.projectAccess); got != c.want {
				t.Fatalf("endUnrecordedSignIns(%T) = %t, want %t", c.projectAccess, got, c.want)
			}
		})
	}
}
