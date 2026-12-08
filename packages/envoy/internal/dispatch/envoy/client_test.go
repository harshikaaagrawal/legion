package envoy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testport"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// LEGION-271. A send whose answer misses the client's window is the one failure a retry is safe
// after: the listener publishes before it answers, so the message may already be on the agent's
// subject. Dispatch can only word that honestly if the timeout arrives as its own error rather
// than as a string, and today client.go flattens the cause with %v so errors.Is sees nothing.
// A refusal is the discriminating control: nothing landed, and it must not read as a timeout.
func TestSendDistinguishesAReceiptTimeoutFromARefusal(t *testing.T) {
	held, reached := make(chan struct{}), make(chan struct{}, 1)
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			IdempotencyKey string `json:"idempotency_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode send: %v", err)
		}
		if request.IdempotencyKey == "refused:steer" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"listener refused the send"}`))
			return
		}
		reached <- struct{}{}
		<-held
	}))
	defer func() {
		close(held)
		listener.Close()
	}()

	start := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	identity := sendIdentity(t)
	fake := clocktest.New(start)
	answered := make(chan error, 1)
	go func() {
		_, err := New(listener.URL, WithClock(fake), identity).Send(context.Background(), SendInput{
			TargetSession: "s1", Message: "held past the window", IdempotencyKey: "held:steer",
		})
		answered <- err
	}()
	testwait.Receive(t, "the held send to reach the listener", reached)
	if armed := fake.AwaitArmed(t, "the send's window", 1); !armed[0].Equal(start.Add(CallWindow)) {
		t.Fatalf("the send's window ends at %v, want %v, the window every call gets", armed[0], start.Add(CallWindow))
	}
	fake.Advance(CallWindow)
	err := testwait.Receive(t, "the held send to end at its window", answered)
	if !errors.Is(err, ErrReceiptTimeout) {
		t.Fatalf("send that missed the window = %v, want ErrReceiptTimeout", err)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a receipt timeout is still a listener failure: %v", err)
	}

	// The refused send's window ends when the row's own waits give up, so on a slow machine the
	// row still reads the listener's refusal, never a window that ended before it.
	_, err = New(listener.URL, WithCallDeadline(clock.DeadlineAt(testwait.GiveUpAt(t))), identity).Send(context.Background(), SendInput{
		TargetSession: "s1", Message: "refused outright", IdempotencyKey: "refused:steer",
	})
	if err == nil || errors.Is(err, ErrReceiptTimeout) {
		t.Fatalf("refused send = %v, want a failure that is not a receipt timeout", err)
	}
}

// A send's window runs on the clock WithClock names: a listener that holds the send is still
// waited for however long the machine takes, until the clock reaches the window the call armed,
// and the send then fails as the receipt timeout it is. The window is armed before the request
// goes out, so once the listener holds the request the window stands at the clock's start plus
// CallWindow.
func TestASendsWindowRunsOnTheClientsClock(t *testing.T) {
	reached, held := make(chan struct{}, 1), make(chan struct{})
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
		select {
		case <-held:
		case <-r.Context().Done():
		}
	}))
	defer func() {
		close(held)
		listener.Close()
	}()
	start := time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
	identity := sendIdentity(t)
	fake := clocktest.New(start)
	sent := make(chan error, 1)
	go func() {
		_, err := New(listener.URL, WithClock(fake), identity).Send(context.Background(), SendInput{
			TargetSession: "s1", Message: "held until the window", IdempotencyKey: "held:steer",
		})
		sent <- err
	}()
	testwait.Receive(t, "the send to reach the listener", reached)
	window := start.Add(CallWindow)
	if armed := fake.Armed(); len(armed) != 1 || !armed[0].Equal(window) {
		t.Fatalf("the clock holds %v while the listener holds the send, want the send's window alone, at %v", armed, window)
	}
	select {
	case err := <-sent:
		t.Fatalf("the send ended (%v) before its clock reached its window", err)
	default:
	}
	fake.Set(window)
	if err := testwait.Receive(t, "the send to end once its clock reached its window", sent); !errors.Is(err, ErrReceiptTimeout) {
		t.Fatalf("a send whose clock reached its window = %v, want ErrReceiptTimeout", err)
	}
}

// A call the window ended is ErrCallWindow beside the request's own error, so it is still
// context.DeadlineExceeded and a net.Error whose Timeout is true, as an end of http.Client.Timeout
// was; a call the caller's own deadline ended first is not ErrCallWindow, so a caller tells its
// own bound's end from the window's. A send carries the chain (errors.Is); a read carries its cause
// as text, which names ErrCallWindow the same way. Each holds under a listener URL carrying a
// made-up token as its user name or in its query too, and no call's error holds any 10-byte run of
// the token, though net/http's error under it quotes the request URL (transportCause).
func TestACallTheWindowEndedIsErrCallWindowAndOneItsCallerEndedIsNot(t *testing.T) {
	const token = "madeUpEnvoyToken0123"
	identity := sendIdentity(t)
	for _, form := range []struct {
		name string
		url  func(host string) string
	}{
		{"a plain listener URL", func(host string) string { return "http://" + host }},
		{"a token as the user name", func(host string) string { return "http://" + token + "@" + host }},
		{"a token in the query", func(host string) string { return "http://" + host + "?token=" + token }},
	} {
		// Each form's own listener, so a call of one form that reached it is no arrival of the next's.
		reached, held := make(chan struct{}, 4), make(chan struct{})
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reached <- struct{}{}
			select {
			case <-held:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			close(held)
			listener.Close()
		})
		printsNoToken := func(what string, err error) {
			t.Helper()
			for at := 0; err != nil && at+10 <= len(token); at++ {
				if strings.Contains(err.Error(), token[at:at+10]) {
					t.Fatalf("%s, %s = %q, which holds %q of the token", form.name, what, err, token[at:at+10])
				}
			}
		}
		start := time.Date(2026, time.November, 1, 0, 0, 0, 0, time.UTC)
		fake := clocktest.New(start)
		client := New(form.url(strings.TrimPrefix(listener.URL, "http://")), WithClock(fake), identity)
		send := func(ctx context.Context) error {
			_, err := client.Send(ctx, SendInput{TargetSession: "s1", Message: "held", IdempotencyKey: "held:steer"})
			return err
		}

		ended := make(chan error, 2)
		go func() { ended <- send(context.Background()) }()
		testwait.Receive(t, "the send to reach the listener", reached)
		go func() {
			_, err := client.Sessions(context.Background())
			ended <- err
		}()
		testwait.Receive(t, "the read to reach the listener", reached)
		fake.Set(start.Add(CallWindow))
		for range 2 {
			err := testwait.Receive(t, "a call to end once its clock reached its window", ended)
			printsNoToken("a call the window ended", err)
			var timeout net.Error
			if strings.Contains(err.Error(), "/v1/sessions") {
				if !strings.Contains(err.Error(), context.DeadlineExceeded.Error()) || !strings.Contains(err.Error(), ErrCallWindow.Error()) {
					t.Fatalf("%s, a read the window ended = %v, want it to name %v and %v", form.name, err, context.DeadlineExceeded, ErrCallWindow)
				}
				continue
			}
			if !errors.Is(err, ErrCallWindow) || !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &timeout) || !timeout.Timeout() {
				t.Fatalf("%s, a send the window ended = %v, want ErrCallWindow, context.DeadlineExceeded and a net.Error that is a timeout", form.name, err)
			}
		}

		caller, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		err := send(caller)
		printsNoToken("a send its caller's own deadline ended", err)
		if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrCallWindow) {
			cancel()
			t.Fatalf("%s, a send its caller's own deadline ended = %v, want context.DeadlineExceeded and not ErrCallWindow", form.name, err)
		}
		_, err = client.Sessions(caller)
		cancel()
		printsNoToken("a read its caller's own deadline ended", err)
		if err == nil || strings.Contains(err.Error(), ErrCallWindow.Error()) {
			t.Fatalf("%s, a read its caller's own deadline ended = %v, want a failure that does not name %v", form.name, err, ErrCallWindow)
		}
	}
}

// LEGION-271. The listener answers a send JetStream already held with duplicate: true: the stream
// stored nothing new, and the publish still reached the agent's subject. That flag is the only
// thing telling Dispatch its retry was a repeat. An older listener omits the field, which reads as
// false. Dispatch names the key-taken answer as one it reads (listenerwire.ReadsHeader), so a
// copy it cannot prove its own, as every copy that names no session is, is answered with that
// copy's ids alone and its other string fields empty, which it reads as a duplicate too. The
// stand-in answers that shape only to a send naming the header.
func TestSendCarriesTheListenersDuplicateVerdict(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			IdempotencyKey string `json:"idempotency_key"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decode send: %v", err)
		}
		if got := r.Header.Get(listenerwire.ReadsHeader); got != listenerwire.ReadsKeyTaken {
			t.Errorf("the send named %s %q, want %q", listenerwire.ReadsHeader, got, listenerwire.ReadsKeyTaken)
		}
		if request.IdempotencyKey == "already-held:steer" {
			_, _ = w.Write([]byte(`{"event_id":"envelope-1","source":"","source_event_id":"","topic":"notifications.agent.s1","dedupe_key":"agent-send:s1:already-held:steer","issued_at":1795000000000,"payload_summary":"","trace_id":"","recipient":"s1","duplicate":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"event_id":"envelope-2","recipient":"s1"}`))
	}))
	defer listener.Close()

	duplicate, err := New(listener.URL, sendIdentity(t)).Send(context.Background(), SendInput{
		TargetSession: "s1", Message: "the stream already had this", IdempotencyKey: "already-held:steer",
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if !duplicate.Duplicate {
		t.Fatalf("send result = %#v, want the listener's duplicate verdict carried", duplicate)
	}

	fresh, err := New(listener.URL, sendIdentity(t)).Send(context.Background(), SendInput{
		TargetSession: "s1", Message: "the stream did not have this", IdempotencyKey: "fresh:steer",
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if fresh.Duplicate {
		t.Fatalf("send result = %#v, want an omitted duplicate read as false", fresh)
	}
}

// LEGION-271. A send that never reached the listener published nothing, so it must not be
// classed a receipt timeout: that class is what tells a human their message may already have
// been delivered. Only a request that was written and then went unanswered qualifies. The
// distinguishing case is a connect that times out - a timeout, but one where nothing was sent.
func TestSendDoesNotCallAConnectFailureAReceiptTimeout(t *testing.T) {
	// 203.0.113.0/24 is TEST-NET-3: reserved, routed nowhere. The dial either times out or is
	// refused outright; both mean nothing was written, and neither may read as a receipt
	// timeout. The window ends when the test moves the clock past it, whichever comes first.
	fake := clocktest.New(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	identity := sendIdentity(t)
	answered := make(chan error, 1)
	go func() {
		_, err := New("http://203.0.113.1:9", WithClock(fake), identity).Send(context.Background(), SendInput{
			TargetSession: "s1", Message: "never left the building", IdempotencyKey: "m1:steer",
		})
		answered <- err
	}()
	var err error
	testwait.Until(t, "the send to an unroutable address to fail", func() (string, bool) {
		select {
		case err = <-answered:
			return fmt.Sprintf("the send answered %v", err), true
		default:
		}
		armed := fake.Armed()
		if len(armed) > 0 {
			fake.Advance(CallWindow)
		}
		return fmt.Sprintf("no answer yet; the send's clock had %v armed", armed), false
	})
	if err == nil {
		t.Fatal("a send to an unroutable address must fail")
	}
	if errors.Is(err, ErrReceiptTimeout) {
		t.Fatalf("connect failure = %v, want a failure that is not a receipt timeout", err)
	}
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("connect failure = %v, want it still reported as a listener failure", err)
	}
}

// callerMark is the key of a value a row puts on a call's context, for the transport WithHTTPClient
// names to read back from the request it is handed.
type callerMark struct{}

// handedTransport is a listener in memory: it answers a send and a sessions read 200, and records
// each request it is handed as its method, its path and the callerMark its context carries.
type handedTransport struct {
	mu     sync.Mutex
	handed []string
}

func (h *handedTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	mark, _ := request.Context().Value(callerMark{}).(string)
	h.mu.Lock()
	h.handed = append(h.handed, request.Method+" "+request.URL.Path+": "+mark)
	h.mu.Unlock()
	answer := httptest.NewRecorder()
	if request.URL.Path == "/v1/sessions" {
		_, _ = answer.WriteString(`[]`)
	} else {
		_, _ = answer.WriteString(`{"event_id":"envelope-1","recipient":"s1"}`)
	}
	return answer.Result(), nil
}

func (h *handedTransport) requests() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.handed)
}

// Every listener call is sent through the HTTP client WithHTTPClient names, whose transport is
// handed each request with the caller's context under it, so it reads what the caller put there.
// The listener's address refuses every connection, so a call that went around that client fails.
func TestEveryCallIsSentThroughTheHTTPClientWithHTTPClientNames(t *testing.T) {
	transport := &handedTransport{}
	client := New("http://"+testport.Refused(t), WithHTTPClient(&http.Client{Transport: transport}), sendIdentity(t))
	ctx := context.WithValue(context.Background(), callerMark{}, "the caller's mark")
	if _, err := client.Send(ctx, SendInput{TargetSession: "s1", Message: "m", IdempotencyKey: "m1:steer"}); err != nil {
		t.Fatalf("a send through the client WithHTTPClient names = %v, want the answer its transport gave", err)
	}
	if _, err := client.Sessions(ctx); err != nil {
		t.Fatalf("a sessions read through the client WithHTTPClient names = %v, want the answer its transport gave", err)
	}
	want := []string{"POST /v1/messages/send: the caller's mark", "GET /v1/sessions: the caller's mark"}
	if got := transport.requests(); !slices.Equal(got, want) {
		t.Fatalf("the transport WithHTTPClient names was handed %q, want %q", got, want)
	}
}

// A send whose request was written and whose answer's read then timed out is a receipt timeout,
// in either shape net/http gives that one read: the read's own error directly under the client's
// *url.Error, or that error wrapped first by the transport's read loop as
// "readLoopPeekFailLocked: %w", which its transport picks by a race between its read and write
// loops. *url.Error's own Timeout asks only the error it directly wraps, so a rule that stops at
// it reads the second shape as no timeout, and the send then does not tell a person the message
// may already be published.
func TestASentRequestWhoseReadTimedOutIsAReceiptTimeoutInEitherShape(t *testing.T) {
	read := &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ETIMEDOUT)}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "the read's own error", err: &url.Error{Op: "Post", URL: "http://listener/v1/messages/send", Err: read}},
		{name: "the read's error wrapped by the transport's read loop", err: &url.Error{Op: "Post", URL: "http://listener/v1/messages/send",
			Err: fmt.Errorf("readLoopPeekFailLocked: %w", read)}},
	} {
		if err := sendTransportError(tc.err, true); !errors.Is(err, ErrReceiptTimeout) {
			t.Errorf("%s (%v): sendTransportError = %v, want ErrReceiptTimeout: a written send whose answer's read timed out may already be published", tc.name, tc.err, err)
		}
	}
}

func TestSessionsMapsListenerRowsAndDefaultsMissingSlices(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/sessions" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"session_id":"s1","machine_id":"m1","dir":"/w/legion","port":9100,"title":"planner","self_subscribed":true,"topics":["notifications.agent.s1"],"roles":["legion-planner"],"updated_at":1700000000000,"last_seen":1700000000000}]`))
	}))
	defer listener.Close()

	sessions, err := New(listener.URL + "/").Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	// The row this older listener sends names no state; a session it lists is one it holds
	// live, so the client reads it as live rather than leaving it blank.
	want := []Session{{
		SessionID:    "s1",
		Title:        "planner",
		Dir:          "/w/legion",
		MachineID:    "m1",
		Roles:        []string{"legion-planner"},
		Capabilities: []string{},
		LastSeen:     1700000000000,
		State:        StateLive,
	}}
	if !reflect.DeepEqual(sessions, want) {
		t.Fatalf("sessions = %#v, want %#v", sessions, want)
	}
	encoded, err := json.Marshal(sessions[0])
	if err != nil {
		t.Fatalf("marshal session: %v", err)
	}
	for _, hidden := range []string{"port", "topics", "self_subscribed"} {
		if strings.Contains(string(encoded), hidden) {
			t.Fatalf("%s leaked into %s", hidden, encoded)
		}
	}
}

func TestSessionsSendsEnvoyToken(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer listener-token" {
			t.Errorf("Authorization = %q, want Bearer listener-token", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	}))
	defer listener.Close()

	sessions, err := New(listener.URL, WithToken("listener-token")).Sessions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 0 {
		t.Fatalf("sessions = %#v, want no sessions", sessions)
	}
}

func TestSessionsReportsUnavailableListener(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()

	if _, err := New(failing.URL).Sessions(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("500: err = %v, want ErrUnavailable", err)
	}

	// A port the test holds and nothing listens on: every dial to it is refused.
	closed := "http://" + testport.Refused(t)
	if _, err := New(closed).Sessions(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("refused: err = %v, want ErrUnavailable", err)
	}
}

func TestListInterestsMapsListenerRowsAndDefaultsMissingTopics(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/interests/" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if r.URL.RawQuery != "" {
			t.Errorf("whole list request has query %q", r.URL.RawQuery)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"session_id":"s1","topics":["notifications.dispatch.issue.T-1","notifications.dispatch.issue.T-1.>"],"updated_at":1700000000000},{"session_id":"s2","updated_at":1700000000001}]`))
	}))
	defer listener.Close()

	interests, err := New(listener.URL).ListInterests(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	want := []listenerwire.InterestRow{
		{Interest: listenerwire.Interest{
			SessionID: "s1",
			Topics:    []string{"notifications.dispatch.issue.T-1", "notifications.dispatch.issue.T-1.>"},
			UpdatedAt: 1700000000000,
		}},
		{Interest: listenerwire.Interest{SessionID: "s2", Topics: []string{}, UpdatedAt: 1700000000001}},
	}
	if !reflect.DeepEqual(interests, want) {
		t.Fatalf("interests = %#v, want %#v", interests, want)
	}
}

func TestListInterestsReportsUnavailableListener(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()

	if _, err := New(failing.URL).ListInterests(context.Background(), ""); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("500: err = %v, want ErrUnavailable", err)
	}
}

// The listener refuses a list it cannot stand behind with a 503 whose code is "refilling"
// (cmd/listener writeListRefilling). Both list reads return that as ErrRefilling carrying the
// listener's Retry-After, never as ErrUnavailable; any other 503 - another code, no code, a body
// that is not JSON - stays ErrUnavailable.
func TestListReadsTellARefillingListenerFromAnUnavailableOne(t *testing.T) {
	reads := map[string]func(*Client) error{
		"sessions": func(c *Client) error {
			_, err := c.Sessions(context.Background())
			return err
		},
		"interests": func(c *Client) error {
			_, err := c.ListInterests(context.Background(), "")
			return err
		},
	}
	answer := func(retryAfter, body string) *httptest.Server {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(listener.Close)
		return listener
	}
	const refilling = `{"error":"envoy: the agent list is refilling; try again in a moment","code":"refilling"}`
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			for retryAfter, want := range map[string]string{"7": "7", "": ""} {
				err := read(New(answer(retryAfter, refilling).URL))
				var refused *RefillingError
				if !errors.Is(err, ErrRefilling) || errors.Is(err, ErrUnavailable) || !errors.As(err, &refused) {
					t.Fatalf("refilling 503: err = %v, want ErrRefilling and not ErrUnavailable", err)
				}
				if refused.RetryAfter != want {
					t.Fatalf("refilling 503 with Retry-After %q: RetryAfter = %q, want %q", retryAfter, refused.RetryAfter, want)
				}
			}
			for _, body := range []string{
				`{"error":"service starting","code":"starting"}`,
				`{"error":"envoy: the message bus did not answer: no responders"}`,
				"listener restarting\n",
			} {
				if err := read(New(answer("1", body).URL)); !errors.Is(err, ErrUnavailable) || errors.Is(err, ErrRefilling) {
					t.Fatalf("503 %q: err = %v, want ErrUnavailable and not ErrRefilling", body, err)
				}
			}
		})
	}
}

func TestInterestReturnsOneSessionsTopics(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/interests/s1" || r.Method != http.MethodGet {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"session_id":"s1","topics":["notifications.dispatch.issue.T-1.>"],"updated_at":42}`))
	}))
	defer listener.Close()

	interest, err := New(listener.URL).Interest(context.Background(), "s1")
	if err != nil {
		t.Fatal(err)
	}
	want := listenerwire.InterestRow{Interest: listenerwire.Interest{SessionID: "s1", Topics: []string{"notifications.dispatch.issue.T-1.>"}, UpdatedAt: 42}}
	if !reflect.DeepEqual(interest, want) {
		t.Fatalf("interest = %#v, want %#v", interest, want)
	}
}

// A session id the listener refuses as a KV key (400: outside nats.go's key alphabet or holding an
// empty token; 413: too long) names no interest a read can find, as an unknown one does, so a
// subscriber removal pending on such an id completes rather than wait on the listener forever.
func TestInterestReportsNotFoundForAnUnknownSession(t *testing.T) {
	for _, tc := range []struct {
		session string
		status  int
	}{
		{"ghost", http.StatusNotFound},
		{"ses:bad", http.StatusBadRequest},
		{"sess..x", http.StatusBadRequest},
		{"long", http.StatusRequestEntityTooLarge},
	} {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
		}))
		_, err := New(listener.URL).Interest(context.Background(), tc.session)
		listener.Close()
		if !errors.Is(err, ErrNotFound) {
			t.Fatalf("%d for %s: err = %v, want ErrNotFound", tc.status, tc.session, err)
		}
	}
}

func TestUnsubscribePostsSessionAndTopicsAndReturnsRemoved(t *testing.T) {
	var body struct {
		SessionID string   `json:"session_id"`
		Topics    []string `json:"topics"`
	}
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/interests/unsubscribe" || r.Method != http.MethodPost {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"removed":["notifications.dispatch.issue.T-1.>"]}`))
	}))
	defer listener.Close()

	removed, err := New(listener.URL).Unsubscribe(
		context.Background(), "s1", []string{"notifications.dispatch.issue.T-1.>"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if body.SessionID != "s1" || !reflect.DeepEqual(body.Topics, []string{"notifications.dispatch.issue.T-1.>"}) {
		t.Fatalf("request body = %#v", body)
	}
	if !reflect.DeepEqual(removed, []string{"notifications.dispatch.issue.T-1.>"}) {
		t.Fatalf("removed = %#v", removed)
	}
}

func TestUnsubscribeReportsUnavailableListener(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()

	if _, err := New(failing.URL).Unsubscribe(context.Background(), "s1", []string{"t"}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("500: err = %v, want ErrUnavailable", err)
	}
}
func TestRoleAndSendPreserveTheListenerDeliveryContract(t *testing.T) {
	// A non-loopback listener requires a bearer on every /v1 call: a read takes the shared token,
	// and the send, the one that reaches a live agent, takes Dispatch's own identity alone, since it
	// carries the source dispatch (TestEverySendIsMadeOnDispatchsIdentityAlone). So a send on any
	// other bearer fails delivery in production while every read succeeds.
	var sent map[string]any
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch got := r.Header.Get("Authorization"); {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/roles/legion-planner":
			if got != "Bearer listener-token" {
				t.Errorf("%s %s Authorization = %q, want Bearer listener-token", r.Method, r.URL.Path, got)
			}
			_, _ = w.Write([]byte(`{"role":"legion-planner","holder":"s1","title":"planner","dir":"/w/legion","machine_id":"m1","capabilities":["aside","btw"],"last_seen":42}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/messages/send":
			if got != "Bearer "+testAccountToken {
				t.Errorf("%s %s Authorization = %q, want Bearer %s, Dispatch's account token", r.Method, r.URL.Path, got, testAccountToken)
			}
			if err := json.NewDecoder(r.Body).Decode(&sent); err != nil {
				t.Errorf("decode delivery: %v", err)
			}
			_, _ = w.Write([]byte(`{"event_id":"envelope-1","recipient":"s1"}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer listener.Close()
	reader := New(listener.URL, WithToken("listener-token"))
	sender := New(listener.URL, WithToken("listener-token"), sendIdentity(t))

	holder, err := reader.Role(context.Background(), "legion-planner")
	if err != nil {
		t.Fatalf("get role: %v", err)
	}
	if holder.SessionID != "s1" || holder.Title != "planner" || !reflect.DeepEqual(holder.Capabilities, []string{"aside", "btw"}) {
		t.Fatalf("holder = %#v", holder)
	}
	result, err := sender.Send(context.Background(), SendInput{
		TargetSession:  "s1",
		Message:        "Can this ship?",
		Payload:        json.RawMessage(`{"event":{"type":"message.created"},"delivery":{"attempt":1,"mode":"btw"}}`),
		IdempotencyKey: "message-1:1",
		Urgency:        "high",
		ExpectsReply:   "required",
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if result.EnvelopeID != "envelope-1" {
		t.Fatalf("envelope id = %q", result.EnvelopeID)
	}
	if sent["target_session"] != "s1" || sent["source"] != "dispatch" || sent["message"] != "Can this ship?" ||
		sent["idempotency_key"] != "message-1:1" || sent["expects_reply"] != "required" || sent["urgency"] != "high" {
		t.Fatalf("send payload = %#v", sent)
	}
	payload, ok := sent["payload"].(string)
	if !ok {
		t.Fatalf("send payload = %#v, want JSON string delivery frame", sent)
	}
	if payload != `{"event":{"type":"message.created"},"delivery":{"attempt":1,"mode":"btw"}}` {
		t.Fatalf("payload = %q", payload)
	}
}

func TestRolePreservesListenerNotFoundText(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"no holder for role legion-planner"}`))
	}))
	defer listener.Close()

	_, err := New(listener.URL).Role(context.Background(), "legion-planner")
	if err == nil || err.Error() != "no holder for role legion-planner" {
		t.Fatalf("role error = %v, want listener error text", err)
	}
}

// dispatch://INFRA-392. The listener's lookup route answers an unresponsive holder with its 404:
// the role cannot be reached now, its state is named, and claim_released is false because the
// claim stands (listenerwire.RoleRefusal, pinned by its own
// TestLookupsAndAReaperPassLeaveAStalledHoldersRoleClaimExactlyAsItWas). A reader that took that
// refusal for "the role has no holder" dropped every role-routed message to a session that
// missed its heartbeats - the failure this change exists to remove - so the holder it names is
// resolved through the session route, which answers an unresponsive record like any other and
// carries the capabilities a delivery is judged on.
func TestARoleRefusedForAnUnresponsiveHolderResolvesToThatHolder(t *testing.T) {
	var registryReads int
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/roles/legion-planner":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"role legion-planner holder s1 lapsed; claim retained (last seen 42)",` +
				`"reason":"holder_lapsed","holder":"s1","holder_state":"unresponsive","last_seen":42,` +
				`"claim_released":false}`))
		case "/v1/roles/legion-reviewer":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"role legion-reviewer holder s9 lapsed; claim retained (last seen 1)",` +
				`"reason":"holder_lapsed","holder":"s9","holder_state":"gone","last_seen":1,` +
				`"claim_released":false}`))
		case "/v1/registry/s1":
			registryReads++
			_, _ = w.Write([]byte(`{"session_id":"s1","title":"planner","state":"unresponsive",` +
				`"last_seen":42,"capabilities":["steer","btw"]}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer listener.Close()
	client := New(listener.URL)

	holder, err := client.Role(context.Background(), "legion-planner")
	if err != nil {
		t.Fatalf("resolve a role whose holder is unresponsive: %v", err)
	}
	if holder.SessionID != "s1" || holder.State != StateUnresponsive || holder.LastSeen != 42 ||
		!reflect.DeepEqual(holder.Capabilities, []string{"steer", "btw"}) {
		t.Fatalf("holder = %#v, want the unresponsive session s1 with its capabilities", holder)
	}
	if registryReads != 1 {
		t.Fatalf("session reads = %d, want the holder read once", registryReads)
	}

	// A holder the registry calls gone is the refusal it is: nothing holds the role now.
	if _, err := client.Role(context.Background(), "legion-reviewer"); err == nil ||
		err.Error() != "role legion-reviewer holder s9 lapsed; claim retained (last seen 1)" {
		t.Fatalf("role error for a gone holder = %v, want the listener's own refusal", err)
	}
}

// A listener that is starting answers every /v1 route 503 with a JSON reason ("service starting",
// cmd/listener/starting_gate.go's startingGate), and a gateway in front of one that is gone answers
// 502 or 504, so on a role lookup and on a send alike those are ErrUnavailable - a caller's "ask
// again" - whatever body they carry, and the error keeps the listener's reason because a person
// reads it.
// A 4xx is the listener's answer, never unavailable: that is the discriminating control.
func TestRoleAndSendReportAStartingListenerAsUnavailable(t *testing.T) {
	identity := sendIdentity(t)
	calls := map[string]func(*Client) error{
		"role": func(client *Client) error {
			_, err := client.Role(context.Background(), "legion-planner")
			return err
		},
		"send": func(client *Client) error {
			_, err := client.Send(context.Background(), SendInput{TargetSession: "s1", Message: "m", IdempotencyKey: "k"})
			return err
		},
	}
	for _, tc := range []struct {
		status      int
		body        string
		unavailable bool
		reason      string
	}{
		{status: http.StatusServiceUnavailable, body: `{"error":"service starting"}`, unavailable: true, reason: "service starting"},
		{status: http.StatusBadGateway, body: `{"error":"upstream connect error"}`, unavailable: true, reason: "upstream connect error"},
		{status: http.StatusGatewayTimeout, body: `{"error":"upstream timed out"}`, unavailable: true, reason: "upstream timed out"},
		{status: http.StatusServiceUnavailable, body: ``, unavailable: true, reason: "503"},
		{status: http.StatusBadRequest, body: `{"error":"message is required"}`, reason: "message is required"},
	} {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		for name, call := range calls {
			err := call(New(listener.URL, identity))
			if err == nil || errors.Is(err, ErrUnavailable) != tc.unavailable || !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("%s answered %d %s: err = %v, want ErrUnavailable %v carrying %q", name, tc.status, tc.body, err, tc.unavailable, tc.reason)
			}
			if errors.Is(err, ErrReceiptTimeout) || errors.Is(err, ErrNotFound) {
				t.Errorf("%s answered %d %s: err = %v, want neither a receipt timeout nor a missing session", name, tc.status, tc.body, err)
			}
		}
		listener.Close()
	}
}

func TestSessionPluginReadsOnlyTheRegisteredPluginAndVersion(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name, body      string
		plugin, version string
		status          int
		err             error
	}{
		{"current registry", `{"id":"s1","plugin":"@legion/stand-in","plugin_version":"1.2.3"}`, "@legion/stand-in", "1.2.3", http.StatusOK, nil},
		{"old registry", `{"id":"s1"}`, "", "", http.StatusOK, nil},
		{"missing", `{"error":"not found"}`, "", "", http.StatusNotFound, ErrNotFound},
		{"unavailable", `{"error":"not ready"}`, "", "", http.StatusServiceUnavailable, ErrUnavailable},
		{"invalid JSON", `{`, "", "", http.StatusOK, ErrUnavailable},
	} {
		t.Run(row.name, func(t *testing.T) {
			listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.EscapedPath() != "/v1/registry/s1" || r.URL.Query().Get("include") != "unresponsive" {
					t.Errorf("unexpected registry request %s %s", r.Method, r.URL)
				}
				w.WriteHeader(row.status)
				_, _ = w.Write([]byte(row.body))
			}))
			defer listener.Close()
			plugin, version, err := New(listener.URL).SessionPlugin(t.Context(), "s1")
			if !errors.Is(err, row.err) || plugin != row.plugin || version != row.version {
				t.Fatalf("SessionPlugin = %q %q (%v), want %q %q (%v)", plugin, version, err, row.plugin, row.version, row.err)
			}
		})
	}
}

// A per-session read is the question "is this session live, and how is it named", so the body it
// decodes is one row of GET /v1/sessions: the same fields, filled the same way. The listener may
// leave the id out of its own answer, and leaves a session with no roles or no capabilities
// without those keys; a caller comparing capabilities must not have to nil-check first.
func TestSessionDecodesTheListenerRowAndFillsWhatItOmits(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want Session
	}{
		{
			name: "a full row",
			body: `{"session_id":"s1","machine_id":"m1","host":"h1","dir":"/w/legion","port":9100,` +
				`"title":"planner","self_subscribed":true,"topics":["notifications.agent.s1"],` +
				`"roles":["legion-planner"],"capabilities":["aside","btw"],` +
				`"updated_at":1700000000000,"last_seen":1700000000001}`,
			want: Session{
				SessionID: "s1", Title: "planner", Dir: "/w/legion", MachineID: "m1", Host: "h1",
				Roles: []string{"legion-planner"}, Capabilities: []string{"aside", "btw"},
				LastSeen: 1700000000001, State: StateLive,
			},
		},
		{
			name: "a row naming neither the session nor any role or capability",
			body: `{"machine_id":"m1","host":"h1","dir":"/w/legion","title":"planner","last_seen":42}`,
			want: Session{
				SessionID: "s1", Title: "planner", Dir: "/w/legion", MachineID: "m1", Host: "h1",
				Roles: []string{}, Capabilities: []string{}, LastSeen: 42, State: StateLive,
			},
		},
		{
			// The answer INFRA-392 turns on: a session past the live window is a 200 with its
			// own state. A caller that read that 200 as a live session would keep calling a
			// stalled one live; one that read a missing row as death would retire a session
			// that is still working.
			name: "a row the listener names unresponsive",
			body: `{"session_id":"s1","title":"planner","state":"unresponsive","last_seen":1700000000002}`,
			want: Session{
				SessionID: "s1", Title: "planner", Roles: []string{}, Capabilities: []string{},
				LastSeen: 1700000000002, State: StateUnresponsive,
			},
		},
	} {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/registry/s1" || r.Method != http.MethodGet {
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			}
			if got := r.Header.Get("Authorization"); got != "Bearer listener-token" {
				t.Errorf("Authorization = %q, want Bearer listener-token", got)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(tc.body))
		}))
		session, err := New(listener.URL, WithToken("listener-token")).Session(context.Background(), "s1")
		listener.Close()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !reflect.DeepEqual(session, tc.want) {
			t.Fatalf("%s: session = %#v, want %#v", tc.name, session, tc.want)
		}
	}
}

// The two answers Session must never confuse are "the listener holds no record under that id" -
// which ends a caller's wait - and "the listener could not say", which only means ask again. A
// 400 (an id outside nats.go's key alphabet, or holding an empty token) and a 413 (one too long)
// are the first: NATS refuses such an id as a key, so no session ever registered under it. Every
// other status, and a 200 whose body does not decode, are the second, and a 503 carries the
// listener's own reason because a person reads it.
func TestSessionSeparatesNoRecordFromNoAnswer(t *testing.T) {
	const busSilent = "envoy: the message bus did not answer: context deadline exceeded"
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   error
		reason string
	}{
		{name: "unknown session", status: http.StatusNotFound, body: `{"error":"no live session s1"}`, want: ErrNotFound},
		{name: "id NATS refuses as a key", status: http.StatusBadRequest, body: `{"error":"session_id is invalid"}`, want: ErrNotFound},
		{name: "id too long for a key", status: http.StatusRequestEntityTooLarge, body: `{"error":"session_id is too long"}`, want: ErrNotFound},
		{name: "the bus did not answer", status: http.StatusServiceUnavailable, body: `{"error":"` + busSilent + `"}`,
			want: ErrUnavailable, reason: busSilent},
		{name: "the listener broke", status: http.StatusInternalServerError, body: ``, want: ErrUnavailable},
		{name: "a body that does not decode", status: http.StatusOK, body: `{"session_id":`, want: ErrUnavailable},
	} {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		_, err := New(listener.URL).Session(context.Background(), "s1")
		listener.Close()
		if !errors.Is(err, tc.want) {
			t.Fatalf("%s (%d): err = %v, want %v", tc.name, tc.status, err, tc.want)
		}
		if tc.reason != "" && !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("%s (%d): err = %q, want it to carry the listener's reason %q", tc.name, tc.status, err, tc.reason)
		}
	}
}

// A listener that cannot be reached at all says nothing about the session either, so it is the
// same "ask again" a 503 is - never grounds to call the session gone.
func TestSessionReportsAnUnreachableListenerAsUnavailable(t *testing.T) {
	closed := "http://" + testport.Refused(t)

	if _, err := New(closed).Session(context.Background(), "s1"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("refused: err = %v, want ErrUnavailable", err)
	} else if errors.Is(err, ErrNotFound) {
		t.Fatalf("refused: err = %v, want it not to read as a missing session", err)
	}
}

// Every session read asks for the unresponsive sessions too. A listener answers the live ones
// alone unless it is asked (dispatch://INFRA-392), so a read that leaves the selector off reads
// a stalled session as no session at all: its issue claim looks free, its role looks unheld and
// a message aimed at it is refused. The stub here answers only when asked, exactly as the
// listener does.
func TestEverySessionReadAsksForTheUnresponsiveSessionsToo(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("include") != "unresponsive" {
			// The live-only answer: the stalled session is simply not in it.
			switch r.URL.Path {
			case "/v1/sessions":
				_, _ = w.Write([]byte(`[]`))
			default:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"error":"no live session s1","reason":"holder_lapsed"}`))
			}
			return
		}
		switch r.URL.Path {
		case "/v1/sessions":
			_, _ = w.Write([]byte(`[{"session_id":"s1","title":"planner","state":"unresponsive","last_seen":42}]`))
		case "/v1/registry/s1":
			_, _ = w.Write([]byte(`{"session_id":"s1","title":"planner","state":"unresponsive","last_seen":42}`))
		case "/v1/roles/legion-planner":
			_, _ = w.Write([]byte(`{"role":"legion-planner","holder":"s1","title":"planner","holder_state":"unresponsive","last_seen":42}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer listener.Close()
	client := New(listener.URL)

	sessions, err := client.Sessions(context.Background())
	if err != nil {
		t.Fatalf("list sessions: %v", err)
	}
	if len(sessions) != 1 || sessions[0].State != StateUnresponsive || sessions[0].LastSeen != 42 {
		t.Fatalf("sessions = %#v, want the unresponsive session listed with its last_seen", sessions)
	}
	session, err := client.Session(context.Background(), "s1")
	if err != nil {
		t.Fatalf("read session s1: %v", err)
	}
	if session.State != StateUnresponsive || session.LastSeen != 42 {
		t.Fatalf("session = %#v, want it unresponsive with its last_seen", session)
	}
	// A role answer names the holder's state as holder_state, and a holder that is only
	// unresponsive still holds the role: the caller delivers to it and the message waits.
	holder, err := client.Role(context.Background(), "legion-planner")
	if err != nil {
		t.Fatalf("resolve role: %v", err)
	}
	if holder.SessionID != "s1" || holder.State != StateUnresponsive || holder.LastSeen != 42 {
		t.Fatalf("holder = %#v, want session s1 unresponsive with its last_seen", holder)
	}
}

// Only the delivery's read asks for stopped sessions (INFRA-626). The registry route answers a
// session it knows by its record alone 200 with state stopped when the include list names
// stopped, and 404 otherwise; Session, Sessions and Role keep the list without it, so an issue
// claim's holder, the route roster and role resolution never read a stopped session as one that
// holds anything, while SessionIncludingStopped finds it, with what its record holds.
func TestOnlyTheDeliveryReadAsksForStoppedSessions(t *testing.T) {
	var mu sync.Mutex
	queries := map[string][]string{}
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries[r.URL.Path] = append(queries[r.URL.Path], r.URL.RawQuery)
		mu.Unlock()
		switch {
		case r.URL.Path == "/v1/sessions":
			_, _ = w.Write([]byte(`[]`))
		case r.URL.Path == "/v1/registry/s1" && r.URL.Query().Get("include") == "unresponsive,stopped":
			_, _ = w.Write([]byte(`{"session_id":"s1","state":"stopped","last_seen":42,"title":"planner","capabilities":["steer"],"topics":["t"]}`))
		case r.URL.Path == "/v1/roles/legion-planner":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no live holder for role legion-planner"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":"no live session s1","state":"gone"}`))
		}
	}))
	defer listener.Close()
	client := New(listener.URL)
	ctx := context.Background()

	if sessions, err := client.Sessions(ctx); err != nil || len(sessions) != 0 {
		t.Fatalf("Sessions = %#v, %v; want none", sessions, err)
	}
	if _, err := client.Session(ctx, "s1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Session(s1) error = %v, want ErrNotFound: a stopped session is no registry entry", err)
	}
	if _, err := client.Role(ctx, "legion-planner"); err == nil {
		t.Fatal("Role resolved a holder for a role nobody running holds")
	}
	stopped, err := client.SessionIncludingStopped(ctx, "s1")
	if err != nil {
		t.Fatalf("SessionIncludingStopped(s1): %v", err)
	}
	if stopped.SessionID != "s1" || stopped.State != StateStopped || stopped.LastSeen != 42 || stopped.Title != "planner" ||
		!reflect.DeepEqual(stopped.Capabilities, []string{"steer"}) || stopped.Roles == nil || len(stopped.Roles) != 0 {
		t.Fatalf("SessionIncludingStopped(s1) = %#v, want the record: stopped, last seen 42, planner, steer, no roles", stopped)
	}

	mu.Lock()
	defer mu.Unlock()
	want := map[string][]string{
		"/v1/sessions":             {"include=unresponsive"},
		"/v1/registry/s1":          {"include=unresponsive", "include=unresponsive,stopped"},
		"/v1/roles/legion-planner": {"include=unresponsive"},
	}
	if !reflect.DeepEqual(queries, want) {
		t.Fatalf("queries = %#v, want %#v", queries, want)
	}
}

// A send's answer says what the listener did with the message - handed to a connected session,
// or stored for a stopped one - and a send asks connected_only only when its input sets it, so
// every other send's body leaves the field out.
func TestSendCarriesTheListenersStateAndAsksConnectedOnlyWhenSet(t *testing.T) {
	for _, tc := range []struct {
		name          string
		connectedOnly bool
		answer        string
		wantState     string
	}{
		{name: "a send to a stopped session", answer: `{"event_id":"e1","recipient":"s1","recipient_state":"gone","state":"stopped","last_seen":42}`, wantState: SendStateStopped},
		{name: "a switch to a connected session", connectedOnly: true, answer: `{"event_id":"e2","recipient":"s1","recipient_state":"live","state":"connected"}`, wantState: SendStateConnected},
		{name: "a listener that predates the field", answer: `{"event_id":"e3","recipient":"s1"}`, wantState: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Errorf("decode the send: %v", err)
				}
				if asked, present := body["connected_only"]; present != tc.connectedOnly || (present && asked != true) {
					t.Errorf("connected_only in the body = %v (present %v), want present only when set", asked, present)
				}
				_, _ = w.Write([]byte(tc.answer))
			}))
			defer listener.Close()
			result, err := New(listener.URL, sendIdentity(t)).Send(context.Background(), SendInput{
				TargetSession: "s1", Message: "body", IdempotencyKey: "k", ConnectedOnly: tc.connectedOnly,
			})
			if err != nil {
				t.Fatalf("send: %v", err)
			}
			if result.State != tc.wantState {
				t.Fatalf("state = %q, want %q", result.State, tc.wantState)
			}
		})
	}
}

// The successors of a session are the listener's list and the principal it names them for, read
// from GET /v1/sessions/<session_id>/successors. A 5xx, a listener outage from in front of it (a
// 408 or a 429, listenerwire.Outage), a body that does not decode and a listener that cannot be
// reached are ErrUnavailable: who replaced the session was not read, so a proxy that timed the
// request out or limited it reads as "ask again". Any other status is the listener's own answer
// and is not ErrUnavailable: a listener that predates the route answers its GET 405 through the
// session delete route, and a 403 or a 404 names no successor either.
func TestSuccessorsReadsTheListenersListAndTellsAnUnansweredRead(t *testing.T) {
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/v1/sessions/ses-old/successors" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
		}
		_, _ = w.Write([]byte(`{"session_id":"ses-old","principal":"ada@example.com","successors":["ses-a","ses-b"]}`))
	}))
	defer listener.Close()
	successors, err := New(listener.URL).Successors(context.Background(), "ses-old")
	if err != nil || !slices.Equal(successors.Successors, []string{"ses-a", "ses-b"}) || successors.Principal != "ada@example.com" {
		t.Fatalf("Successors = %+v, %v; want [ses-a ses-b] for ada@example.com", successors, err)
	}

	for _, tc := range []struct {
		status      int
		body        string
		unavailable bool
		reason      string
	}{
		{http.StatusServiceUnavailable, `{"error":"envoy: the message bus did not answer: timeout"}`, true, "did not answer"},
		{http.StatusInternalServerError, `{"error":"envoy: broken"}`, true, "broken"},
		{http.StatusOK, `{"successors":`, true, "decode"},
		{http.StatusRequestTimeout, `<html>408 Request Timeout</html>`, true, "408"},
		{http.StatusTooManyRequests, `{"error":"slow down"}`, true, "slow down"},
		{http.StatusMethodNotAllowed, `{"error":"method not allowed"}`, false, "405"},
		{http.StatusForbidden, `{"error":"forbidden"}`, false, "it names no successor"},
		{http.StatusNotFound, ``, false, "it names no successor"},
	} {
		answering := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		successors, err := New(answering.URL).Successors(context.Background(), "ses-old")
		answering.Close()
		if err == nil || errors.Is(err, ErrUnavailable) != tc.unavailable || successors.Successors != nil || successors.Principal != "" || !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("Successors on a %d %s = %+v, %v; want an error carrying %q, ErrUnavailable %t", tc.status, tc.body, successors, err, tc.reason, tc.unavailable)
		}
	}
	if _, err := New("http://"+testport.Refused(t)).Successors(context.Background(), "ses-old"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Successors on an unreachable listener: %v, want ErrUnavailable", err)
	}
}

// Only what says the listener could not answer now - no connection, or an outage status (a 408 or
// a 429 from something in front of it, a 502, 503 or 504, any other 5xx but the listener's own 500,
// listenerwire.FaultStatus) - is ErrUnreachable, the failure a sender may wait out; a status the
// listener chose (a 401 for a token it refuses, a 403, its 500) and an answer that does not decode
// are its answer, which asking again repeats. ErrUnreachable is ErrUnavailable too, with the same
// text, so a caller that asks only for ErrUnavailable reads a take-over exactly as before.
func TestOnlyATakeOverIsUnreachable(t *testing.T) {
	identity := sendIdentity(t)
	calls := map[string]func(*Client) error{
		"session": func(client *Client) error {
			_, err := client.Session(context.Background(), "s1")
			return err
		},
		"role": func(client *Client) error {
			_, err := client.Role(context.Background(), "legion-planner")
			return err
		},
		"send": func(client *Client) error {
			_, err := client.Send(context.Background(), SendInput{TargetSession: "s1", Message: "m", IdempotencyKey: "k"})
			return err
		},
	}
	closed := "http://" + testport.Refused(t)
	for name, call := range calls {
		err := call(New(closed, identity))
		if !errors.Is(err, ErrUnreachable) || !errors.Is(err, ErrUnavailable) ||
			!strings.HasPrefix(err.Error(), "envoy listener unavailable: ") {
			t.Errorf("%s refused: err = %v, want ErrUnreachable and ErrUnavailable with ErrUnavailable's text", name, err)
		}
	}
	for _, tc := range []struct {
		status      int
		body        string
		unreachable bool
	}{
		{status: http.StatusServiceUnavailable, body: `{"error":"service starting"}`, unreachable: true},
		{status: http.StatusBadGateway, body: ``, unreachable: true},
		{status: http.StatusGatewayTimeout, body: `{"error":"upstream timed out"}`, unreachable: true},
		{status: http.StatusRequestTimeout, body: `<html>408 Request Timeout</html>`, unreachable: true},
		{status: http.StatusRequestTimeout, body: `{"error":"request timed out"}`, unreachable: true},
		{status: http.StatusTooManyRequests, body: `<html>429 Too Many Requests</html>`, unreachable: true},
		{status: http.StatusNotImplemented, body: ``, unreachable: true},
		{status: http.StatusHTTPVersionNotSupported, body: `{"error":"HTTP version not supported"}`, unreachable: true},
		{status: 599, body: ``, unreachable: true},
		{status: http.StatusUnauthorized, body: `{"error":"unauthorized"}`},
		{status: http.StatusUnauthorized, body: ``},
		{status: http.StatusForbidden, body: `{"error":"forbidden"}`},
		{status: http.StatusInternalServerError, body: ``},
		{status: http.StatusInternalServerError, body: `{"error":"envoy: the claim record of role legion-planner is unreadable: …"}`},
		{status: http.StatusOK, body: `{"session_id":`},
	} {
		listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		for name, call := range calls {
			err := call(New(listener.URL, identity))
			if err == nil || errors.Is(err, ErrUnreachable) != tc.unreachable {
				t.Errorf("%s answered %d %s: err = %v, want ErrUnreachable %v", name, tc.status, tc.body, err, tc.unreachable)
			}
			if tc.unreachable && !errors.Is(err, ErrUnavailable) {
				t.Errorf("%s answered %d %s: err = %v, want it ErrUnavailable too", name, tc.status, tc.body, err)
			}
		}
		listener.Close()
	}
}

// A listener URL that carries a made-up token as its user name or in its query, with nothing
// listening: no call's error holds any part of the token, though net/http's error quotes the
// request URL with only a password masked, and each is still ErrUnavailable and ErrUnreachable.
// Boot refuses such an ENVOY_URL; the client prints none of it all the same, since the API answers
// a listener failure with this error's text (503 ENVOY_UNAVAILABLE, 502 ENVOY_UNSUBSCRIBE_FAILED).
func TestNoListenerCallPrintsATokenInTheListenersURL(t *testing.T) {
	const token = "madeUpEnvoyToken0123"
	identity := sendIdentity(t)
	refused := testport.Refused(t)
	calls := map[string]func(*Client) error{
		"sessions": func(client *Client) error {
			_, err := client.Sessions(context.Background())
			return err
		},
		"session": func(client *Client) error {
			_, err := client.Session(context.Background(), "s1")
			return err
		},
		"interests": func(client *Client) error {
			_, err := client.ListInterests(context.Background(), "")
			return err
		},
		"unsubscribe": func(client *Client) error {
			_, err := client.Unsubscribe(context.Background(), "s1", []string{"notifications.issue.x"})
			return err
		},
		"send": func(client *Client) error {
			_, err := client.Send(context.Background(), SendInput{TargetSession: "s1", Message: "m", IdempotencyKey: "k"})
			return err
		},
	}
	for form, listenerURL := range map[string]string{
		"a token as the user name": "http://" + token + "@" + refused,
		"a token in the query":     "http://" + refused + "?token=" + token,
	} {
		for name, call := range calls {
			err := call(New(listenerURL, identity))
			if !errors.Is(err, ErrUnavailable) || !errors.Is(err, ErrUnreachable) {
				t.Fatalf("%s, %s: err = %v, want ErrUnavailable and ErrUnreachable", form, name, err)
			}
			if strings.Contains(err.Error(), token[:10]) {
				t.Errorf("%s, %s: err = %q, which holds part of the token", form, name, err)
			}
		}
	}
}
