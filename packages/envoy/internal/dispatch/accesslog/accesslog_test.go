package accesslog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog/accesslogtest"
	"github.com/sjawhar/envoy/internal/logtest"
)

// lockedBuffer is a log sink a handler's goroutines may write while the test reads it.
type lockedBuffer = logtest.Buffer

// capture sends the default logger's lines to a buffer for the test's lifetime.
func capture(t *testing.T) *lockedBuffer {
	t.Helper()
	logged := &lockedBuffer{}
	logtest.SetDefault(t, slog.NewTextHandler(logged, nil))
	return logged
}

// line is the one access-log line logged holds.
func line(t *testing.T, logged *lockedBuffer) string {
	t.Helper()
	lines := accesslogtest.Lines(logged.String())
	if len(lines) != 1 {
		t.Fatalf("want one access-log line, got %d:\n%s", len(lines), strings.Join(lines, "\n"))
	}
	return lines[0]
}

// accesslogtest, which these tests read the line through, holds its own copy of Message, since
// it cannot import this package: the two are one text.
func TestTheLinesReaderMatchesTheLinesMessage(t *testing.T) {
	if accesslogtest.Message != Message {
		t.Fatalf("accesslogtest.Message = %q, want accesslog.Message %q", accesslogtest.Message, Message)
	}
}

func carries(t *testing.T, got string, want ...string) {
	t.Helper()
	for _, w := range want {
		if !strings.Contains(got, w) {
			t.Errorf("access-log line %q does not carry %q", got, w)
		}
	}
}

// A handler that panics, as an artifact download aborts with http.ErrAbortHandler when its store
// fails mid-stream, still writes its line, marked aborted, and the panic still reaches net/http.
func TestAPanickingHandlerStillWritesItsLine(t *testing.T) {
	logged := capture(t)
	handler := Handler("/api/v1/artifacts/{id}/files", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Note(r.Context(), KindUser, "alice")
		_, _ = w.Write([]byte("partial"))
		panic(http.ErrAbortHandler)
	}))
	func() {
		defer func() {
			if recovered := recover(); recovered != http.ErrAbortHandler {
				t.Fatalf("the panic reaching net/http = %v, want http.ErrAbortHandler", recovered)
			}
		}()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/artifacts/x/files", nil))
	}()
	carries(t, line(t, logged), `caller_kind=user`, `caller=alice`, `status=200`, `bytes=7`, `aborted=true`)
}

// A handler that panics before it writes anything is logged as 500, though the client gets a
// closed connection rather than a status.
func TestAHandlerThatPanicsBeforeWritingIsLoggedAsA500(t *testing.T) {
	logged := capture(t)
	handler := Handler("/r", http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("boom") }))
	func() {
		defer func() { _ = recover() }()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	}()
	carries(t, line(t, logged), `status=500`, `aborted=true`)
}

// A request that completes carries no aborted field.
func TestACompletedRequestIsNotMarkedAborted(t *testing.T) {
	logged := capture(t)
	Handler("/r", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	if got := line(t, logged); strings.Contains(got, "aborted") {
		t.Fatalf("access-log line %q is marked aborted", got)
	}
}

// A request that waits on nothing writes its four timings as 0: they are on every line, right
// after bytes and before the fields a line may leave out, so status, elapsed_ms and bytes stay
// next to each other.
func TestARequestThatWaitsOnNothingWritesItsTimingsAsZero(t *testing.T) {
	logged := capture(t)
	Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Note(r.Context(), KindSharedToken, "")
		Note(r.Context(), KindSession, "session-0123456789abcdef")
		_, _ = w.Write([]byte("hello"))
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	got := line(t, logged)
	if read := accesslogtest.Timings(t, got); read != [4]int64{} {
		t.Fatalf("a request that waited on nothing wrote db_ms, db_calls, db_wait_ms and roster_wait_ms %v, want all 0", read)
	}
	carries(t, got, ` bytes=5 db_ms=0 db_calls=0 db_wait_ms=0 roster_wait_ms=0 credential=shared-token`)
}

// The line writes what its request's Timing was given, from any goroutine of the request: each sum
// is kept in nanoseconds and cut to milliseconds once, so eight adds of 1.5 ms write 12, where
// eight cuts would write 8. A context that carries no line, the server's own or one Detached masks,
// has no Timing, and an add to that nil Timing reaches no line.
func TestTheLineSumsWhatItsTimingWasGivenFromEveryGoroutine(t *testing.T) {
	logged := capture(t)
	if TimingOf(context.Background()) != nil {
		t.Fatal("a context no request made has a Timing")
	}
	Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if TimingOf(Detached(r.Context())) != nil {
			t.Error("a detached context has its request's Timing")
		}
		var adds sync.WaitGroup
		for range 8 {
			adds.Go(func() {
				timing := TimingOf(r.Context())
				timing.AddDatabase(1500*time.Microsecond, 2)
				timing.AddPoolWait(1250 * time.Microsecond)
				timing.AddRosterWait(750 * time.Microsecond)
			})
		}
		adds.Wait()
		TimingOf(Detached(r.Context())).AddDatabase(time.Second, 1)
		TimingOf(context.Background()).AddRosterWait(time.Second)
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	if read, want := accesslogtest.Timings(t, line(t, logged)), [4]int64{12, 16, 10, 6}; read != want {
		t.Fatalf("db_ms, db_calls, db_wait_ms and roster_wait_ms = %v, want %v", read, want)
	}
}

// unwrapping is a writer layer that hands its writer on through Unwrap, as api's layers do.
type unwrapping struct{ http.ResponseWriter }

func (u unwrapping) Unwrap() http.ResponseWriter { return u.ResponseWriter }

// hiding is a writer layer that hides what it wraps, as api.keyedAnswer does.
type hiding struct{ http.ResponseWriter }

// A request whose own context its client ended is marked closed through every layer that unwraps
// to the recorder, and its line reads 499 in place of the 500 its handler answered, which the
// client is still sent. A request whose context is live, or ended at a deadline rather than by
// its client, and a writer that hides the recorder, are not marked, and their lines keep the 500.
func TestARequestItsClientClosedIsLoggedAs499(t *testing.T) {
	for _, test := range []struct {
		name   string
		end    func(ctx context.Context) context.Context
		wrap   func(http.ResponseWriter) http.ResponseWriter
		marked bool
	}{
		{name: "its client closed it, through a layer that unwraps", end: func(ctx context.Context) context.Context {
			closed, closeClient := context.WithCancel(ctx)
			closeClient()
			return closed
		}, wrap: func(w http.ResponseWriter) http.ResponseWriter { return unwrapping{w} }, marked: true},
		{name: "its context is live", end: func(ctx context.Context) context.Context { return ctx },
			wrap: func(w http.ResponseWriter) http.ResponseWriter { return unwrapping{w} }},
		{name: "its context reached a deadline", end: func(ctx context.Context) context.Context {
			ended, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
			t.Cleanup(cancel)
			return ended
		}, wrap: func(w http.ResponseWriter) http.ResponseWriter { return unwrapping{w} }},
		{name: "its client closed it, behind a layer that hides the recorder", end: func(ctx context.Context) context.Context {
			closed, closeClient := context.WithCancel(ctx)
			closeClient()
			return closed
		}, wrap: func(w http.ResponseWriter) http.ResponseWriter { return hiding{w} }},
	} {
		t.Run(test.name, func(t *testing.T) {
			logged := capture(t)
			marked := false
			response := httptest.NewRecorder()
			Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				marked = MarkClosedByClient(test.wrap(w))
				w.WriteHeader(http.StatusInternalServerError)
			})).ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/r", nil).WithContext(test.end(context.Background())))
			if marked != test.marked {
				t.Errorf("MarkClosedByClient = %v, want %v", marked, test.marked)
			}
			want := "status=500 "
			if test.marked {
				want = "status=499 "
			}
			carries(t, line(t, logged), " "+want)
			if response.Code != http.StatusInternalServerError {
				t.Errorf("the client was sent %d, want the 500 the handler wrote", response.Code)
			}
		})
	}
}

// ClosedByClient takes a failure as the client's closing only when the failure is the request's
// own cancel and the client ended the request: its line then reads 499 and one debug line stands
// for it. Any other failure that reaches a request its client also ended - a dependency's answer
// that landed with the close - keeps the status its handler writes, and no debug line.
// MarkedClosedByClient reads that same mark off the request's context, so a reader beside the
// line (a search's record) names the line's status: false before the mark, and after it exactly
// what the line says; false too for a context no request made and one Detached masks.
func TestClosedByClientIsOnlyTheClientsOwnCancel(t *testing.T) {
	if MarkedClosedByClient(context.Background()) {
		t.Error("MarkedClosedByClient of a context no request made = true, want false")
	}
	for _, test := range []struct {
		name   string
		err    error
		closed bool
	}{
		{"the request's own cancel", fmt.Errorf("read the store: %w", context.Canceled), true},
		{"a dependency's failure", errors.New("the store answered 500"), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			logged := &lockedBuffer{}
			logtest.SetDefault(t, slog.NewTextHandler(logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
			ended, closeClient := context.WithCancel(context.Background())
			closeClient()
			closed, before, after, detached := false, false, false, false
			Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				before = MarkedClosedByClient(r.Context())
				closed = ClosedByClient(w, test.err)
				w.WriteHeader(http.StatusBadGateway)
				after, detached = MarkedClosedByClient(r.Context()), MarkedClosedByClient(Detached(r.Context()))
			})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil).WithContext(ended))
			want, debug := "status=502 ", 0
			if test.closed {
				want, debug = "status=499 ", 1
			}
			if closed != test.closed {
				t.Errorf("ClosedByClient = %v, want %v", closed, test.closed)
			}
			if before || after != test.closed || detached {
				t.Errorf("MarkedClosedByClient before the mark, after it and on a detached context = %v, %v, %v, want false, %v, false",
					before, after, detached, test.closed)
			}
			carries(t, line(t, logged), " "+want)
			if got := strings.Count(logged.Lines(closedByClientMessage), "\n"); got != debug {
				t.Errorf("%d debug lines %q, want %d", got, closedByClientMessage, debug)
			}
		})
	}
}

// writerWithoutReadFrom is a response writer with no ReadFrom of its own.
type writerWithoutReadFrom struct {
	header http.Header
	body   bytes.Buffer
}

func (w *writerWithoutReadFrom) Header() http.Header         { return w.header }
func (w *writerWithoutReadFrom) Write(p []byte) (int, error) { return w.body.Write(p) }
func (w *writerWithoutReadFrom) WriteHeader(int)             {}

// A body streamed with io.Copy counts its bytes even when the server's writer has no ReadFrom.
func TestACopiedBodyIsCountedWithoutTheServersReadFrom(t *testing.T) {
	logged := capture(t)
	w := &writerWithoutReadFrom{header: http.Header{}}
	Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.Copy(w, strings.NewReader("twelve bytes"))
	})).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/r", nil))
	if w.body.String() != "twelve bytes" {
		t.Fatalf("the response body = %q", w.body.String())
	}
	carries(t, line(t, logged), `bytes=12`, `status=200`)
}

// A caller resolved on a detached context names no one, so a heartbeat that resolves only the
// bearer's credential leaves the session the request named on the line.
func TestADetachedResolutionLeavesTheLinesCaller(t *testing.T) {
	logged := capture(t)
	Handler("/ws/doc/{room}", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Note(r.Context(), KindSharedToken, "")
		Note(r.Context(), KindSession, "session-0123456789abcdef")
		Note(Detached(r.Context()), KindSharedToken, "")
		Note(Detached(context.Background()), KindUser, "nobody")
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/ws/doc/x", nil))
	carries(t, line(t, logged), `caller_kind=session`, `caller=session-0123456789abcdef`)
}

// A session named after a bearer credential keeps that credential on the line, since the session
// id is text the caller wrote; a request naming no session carries no credential field.
func TestASessionKeepsTheCredentialThatNamedIt(t *testing.T) {
	for name, test := range map[string]struct {
		first, firstID string
		session        bool
		want           []string
		absent         string
	}{
		"personal token":    {first: KindToken, firstID: "ada@example.com", session: true, want: []string{`caller_kind=session`, `credential=token:ada@example.com`}},
		"service":           {first: KindService, firstID: "system:serviceaccount:ns:sa", session: true, want: []string{`caller_kind=session`, `credential=service:system:serviceaccount:ns:sa`}},
		"shared token":      {first: KindSharedToken, session: true, want: []string{`caller_kind=session`, `credential=shared-token`}},
		"token, no session": {first: KindToken, firstID: "ada@example.com", want: []string{`caller_kind=token`, `caller=ada@example.com`}, absent: "credential="},
	} {
		t.Run(name, func(t *testing.T) {
			logged := capture(t)
			Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				Note(r.Context(), test.first, test.firstID)
				if test.session {
					Note(r.Context(), KindSession, "session-0123456789abcdef")
				}
			})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
			got := line(t, logged)
			carries(t, got, test.want...)
			if test.absent != "" && strings.Contains(got, test.absent) {
				t.Fatalf("access-log line %q carries %q", got, test.absent)
			}
		})
	}
}

// The line names the address the load balancer saw and the user agent, so callers sharing one
// credential can still be told apart; it keeps the path escaped and never its query string.
func TestTheLineNamesTheAddressAndUserAgentAndKeepsThePathEscaped(t *testing.T) {
	logged := capture(t)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/issues/a%2Fb%3Ftoken%3Dsecret?q=hidden-query", nil)
	request.Header.Set("X-Forwarded-For", "198.51.100.7, 203.0.113.9")
	request.Header.Set("User-Agent", "dispatch-cli/1.0")
	Handler("/api/v1/issues/{key}", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), request)
	got := line(t, logged)
	carries(t, got, `path=/api/v1/issues/a%2Fb%3Ftoken%3Dsecret `, `address=203.0.113.9`, `peer=192.0.2.1 `, `user_agent=dispatch-cli/1.0`)
	for _, forbidden := range []string{"hidden-query", "token=secret"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("access-log line %q carries %q", got, forbidden)
		}
	}
}

// The line names the Host the request was sent to as the client wrote it, its case and its port
// kept, so an operator reads which of the server's addresses each caller uses, and a Host is the
// caller's own text, so the line keeps at most fieldBytes of it.
func TestTheLineNamesTheHostAsWritten(t *testing.T) {
	long := strings.Repeat("h", 4*fieldBytes) + ".example.test"
	for _, row := range []struct{ name, host, want string }{
		{"a mixed-case host", "B.Example.Test", "B.Example.Test"},
		{"a host with a port", "b.example.test:8443", "b.example.test:8443"},
		{"a very long host", long, long[:fieldBytes]},
	} {
		t.Run(row.name, func(t *testing.T) {
			logged := capture(t)
			request := httptest.NewRequest(http.MethodGet, "/api/v1/whoami", nil)
			request.Host = row.host
			Handler("/api/v1/whoami", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
				ServeHTTP(httptest.NewRecorder(), request)
			got := line(t, logged)
			carries(t, got, ` host=`+row.want+` `)
		})
	}
}

// A request refused before any route read it writes the line every request writes, under the
// route RefusedRoute, with what its refusal answered, and with the connection's own address: the
// X-Forwarded-For that would name another is the header the refusal is about.
func TestARefusedRequestWritesTheLineWithTheConnectionsAddress(t *testing.T) {
	logged := capture(t)
	request := httptest.NewRequest(http.MethodPost, "/api/v1/issues", nil)
	request.Host = "B.Example.Test:8443"
	request.RemoteAddr = "127.0.0.1:40000"
	request.Header.Set("X-Forwarded-For", "198.51.100.8")
	request.Header.Set("User-Agent", "dispatch-cli/1.0")
	response := httptest.NewRecorder()
	Refused(response, request, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, "refused")
	})
	if response.Code != http.StatusBadRequest || response.Body.String() != "refused" {
		t.Fatalf("the refusal answered %d %q, want the 400 it wrote", response.Code, response.Body.String())
	}
	got := line(t, logged)
	carries(t, got, `method=POST`, `route=`+RefusedRoute+` `, `path=/api/v1/issues `, `caller_kind=anonymous`, `host=B.Example.Test:8443 `,
		`address=127.0.0.1 `, `peer=127.0.0.1 `, `user_agent=dispatch-cli/1.0`, `status=400`, `bytes=7`)
	if strings.Contains(got, "198.51.100.8") {
		t.Fatalf("a refused request's line %q names the address its X-Forwarded-For wrote", got)
	}
}

// A search's line names the keyed hash and the shape it noted, the last noting winning, as a
// broadened second run replaces the first run's shape; a search noted on a detached context names
// nothing on the line.
func TestASearchsLineNamesTheKeyAndShapeItNoted(t *testing.T) {
	logged := capture(t)
	Handler("/api/v1/search", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		NoteSearch(r.Context(), "0123456789abcdef", "meaning-every")
		NoteSearch(r.Context(), "0123456789abcdef", "meaning-every+broadened")
		NoteSearch(Detached(r.Context()), "fedcba9876543210", "keyword")
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/search?q=hidden-query", nil))
	got := line(t, logged)
	carries(t, got, ` search_key=0123456789abcdef `, ` search_shape=meaning-every+broadened`)
	for _, forbidden := range []string{"fedcba9876543210", "search_shape=keyword", "hidden-query"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("access-log line %q carries %q", got, forbidden)
		}
	}
}

// A request that notes no search carries neither search field.
func TestARequestThatNotesNoSearchCarriesNoSearchField(t *testing.T) {
	logged := capture(t)
	Handler("/r", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	if got := line(t, logged); strings.Contains(got, "search_") {
		t.Fatalf("access-log line %q carries a search field", got)
	}
}

// The five Inbox fields go on the line of a signed-in person's request that answered 2xx and did
// not abort, each only where a handler set it: inbox_dismissed, inbox_state, inbox_page,
// inbox_gated and inbox_quoted, in that order, after every field the line writes today (the
// timings, the optional fields its request carries, and a write's 201 fields). A count set to 0 is
// written as 0, and a setter called again replaces what it set before. The request of a session,
// of a personal token and of a broker token, a refused or failed request, one whose handler
// panicked after it answered 200, and one its client closed (499) name none of the five, though
// each handler set every one.
func TestTheInboxFieldsAreWrittenOnlyOnAPersonsSuccessfulRequestThatSetThem(t *testing.T) {
	const route = "/api/v1/asks/{id}"
	const build = "/assets/index-inbox.js"
	every := func(ctx context.Context) {
		NoteInboxDismissed(ctx, 0)
		NoteInboxState(ctx, InboxStateUnread)
		NoteInboxPage(ctx, InboxPageFirst)
		NoteInboxGated(ctx, 0)
		NoteInboxQuoted(ctx, 0)
	}
	// optional notes every field a read's line may carry beside the timings.
	optional := func(ctx context.Context) {
		NoteDirectSend(ctx, "message-1", "envelope-1")
		NoteSearch(ctx, "0123456789abcdef", "keyword")
		NoteSearchFallback(ctx, "keyword-degraded")
		NoteCut(ctx, CutFromAsOf)
	}
	for _, row := range []struct {
		name           string
		kind           string
		status         int
		note           func(context.Context)
		panics, closed bool
		// before are fields the line carries ahead of the Inbox fields, and want is the run of
		// Inbox fields the line ends with; an empty want is none of the five.
		before []string
		want   string
	}{
		{name: "a person's 200, every field set with zero counts", kind: KindUser, status: http.StatusOK,
			note: func(ctx context.Context) { optional(ctx); every(ctx) },
			before: []string{" roster_wait_ms=0 ", " message_id=message-1 ", " envoy_envelope_id=envelope-1 ",
				" search_key=0123456789abcdef ", " search_shape=keyword ", " search_fallback=keyword-degraded ",
				" cut=as_of ", " web_build=" + build + " ", " request_id="},
			want: " inbox_dismissed=0 inbox_state=unread inbox_page=first inbox_gated=0 inbox_quoted=0"},
		{name: "a person's 201, the dismissed count alone", kind: KindUser, status: http.StatusCreated,
			note: func(ctx context.Context) {
				NoteFilePickerUpload(ctx, "artifact-1", 2)
				NoteDirectMessage(ctx, "message-2", true)
				NoteInboxDismissed(ctx, 3)
			},
			before: []string{" roster_wait_ms=0 ", " web_build=" + build + " ", " request_id=",
				" upload_source=" + contracts.DispatchFilePickerUploadSource + " artifact_id=artifact-1 artifact_version=2 ",
				" dispatch_message_id=message-2 message_source=" + contracts.DispatchLiveViewMessageSource + " "},
			want: " inbox_dismissed=3"},
		{name: "a person's 204, the state and the page alone", kind: KindUser, status: http.StatusNoContent,
			note: func(ctx context.Context) {
				NoteInboxState(ctx, InboxStateInbox)
				NoteInboxPage(ctx, InboxPageNext)
			},
			before: []string{" roster_wait_ms=0 "},
			want:   " inbox_state=inbox inbox_page=next"},
		{name: "a person's 200, each setter called twice", kind: KindUser, status: http.StatusOK,
			note: func(ctx context.Context) {
				NoteInboxDismissed(ctx, 4)
				NoteInboxState(ctx, InboxStateInbox)
				NoteInboxPage(ctx, InboxPageFirst)
				NoteInboxGated(ctx, 5)
				NoteInboxQuoted(ctx, 6)
				NoteInboxDismissed(ctx, 2)
				NoteInboxState(ctx, InboxStateDismissed)
				NoteInboxPage(ctx, InboxPageNext)
				NoteInboxGated(ctx, 1)
				NoteInboxQuoted(ctx, 0)
			},
			want: " inbox_dismissed=2 inbox_state=dismissed inbox_page=next inbox_gated=1 inbox_quoted=0"},
		{name: "a person's 200, nothing set", kind: KindUser, status: http.StatusOK, note: func(context.Context) {}},
		{name: "a session's 200", kind: KindSession, status: http.StatusOK, note: every},
		{name: "a personal token's 200", kind: KindToken, status: http.StatusOK, note: every},
		{name: "a broker token's 200", kind: KindBrokerToken, status: http.StatusOK, note: every},
		{name: "a person's 400", kind: KindUser, status: http.StatusBadRequest, note: every},
		{name: "a person's 404", kind: KindUser, status: http.StatusNotFound, note: every},
		{name: "a person's 500", kind: KindUser, status: http.StatusInternalServerError, note: every},
		{name: "a person's handler that panics after it answered 200", kind: KindUser, status: http.StatusOK, note: every, panics: true},
		{name: "a person's request its client closed", kind: KindUser, status: http.StatusOK, note: every, closed: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			logged := capture(t)
			ctx := context.Background()
			if row.closed {
				closed, closeClient := context.WithCancel(ctx)
				closeClient()
				ctx = closed
			}
			request := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/asks/fixture", nil)
			request.Header.Set(contracts.DispatchTimingHeader, "1")
			request.Header.Set(contracts.DispatchWebBuildHeader, build)
			handler := HandlerFunc(route, func(w http.ResponseWriter, r *http.Request) {
				Note(r.Context(), row.kind, "fixture")
				row.note(r.Context())
				if row.closed && !MarkClosedByClient(w) {
					t.Error("MarkClosedByClient = false for a request its client closed")
				}
				w.WriteHeader(row.status)
				if row.panics {
					panic(http.ErrAbortHandler)
				}
			})
			func() {
				defer func() {
					if recovered := recover(); recovered != nil && (!row.panics || recovered != http.ErrAbortHandler) {
						t.Fatalf("unexpected panic: %v", recovered)
					}
				}()
				handler.ServeHTTP(httptest.NewRecorder(), request)
			}()
			got := line(t, logged)
			status := row.status
			if row.closed {
				status = StatusClientClosed
			}
			carries(t, got, fmt.Sprintf(" status=%d ", status))
			if row.panics {
				carries(t, got, " aborted=true")
			}
			carries(t, got, row.before...)
			for _, name := range []string{"inbox_dismissed", "inbox_state", "inbox_page", "inbox_gated", "inbox_quoted"} {
				want := 0
				if strings.Contains(row.want, " "+name+"=") {
					want = 1
				}
				if count := strings.Count(got, " "+name+"="); count != want {
					t.Errorf("access-log line %q names %s %d times, want %d", got, name, count, want)
				}
			}
			if row.want != "" && !strings.HasSuffix(got, row.want) {
				t.Errorf("access-log line %q does not end with the Inbox fields %q", got, row.want)
			}
		})
	}
}

// timingResponseWriter keeps the headers of a 103 separately; httptest.ResponseRecorder treats
// it as final. It also offers ReadFrom as the server's writer does.
type timingResponseWriter struct {
	*httptest.ResponseRecorder
	early http.Header
}

func (w *timingResponseWriter) WriteHeader(status int) {
	if status == http.StatusEarlyHints {
		w.early = w.Header().Clone()
		return
	}
	w.ResponseRecorder.WriteHeader(status)
}

func (w *timingResponseWriter) ReadFrom(body io.Reader) (int64, error) {
	return io.Copy(w.ResponseRecorder, body)
}

func TestBrowserTimingIDJoinsOnlyEligiblePersonRequests(t *testing.T) {
	const suppliedID = "6b8adbc8-9422-4055-9250-4d858c646d17"
	const read = "/api/v1/asks/{id}"
	const write = "/api/v1/issues/{key}/comments"
	issued := make(map[string]bool)
	for _, tt := range []struct {
		name, method, route, kind string
		values                    []string
		status                    int
		replayed, want            bool
	}{
		{"read", http.MethodGet, read, KindUser, []string{"1"}, http.StatusOK, false, true},
		{"not modified", http.MethodGet, read, KindUser, []string{"1"}, http.StatusNotModified, false, true},
		{"write", http.MethodPost, write, KindUser, []string{"1"}, http.StatusCreated, false, true},
		{"not modified without opt-in", http.MethodGet, read, KindUser, nil, http.StatusNotModified, false, false},
		{"not modified without a person", http.MethodGet, read, KindAnonymous, []string{"1"}, http.StatusNotModified, false, false},
		{"not modified replay", http.MethodGet, read, KindUser, []string{"1"}, http.StatusNotModified, true, false},
		{"legacy header alone", http.MethodGet, read, KindUser, nil, http.StatusOK, false, false},
		{"raw text", http.MethodGet, read, KindUser, []string{"caller text"}, http.StatusOK, false, false},
		{"wrong value", http.MethodGet, read, KindUser, []string{"01"}, http.StatusOK, false, false},
		{"two values", http.MethodGet, read, KindUser, []string{"1", "1"}, http.StatusOK, false, false},
		{"combined values", http.MethodGet, read, KindUser, []string{"1, 1"}, http.StatusOK, false, false},
		{"unlisted route", http.MethodGet, "/api/v1/inbox", KindUser, []string{"1"}, http.StatusOK, false, false},
		{"wrong method", http.MethodPost, read, KindUser, []string{"1"}, http.StatusOK, false, false},
		{"session caller", http.MethodGet, read, KindSession, []string{"1"}, http.StatusOK, false, false},
		{"anonymous caller", http.MethodGet, read, KindAnonymous, []string{"1"}, http.StatusOK, false, false},
		{"failed read", http.MethodGet, read, KindUser, []string{"1"}, http.StatusNotFound, false, false},
		{"replayed write", http.MethodPost, write, KindUser, []string{"1"}, http.StatusCreated, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logged := capture(t)
			request := httptest.NewRequest(tt.method, "/fixture", nil)
			request.Header.Set(contracts.DispatchTimingIDHeader, suppliedID)
			for _, value := range tt.values {
				request.Header.Add(contracts.DispatchTimingHeader, value)
			}
			response := httptest.NewRecorder()
			HandlerFunc(tt.route, func(w http.ResponseWriter, r *http.Request) {
				if tt.kind != KindAnonymous {
					Note(r.Context(), tt.kind, "fixture")
				}
				if tt.replayed {
					w.Header().Set("Idempotency-Replayed", "?1")
				}
				w.WriteHeader(tt.status)
			}).ServeHTTP(response, request)
			result := response.Result()
			defer result.Body.Close()
			if result.StatusCode != tt.status {
				t.Errorf("response status = %d, want %d", result.StatusCode, tt.status)
			}
			got := line(t, logged)
			if strings.Contains(got, suppliedID) || strings.Contains(got, "caller text") {
				t.Fatalf("request header text reached the log: %s", got)
			}
			ids := result.Header.Values(contracts.DispatchTimingIDHeader)
			if !tt.want {
				if len(ids) != 0 || strings.Contains(got, " request_id=") {
					t.Fatalf("nonjoining request returned %q or logged a timing ID: %s", ids, got)
				}
				return
			}
			id := requireBrowserTimingID(t, ids, got)
			if id == suppliedID || issued[id] {
				t.Fatalf("fresh request reused timing ID %q", id)
			}
			issued[id] = true
		})
	}
}

func requireBrowserTimingID(t *testing.T, ids []string, logged string) string {
	t.Helper()
	if len(ids) != 1 {
		t.Fatalf("response timing IDs = %q, want one", ids)
	}
	id, err := uuid.Parse(ids[0])
	if err != nil || id.Version() != 4 || id.String() != ids[0] {
		t.Fatalf("response timing ID %q is not a canonical v4 UUID", ids[0])
	}
	if strings.Count(logged, " request_id=") != 1 {
		t.Fatalf("want one timing ID in the request log: %s", logged)
	}
	carries(t, logged, " request_id="+ids[0])
	return ids[0]
}

func TestBrowserTimingIDFollowsTheFinalResponse(t *testing.T) {
	for _, tt := range []struct {
		name      string
		write     func(http.ResponseWriter, context.CancelFunc)
		status    int
		published bool
		joined    bool
	}{
		{"early hints then explicit success", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusEarlyHints)
			w.WriteHeader(http.StatusCreated)
			w.WriteHeader(http.StatusNoContent)
		}, http.StatusCreated, true, true},
		{"early hints then implicit write", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusEarlyHints)
			_, _ = w.Write([]byte("answer"))
		}, http.StatusOK, true, true},
		{"early hints then failure", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusEarlyHints)
			w.WriteHeader(http.StatusNotFound)
		}, http.StatusNotFound, false, false},
		{"switching protocols is final", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusSwitchingProtocols)
			w.WriteHeader(http.StatusOK)
		}, http.StatusSwitchingProtocols, false, false},
		{"implicit streamed body", func(w http.ResponseWriter, _ context.CancelFunc) {
			_, _ = w.(io.ReaderFrom).ReadFrom(strings.NewReader("answer"))
		}, http.StatusOK, true, true},
		{"stream copy fails after the headers", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.(io.ReaderFrom).ReadFrom(iotest.ErrReader(io.ErrUnexpectedEOF))
		}, http.StatusOK, true, false},
		{"empty stream does not hide a following failure", func(w http.ResponseWriter, _ context.CancelFunc) {
			_, _ = w.(io.ReaderFrom).ReadFrom(strings.NewReader(""))
			w.WriteHeader(http.StatusNotFound)
		}, http.StatusNotFound, false, false},
		{"implicit flush", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.(http.Flusher).Flush()
		}, http.StatusOK, true, true},
		{"implicit empty answer", func(http.ResponseWriter, context.CancelFunc) {}, http.StatusOK, true, true},
		{"client canceled before the answer", func(w http.ResponseWriter, cancel context.CancelFunc) {
			cancel()
			w.WriteHeader(http.StatusOK)
		}, http.StatusOK, false, false},
		{"client canceled before revalidation", func(w http.ResponseWriter, cancel context.CancelFunc) {
			cancel()
			w.WriteHeader(http.StatusNotModified)
		}, http.StatusNotModified, false, false},
		{"client canceled after the headers", func(w http.ResponseWriter, cancel context.CancelFunc) {
			w.WriteHeader(http.StatusOK)
			cancel()
		}, http.StatusOK, true, false},
		{"handler aborts after the headers", func(w http.ResponseWriter, _ context.CancelFunc) {
			w.WriteHeader(http.StatusOK)
			panic(http.ErrAbortHandler)
		}, http.StatusOK, true, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logged := capture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			request := httptest.NewRequestWithContext(ctx, http.MethodGet, "/api/v1/asks/fixture", nil)
			request.Header.Set(contracts.DispatchTimingHeader, "1")
			response := &timingResponseWriter{ResponseRecorder: httptest.NewRecorder()}
			handler := HandlerFunc("/api/v1/asks/{id}", func(w http.ResponseWriter, r *http.Request) {
				Note(r.Context(), KindUser, "fixture")
				w.Header().Set("Link", "</next>; rel=preload")
				tt.write(w, cancel)
			})
			aborted := func() (panicked any) {
				defer func() { panicked = recover() }()
				handler.ServeHTTP(response, request)
				return nil
			}()
			if aborted != nil && aborted != http.ErrAbortHandler {
				t.Fatalf("unexpected panic: %v", aborted)
			}
			if response.early != nil && (response.early.Get("Link") == "" || len(response.early.Values(contracts.DispatchTimingIDHeader)) != 0) {
				t.Fatalf("the 103 headers = %v, want Link and no timing ID", response.early)
			}
			result := response.Result()
			defer result.Body.Close()
			if result.StatusCode != tt.status || result.Header.Get("Link") == "" {
				t.Errorf("response = %d %v, want %d with Link", result.StatusCode, result.Header, tt.status)
			}
			got := line(t, logged)
			carries(t, got, fmt.Sprintf(" status=%d ", tt.status))
			ids := result.Header.Values(contracts.DispatchTimingIDHeader)
			if (tt.published && len(ids) != 1) || (!tt.published && len(ids) != 0) {
				t.Errorf("response timing IDs = %q, want header: %v", ids, tt.published)
			}
			if tt.joined {
				requireBrowserTimingID(t, ids, got)
			} else if strings.Contains(got, " request_id=") {
				t.Fatalf("nonjoining request logged a timing ID: %s", got)
			}
		})
	}
}

// A method is the caller's own text on a route mounted for every method, so it is clipped too.
func TestAnUnknownMethodIsClipped(t *testing.T) {
	logged := capture(t)
	request := httptest.NewRequest(http.MethodGet, "/r", nil)
	request.Method = strings.Repeat("M", 4*fieldBytes)
	Handler("/r", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).
		ServeHTTP(httptest.NewRecorder(), request)
	if got := line(t, logged); strings.Contains(got, strings.Repeat("M", fieldBytes+1)) {
		t.Fatalf("access-log line keeps more than %d bytes of the method", fieldBytes)
	}
}

// The session id a bearer names is the caller's own text, so the line keeps at most fieldBytes of
// it, as it keeps of the path.
func TestANamedSessionIsClipped(t *testing.T) {
	logged := capture(t)
	long := strings.Repeat("s", 4*fieldBytes)
	Handler("/r", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Note(r.Context(), KindSession, long)
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/r", nil))
	got := line(t, logged)
	carries(t, got, `caller=`+strings.Repeat("s", fieldBytes)+" ")
	if strings.Contains(got, strings.Repeat("s", fieldBytes+1)) {
		t.Fatalf("access-log line keeps more than %d bytes of the named session", fieldBytes)
	}
}

// Caller answers whom the authentication layer noted on the request, as the line names them, so
// a search's record names the caller its request's line does: the last noting wins and a noting
// on a detached context changes nothing. A request nothing was noted on, a context Detached masks
// and one no request made answer KindAnonymous and "", which is what the line of a request nothing
// was noted on names.
func TestCallerAnswersWhatTheAuthLayerNoted(t *testing.T) {
	type caller struct{ kind, id string }
	read := func(ctx context.Context) caller {
		kind, id := Caller(ctx)
		return caller{kind, id}
	}
	anonymous := caller{KindAnonymous, ""}
	if got := read(context.Background()); got != anonymous {
		t.Errorf("Caller of a context no request made = %+v, want %+v", got, anonymous)
	}
	logged := capture(t)
	var before, noted, detached caller
	Handler("/api/v1/search", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		before = read(r.Context())
		Note(r.Context(), KindSharedToken, "")
		Note(r.Context(), KindSession, "session-0123456789abcdef")
		Note(Detached(r.Context()), KindUser, "nobody@example.com")
		noted = read(r.Context())
		detached = read(Detached(r.Context()))
	})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/api/v1/search", nil))
	if before != anonymous {
		t.Errorf("Caller before the authentication layer noted anyone = %+v, want %+v", before, anonymous)
	}
	if want := (caller{KindSession, "session-0123456789abcdef"}); noted != want {
		t.Errorf("Caller after the layer noted the shared token and then the session it named = %+v, want %+v", noted, want)
	}
	if detached != anonymous {
		t.Errorf("Caller of the request's context Detached masks = %+v, want %+v", detached, anonymous)
	}
	carries(t, line(t, logged), `caller_kind=session`, `caller=session-0123456789abcdef`)
}

// Clip is the cut the line makes of the text a caller wrote, so a store that keeps that text
// beside the line (a search's record: its client and its caller id) keeps what the line names. A
// user agent and a named session of 300 bytes, a three-byte character across byte fieldBytes, are
// each logged as Clip of the text sent: its first fieldBytes less the character the cut splits.
func TestClipIsWhatTheRequestLineLogs(t *testing.T) {
	sent := strings.Repeat("a", fieldBytes-1) + "€" + strings.Repeat("b", 300-fieldBytes-2)
	if len(sent) != 300 {
		t.Fatalf("the text sent is %d bytes, want 300", len(sent))
	}
	if got, want := Clip(sent), sent[:fieldBytes-1]; got != want {
		t.Fatalf("Clip of 300 bytes with a character across byte %d = %q, want its first %d bytes %q", fieldBytes, got, fieldBytes-1, want)
	}
	logged := capture(t)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/search", nil)
	request.Header.Set("User-Agent", sent)
	Handler("/api/v1/search", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		Note(r.Context(), KindSession, sent)
	})).ServeHTTP(httptest.NewRecorder(), request)
	carries(t, line(t, logged), ` user_agent=`+Clip(sent)+` `, ` caller=`+Clip(sent)+` `)
}

// A page names its build on every request (contracts.DispatchWebBuildHeader) and on its live
// socket's upgrade (contracts.LiveSocketWebBuildParam, since a browser sets no header on a
// websocket), and the line writes it as web_build, after the timings. The header wins over the
// parameter; the parameter is read only on the live socket's route, so another route's query is
// never parsed for it; a request that names neither carries no field and no other query parameter;
// and the value, the caller's own text, is clipped to fieldBytes.
func TestTheLineNamesThePagesBuild(t *testing.T) {
	long := strings.Repeat("b", 4*fieldBytes)
	for _, row := range []struct {
		name, route, target, header string
		want                        []string
		absent                      []string
	}{
		{name: "a request's header", route: "/r", target: "/r", header: "/assets/index-a.js",
			want: []string{` roster_wait_ms=0 web_build=/assets/index-a.js`}},
		{name: "a socket's parameter", route: LiveSocketRoute, target: "/ws/live?web_build=%2Fassets%2Findex-b.js",
			want: []string{` roster_wait_ms=0 web_build=/assets/index-b.js`}},
		{name: "the parameter on another route", route: "/r", target: "/r?web_build=%2Fassets%2Findex-b.js",
			absent: []string{"web_build=", "index-b"}},
		{name: "the header over the parameter", route: LiveSocketRoute, target: "/ws/live?web_build=other", header: "/assets/index-a.js",
			want: []string{` web_build=/assets/index-a.js`}, absent: []string{"other"}},
		{name: "neither", route: "/r", target: "/r?q=hidden-query", absent: []string{"web_build=", "hidden-query"}},
		{name: "a long header", route: "/r", target: "/r", header: long,
			want: []string{` web_build=` + strings.Repeat("b", fieldBytes)}, absent: []string{strings.Repeat("b", fieldBytes+1)}},
	} {
		t.Run(row.name, func(t *testing.T) {
			logged := capture(t)
			request := httptest.NewRequest(http.MethodGet, row.target, nil)
			if row.header != "" {
				request.Header.Set("Dispatch-Web-Build", row.header)
			}
			Handler(row.route, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})).ServeHTTP(httptest.NewRecorder(), request)
			got := line(t, logged)
			carries(t, got, row.want...)
			for _, absent := range row.absent {
				if strings.Contains(got, absent) {
					t.Errorf("access-log line %q carries %q", got, absent)
				}
			}
		})
	}
}
