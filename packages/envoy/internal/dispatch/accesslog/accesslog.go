// Package accesslog writes Dispatch's one line per served request.
//
// Dispatch kept no record of who called it: when its database saturated nobody could name the
// callers behind the requests it was serving. Handler wraps one route and logs, when the request
// ends, the method, the route pattern (never a path's ids alone), the caller the authentication
// layer resolved and the credential behind it, the Host the request was sent to, the address and
// user agent it came from, the status, the time it took and the bytes of body it wrote, and how
// much of that time went to the database, to waits for a pooled connection and to reads of the
// listener's session list (Timing). The Host is how an operator sees which of the server's
// addresses each caller still uses before one is retired. A request refused before any route read
// it writes the same line (Refused).
//
// A request served at a past time records where its cut came from (NoteCut): cut=as_of for the
// query's as_of, or cut=token for the cut of the caller's read-only token. A request served at
// no cut carries no cut field. The line never carries the time of the cut.
//
// A signed-in person's successful Inbox request names what it did there: how many threads it
// dismissed (NoteInboxDismissed), the state and the page of a replies read (NoteInboxState,
// NoteInboxPage), and how many rows of an Inbox read carry an approval gate or quote document text
// (NoteInboxGated, NoteInboxQuoted).
//
// The line never carries a token, a cookie, a query string, a request body or a response body.
// A search's line carries the keyed hash of the search in place of its query string (NoteSearch):
// the key is one the server makes when it starts and never writes out, so the hash tells repeats
// of one search apart from other searches and gives a reader no way back to the text. A dashboard
// page's line carries the build the page names (web_build): its request header, or the one query
// parameter its live socket names it in, since a browser sets no header on a websocket. A replies
// read's inbox_state and inbox_page are words the route chose from its parsed query, never the
// query's text. The text in the line a caller wrote - the method, the path, the Host, the session
// id a bearer names, the address a proxy forwarded, the user agent and the page's build - is each
// clipped to fieldBytes (Clip). A search's record names the caller the line names (Caller), and
// keeps the same cut of the text it shares with it where a database column can store that text;
// where it cannot, the record replaces first and then cuts (searchorigin).
package accesslog

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
)

// The caller kinds the line names, one per way Dispatch authenticates a request.
const (
	// KindUser is a signed-in person, named by their lowercase email.
	KindUser = "user"
	// KindSession is an agent session a bearer named in its request's actor.
	KindSession = "session"
	// KindToken is a personal agent token with no session named, by its owner's email.
	KindToken = "token"
	// KindService is a verified Kubernetes service-account token, by its subject.
	KindService = "service"
	// KindBrokerToken is an access token the secrets broker issued, presented under the DPoP
	// scheme and proved against the key it is bound to, by the person its session acts for, by
	// `service:<service>` for a token that names no person (a machine's, or a job's, whose
	// service is its entry's identity), or, for a results token, by the session of the CI run
	// it was minted for.
	KindBrokerToken = "broker-token"
	// KindSharedToken is the deployment's shared agent token with no session named: it proves
	// no owner, so the line names none.
	KindSharedToken = "shared-token"
	// KindAnonymous is a request no credential was resolved for: a public route, or one
	// refused before its handler ran.
	KindAnonymous = "anonymous"
)

// Message is the line every served request writes. Match it whole (msg="dispatch: request"):
// the previous-shared-token warning's message starts with the same words.
const Message = "dispatch: request"

// RefusedRoute is the route the line of a request refused before any route read it names
// (Refused), as an unmatched path's line names the router's own "unmatched".
const RefusedRoute = "refused"

// LiveSocketRoute is the route of the page's live socket (GET /ws/live), the one route whose line
// reads the page's build off the query (pageBuild), since a browser sets no header on a websocket.
// Package api mounts the socket under it.
const LiveSocketRoute = "/ws/live"

// fieldBytes bounds the caller-written text the line keeps (the request path and a named
// session's id), as the previous-token log bounds the caller fields it writes
// (auth.previousTokenCallerBytes).
const fieldBytes = 256

// StatusClientClosed is the status the line gives a request whose client closed it before its
// answer (MarkClosedByClient): nginx's 499. No answer carries it: the request is still answered
// with the status its handler wrote, which reaches the client only where it half-closed and
// still reads.
const StatusClientClosed = 499

// callerKey carries the request's recorder, which the authentication layer names the caller on.
// A nil *recorder under it masks the request's recorder (Detached).
type callerKey struct{}

// recorder is one request's response writer and its line's facts. It wraps the server's writer
// rather than replacing it, and carries through the three interfaces Dispatch's handlers take it
// for: Flusher for the body drain's flush of an answer (api.drainingWriter), Hijacker for the
// websocket upgrade, and ReaderFrom so an artifact download still streams through the server's own
// copy.
type recorder struct {
	http.ResponseWriter
	// mu guards optional request facts and the caller, which other goroutines can note or read.
	mu   sync.Mutex
	kind string
	id   string
	// credential is the owner or subject a bearer's credential proved, kept when the bearer then
	// names a session (which is text the caller wrote), so the line still says whose credential
	// acted. Empty when the caller is that credential itself, a person, or the shared token.
	credential            string
	messageID             string
	envoyEnvelopeID       string
	envoyStoredAt         time.Time
	pluginReceiptAcceptMS float64
	// Search fields record the request hash, the primary statement and any fallback.
	searchKey      string
	searchShape    string
	searchFallback string

	// These identify successful conversation writes, never request body fields.
	uploadArtifactID      string
	uploadArtifactVersion int
	directMessageID       string
	liveViewMessage       bool

	status  int
	written int64
	// Browser timing is opt-in. Only the final writer assigns the ID, outside the keyed answer
	// whose headers a replay keeps.
	browserTiming   bool
	browserTimingID string
	// request is the request's own context as net/http gave it, which net/http cancels when the
	// connection stops reading or writing (MarkClosedByClient), and which no layer of Dispatch
	// cancels.
	request context.Context
	// closedByClient is set by MarkClosedByClient, on the handler's goroutine as status is.
	closedByClient bool
	// cut is where the request's cut came from (NoteCut).
	cut CutSource
	// timing is what the request spent waiting on others (TimingOf), added from any goroutine.
	timing Timing
	// The Inbox fields (NoteInboxDismissed and the setters beside it). Each count has a set flag
	// beside it, so a count noted as 0 is written as 0 and one never noted is not written.
	inboxDismissed, inboxGated, inboxQuoted          int
	inboxDismissedSet, inboxGatedSet, inboxQuotedSet bool
	inboxState                                       InboxState
	inboxPage                                        InboxPage
}

// Timing is what a request's line counts of the time the request spent waiting on others, so an
// operator can split its elapsed_ms: its database statements, as db_ms and db_calls (the store's
// pool tracer adds each statement's time from its send to its end, and how many it sent), its
// waits for a pooled connection, as db_wait_ms (that tracer again), and its reads of the
// listener's session list, as roster_wait_ms (api's readRouteRoster). They add through the
// request's context (TimingOf), so work run on another context - the server's lifetime, a
// background worker's, a context Detached masks - adds nothing to the line. Each add is atomic:
// statements a request runs side by side each add their own time, so db_ms can pass elapsed_ms.
// The time is the real clock's, whatever clock elapsed_ms is read on (HandlerOn), and each sum
// is kept in nanoseconds and cut to milliseconds once, when the line is written.
type Timing struct {
	database   atomic.Int64
	statements atomic.Int64
	poolWait   atomic.Int64
	rosterWait atomic.Int64
}

// TimingOf is the Timing of the request whose line ctx carries, or nil for a context that carries
// none: one no request made, or one Detached masks. Every method of a nil *Timing does nothing, so
// a caller adds to what it is given without asking first.
func TimingOf(ctx context.Context) *Timing {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return nil
	}
	return &rec.timing
}

// AddDatabase adds one send to the database: spent, from its send to its end, and statements, how
// many statements it sent (one for a statement sent on its own, a batch's count of queries).
func (t *Timing) AddDatabase(spent time.Duration, statements int) {
	if t == nil {
		return
	}
	t.database.Add(int64(spent))
	t.statements.Add(int64(statements))
}

// AddPoolWait adds one wait for a pooled connection.
func (t *Timing) AddPoolWait(waited time.Duration) {
	if t != nil {
		t.poolWait.Add(int64(waited))
	}
}

// AddRosterWait adds one read of the listener's session list.
func (t *Timing) AddRosterWait(waited time.Duration) {
	if t != nil {
		t.rosterWait.Add(int64(waited))
	}
}

func (rec *recorder) WriteHeader(status int) {
	if rec.status == 0 && (status >= http.StatusOK || status == http.StatusSwitchingProtocols) {
		rec.startResponse(status)
	}
	rec.ResponseWriter.WriteHeader(status)
}

// startResponse records the first final status just before the response headers go out.
func (rec *recorder) startResponse(status int) {
	rec.status = status
	if !rec.browserTiming || rec.closedByClient || rec.request.Err() != nil {
		return
	}
	// A browser revalidating a cached response must replace its old timing ID.
	if status != http.StatusNotModified && (status < http.StatusOK || status >= http.StatusMultipleChoices) {
		return
	}
	rec.mu.Lock()
	person := rec.kind == KindUser
	rec.mu.Unlock()
	if !person {
		return
	}
	header := rec.Header()
	if len(header.Values(contracts.IdempotencyReplayedHeader)) > 0 {
		return
	}
	rec.browserTimingID = uuid.NewString()
	header.Set(contracts.DispatchTimingIDHeader, rec.browserTimingID)
}

func (rec *recorder) Write(body []byte) (int, error) {
	if rec.status == 0 {
		rec.startResponse(http.StatusOK)
	}
	written, err := rec.ResponseWriter.Write(body)
	rec.written += int64(written)
	if err != nil {
		rec.browserTimingID = ""
	}
	return written, err
}

// ReadFrom keeps the server's own copy (sendfile, and its buffer reuse) for a handler that
// streams a body with io.Copy, such as an artifact download.
func (rec *recorder) ReadFrom(body io.Reader) (int64, error) {
	from, ok := rec.ResponseWriter.(io.ReaderFrom)
	var written int64
	var err error
	if !ok || (rec.browserTiming && rec.status == 0) {
		// An implicit timed response starts at the first Write, not on an empty or failed
		// read. Other responses can still use the server's own copy.
		written, err = io.Copy(writerOnly{rec}, body)
	} else {
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		written, err = from.ReadFrom(body)
		rec.written += written
	}
	if err != nil {
		rec.browserTimingID = ""
	}
	return written, err
}

// writerOnly hides every method of its writer but Write.
type writerOnly struct{ io.Writer }

func (rec *recorder) Flush() {
	if flusher, ok := rec.ResponseWriter.(http.Flusher); ok {
		if rec.status == 0 {
			rec.startResponse(http.StatusOK)
		}
		flusher.Flush()
	}
}

// Hijack serves the websocket upgrade, which writes its own answer on the connection it takes.
// The line records the upgrade as the 101 it is; the frames that follow are not its bytes.
func (rec *recorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := rec.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	conn, buffered, err := hijacker.Hijack()
	if err == nil && rec.status == 0 {
		rec.status = http.StatusSwitchingProtocols
	}
	return conn, buffered, err
}

// Unwrap gives http.ResponseController the server's own writer, so a handler that moves its
// connection's deadlines reaches it through this wrapper.
func (rec *recorder) Unwrap() http.ResponseWriter { return rec.ResponseWriter }

// Handler serves one route and logs the request when it ends. route is the route's own pattern
// (`/api/v1/issues/{key}`), mounted once, so the line groups a route's requests together whatever
// ids their paths carry. A handler that panics (an artifact download whose store fails mid-stream
// aborts with http.ErrAbortHandler) still writes its line, marked aborted=true, as the panic
// passes on to net/http. The time the line records is read on the real clock (HandlerOn). The
// line's address is the caller's as Dispatch keys it (auth.ForwardedAddress).
func Handler(route string, next http.Handler) http.Handler {
	return HandlerOn(route, next, nil)
}

// HandlerOn is Handler timing each request on clk, nil being clock.Real(): a server that times
// work of its own inside the request on a clock a test drives (api's Deps.Clock, which the answers
// read's sessionanswers.Latency shares in a test) times the request's line on that clock too, so
// the line and that work read one clock.
func HandlerOn(route string, next http.Handler, clk clock.Clock) http.Handler {
	clk = cmp.Or[clock.Clock](clk, clock.Real())
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serveLogged(w, r, route, auth.ForwardedAddress, next, clk)
	})
}

// HandlerFunc is Handler for a handler function, which is how every Dispatch route is written.
func HandlerFunc(route string, next http.HandlerFunc) http.HandlerFunc {
	return HandlerFuncOn(route, next, nil)
}

// HandlerFuncOn is HandlerOn for a handler function.
func HandlerFuncOn(route string, next http.HandlerFunc, clk clock.Clock) http.HandlerFunc {
	handler := HandlerOn(route, next, clk)
	return handler.ServeHTTP
}

// Refused answers r with refuse, written before any route of the server read r, and logs the
// request as Handler logs a route's, so the line holds the same fields: the middleware around the
// router refuses there a request from a trusted proxy whose X-Forwarded-For that proxy could not
// have written, and no route's Handler ever sees it. Its route is RefusedRoute, and its address is
// the connection's own: the header that would name another is the one refused.
func Refused(w http.ResponseWriter, r *http.Request, refuse http.HandlerFunc) {
	serveLogged(w, r, RefusedRoute, peerAddress, refuse, clock.Real())
}

// serveLogged serves r with next through a recorder the authentication layer names the caller on
// (Note), and writes the request's line under route once next returns or panics, with the address
// address reads from r and the time next took on clk.
func serveLogged(w http.ResponseWriter, r *http.Request, route string, address func(*http.Request) string, next http.Handler, clk clock.Clock) {
	start := clk.Now()
	rec := &recorder{
		ResponseWriter: w,
		kind:           KindAnonymous,
		request:        r.Context(),
		browserTiming:  wantsBrowserTiming(r, route),
	}
	completed := false
	defer func() { rec.write(route, r, address(r), clk.Now().Sub(start), !completed) }()
	next.ServeHTTP(rec, r.WithContext(context.WithValue(r.Context(), callerKey{}, rec)))
	if rec.browserTiming && rec.status == 0 {
		// net/http will write an implicit 200 for a handler that returned without an answer.
		rec.startResponse(http.StatusOK)
	}
	completed = true
}

// Note records who the server took this request's sender for. The authentication layer calls it
// wherever it resolves a caller, and the last resolution wins: a bearer is noted by what its
// token proved and then by the session it named, which is the caller a reader wants. A session
// named after a credential of its own keeps that credential as the line's `credential`:
// `token:<owner>`, `service:<subject>`, `broker-token:<person>` (`broker-token:service:<service>`
// for a broker token that names no person) or `shared-token`. For the first
// three that session is text the caller wrote, except under a broker-issued token, where the
// token itself names it.
func Note(ctx context.Context, kind, id string) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	switch {
	case kind == KindSession && rec.kind == KindSharedToken:
		rec.credential = KindSharedToken
	case kind == KindSession && (rec.kind == KindToken || rec.kind == KindService || rec.kind == KindBrokerToken):
		rec.credential = rec.kind + ":" + rec.id
	case kind != KindSession:
		rec.credential = ""
	}
	rec.kind, rec.id = kind, id
	rec.mu.Unlock()
}

// NoteDirectSend records the message and, when present, its settled attempt's Envoy envelope.
// Both IDs are assigned by the servers. No message content is recorded.
func NoteDirectSend(ctx context.Context, id, envelopeID string) {
	if rec, _ := ctx.Value(callerKey{}).(*recorder); rec != nil {
		rec.mu.Lock()
		rec.messageID = id
		rec.envoyEnvelopeID = envelopeID
		rec.mu.Unlock()
	}
}

// NoteDeliveryAccept records a fresh accept's message ID. A zero storedAt omits both optional
// fields. The handler supplies only a parsed store time and a validated elapsed duration.
func NoteDeliveryAccept(ctx context.Context, id string, storedAt time.Time, elapsedMs float64) {
	if rec, _ := ctx.Value(callerKey{}).(*recorder); rec != nil {
		rec.mu.Lock()
		rec.messageID = id
		rec.envoyStoredAt = storedAt
		rec.pluginReceiptAcceptMS = elapsedMs
		rec.mu.Unlock()
	}
}

// Caller is whom the authentication layer noted on ctx's request (Note), as the request's line
// names them: the kind and the id of the last noting, the id as it was noted, before the line's
// cut (Clip). A search's record reads it, so the record of a search and the line of its request
// name one caller. A request nothing was noted on, a context no request made and one Detached
// masks answer KindAnonymous and "", which is what the line of a request nothing was noted on
// names.
func Caller(ctx context.Context) (kind, id string) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return KindAnonymous, ""
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.kind, rec.id
}

// MarkedClosedByClient reports whether ctx's request was marked closed by its client
// (MarkClosedByClient, which ClosedByClient calls), so its line names StatusClientClosed. A
// search's record reads it, so the record of a search and the line of its request name one
// status. A context no request made and one Detached masks answer false. Call it on the
// handler's goroutine, once the handler has written its answer, as the mark is set there.
func MarkedClosedByClient(ctx context.Context) bool {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	return rec != nil && rec.closedByClient
}

// Detached returns ctx with its request's recorder masked, so a caller resolved on it names no
// one on the line. A connection that resolves its caller again on every heartbeat
// (api.whileCallerResolves: the document socket and the live socket) does so on it: the line
// names the caller the request was admitted as, and a heartbeat that resolves only the bearer's
// credential would otherwise replace the session the request named.
func Detached(ctx context.Context) context.Context {
	return context.WithValue(ctx, callerKey{}, (*recorder)(nil))
}

// NoteSearch records a search on its request's line: key, the keyed hash of the normalized
// request, which the line names as search_key, and shape, the statement the search chose, as
// search_shape. The search calls it when it chooses a statement, before the statement runs, so a
// search that then fails or whose client closes it still names both; a later call replaces the
// earlier, as a broadened second run replaces the first run's shape. The key is the caller's to
// make: this package writes it as it is given, so it must be one no reader can reverse.
func NoteSearch(ctx context.Context, key, shape string) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.searchKey, rec.searchShape = key, shape
	rec.mu.Unlock()
}

// NoteFilePickerUpload records the ID and version Dispatch committed for a marked upload
// to a conversation. The line names them only on a signed-in person's successful request.
func NoteFilePickerUpload(ctx context.Context, artifactID string, version int) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.uploadArtifactID, rec.uploadArtifactVersion = artifactID, version
	rec.mu.Unlock()
}

// FilePickerUpload returns the recorded artifact ID and version for a keyed response to keep.
// It returns an empty ID and zero version if the request recorded no file picker upload.
func FilePickerUpload(ctx context.Context) (artifactID string, version int) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return "", 0
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.uploadArtifactID, rec.uploadArtifactVersion
}

// NoteDirectMessage records the stored message ID a direct Send answers. liveView reports
// the fixed source marker, never the raw header. The line names them only on a signed-in
// person's successful request.
func NoteDirectMessage(ctx context.Context, messageID string, liveView bool) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.directMessageID, rec.liveViewMessage = messageID, liveView
	rec.mu.Unlock()
}

// SearchShape returns the primary statement's shape for a diagnostic log.
func SearchShape(ctx context.Context) string {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return ""
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.searchShape
}

// NoteSearchFallback records a second statement without replacing the primary shape.
func NoteSearchFallback(ctx context.Context, fallback string) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.searchFallback = fallback
	rec.mu.Unlock()
}

// CutSource is where the cut of a past-time request came from. Zero means no cut.
type CutSource uint8

const (
	// CutFromAsOf is a cut set by the query's as_of.
	CutFromAsOf CutSource = iota + 1
	// CutFromToken is a cut from the caller's read-only token.
	CutFromToken
)

func (source CutSource) word() string {
	switch source {
	case CutFromAsOf:
		return "as_of"
	case CutFromToken:
		return "token"
	default:
		return ""
	}
}

// NoteCut records where the cut came from on its request's line. The caller notes it when it
// serves the request at the cut. A context with no recorder, or one Detached masks, does nothing.
func NoteCut(ctx context.Context, source CutSource) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.cut = source
	rec.mu.Unlock()
}

// NoteInboxDismissed records how many Inbox threads its request dismissed, as inbox_dismissed; 0
// is written, and a later call replaces the earlier. The line names it only on a signed-in
// person's successful request.
func NoteInboxDismissed(ctx context.Context, n int) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.inboxDismissed, rec.inboxDismissedSet = n, true
	rec.mu.Unlock()
}

// InboxState is the state a replies read (GET /api/v1/me/replies) read, which its line names as
// inbox_state: one of a closed set of words, so no text of the query reaches the line. Zero means
// none.
type InboxState uint8

const (
	// InboxStateUnread is the unread threads, the read's state when it names none.
	InboxStateUnread InboxState = iota + 1
	// InboxStateInbox is every thread still in the Inbox, read or unread.
	InboxStateInbox
	// InboxStateDismissed is the threads dismissed out of the Inbox.
	InboxStateDismissed
)

func (state InboxState) word() string {
	switch state {
	case InboxStateUnread:
		return "unread"
	case InboxStateInbox:
		return "inbox"
	case InboxStateDismissed:
		return "dismissed"
	default:
		return ""
	}
}

// NoteInboxState records the state a replies read read, as inbox_state; a later call replaces
// the earlier. The line names it only on a signed-in person's successful request.
func NoteInboxState(ctx context.Context, state InboxState) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.inboxState = state
	rec.mu.Unlock()
}

// InboxPage is the page a replies read answered, which its line names as inbox_page: one of a
// closed set of words, so no cursor or offset the query sent reaches the line. Zero means none.
type InboxPage uint8

const (
	// InboxPageFirst is a read from the top of its state: no cursor and no offset.
	InboxPageFirst InboxPage = iota + 1
	// InboxPageNext is a read past the top: a cursor, or an offset above 0.
	InboxPageNext
)

func (page InboxPage) word() string {
	switch page {
	case InboxPageFirst:
		return "first"
	case InboxPageNext:
		return "next"
	default:
		return ""
	}
}

// NoteInboxPage records the page a replies read answered, as inbox_page; a later call replaces
// the earlier. The line names it only on a signed-in person's successful request.
func NoteInboxPage(ctx context.Context, page InboxPage) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.inboxPage = page
	rec.mu.Unlock()
}

// NoteInboxGated records how many rows an Inbox read answered with an approval gate, as
// inbox_gated; 0 is written, and a later call replaces the earlier. The line names it only on a
// signed-in person's successful request.
func NoteInboxGated(ctx context.Context, n int) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.inboxGated, rec.inboxGatedSet = n, true
	rec.mu.Unlock()
}

// NoteInboxQuoted records how many rows an Inbox read answered that are comments anchored to
// document text, as inbox_quoted; 0 is written, and a later call replaces the earlier. The line
// names it only on a signed-in person's successful request.
func NoteInboxQuoted(ctx context.Context, n int) {
	rec, _ := ctx.Value(callerKey{}).(*recorder)
	if rec == nil {
		return
	}
	rec.mu.Lock()
	rec.inboxQuoted, rec.inboxQuotedSet = n, true
	rec.mu.Unlock()
}

// MarkClosedByClient reports whether the client of the request that w answers closed it before
// its answer, and when it did, gives the request's line StatusClientClosed in place of the status
// the request is answered with, whether that status was written before the close or after it.
// It changes nothing the client is sent. It reads the request's own context, which only the client
// ends while the handler runs. net/http cancels it when the connection fails a read or a write:
// the client closed the connection, half-closed its side (a read that meets the end of the
// stream), or reset the stream, or a deadline set on the connection ran out. A client that gives
// up waiting - a page at its own deadline, a proxy at its timeout - closes the same way, so a 499
// says the client left, and its line's elapsed_ms says how long it waited. No Dispatch route
// leaves a deadline set on its connection past the end of the body while its handler works (api's
// readFor), and Dispatch shuts down without closing a connection under a request (cmd/dispatch's
// shutdown). A cancel that Dispatch makes - a handler's own context, the server's lifetime -
// leaves it live. w is the writer a handler was given: the walk follows each layer's Unwrap, as
// http.ResponseController does, and a writer this package did not wrap, or one that hides what it
// wraps (api.keyedAnswer, whose answer a key keeps), reports false.
func MarkClosedByClient(w http.ResponseWriter) bool {
	for {
		switch layer := w.(type) {
		case *recorder:
			if !errors.Is(layer.request.Err(), context.Canceled) {
				return false
			}
			layer.closedByClient = true
			return true
		case interface{ Unwrap() http.ResponseWriter }:
			w = layer.Unwrap()
		default:
			return false
		}
	}
}

// closedByClientMessage is the one debug line ClosedByClient writes for a request its client
// closed.
const closedByClientMessage = "dispatch: request closed by its client"

// ClosedByClient reports whether err failed the request w answers because the request's own
// client closed it before the answer (a page that navigated away, a closed tab, a search the bar
// replaced): err is context.Canceled and the client ended the request (MarkClosedByClient). When
// it did, the request's line says StatusClientClosed and one debug line stands in for the warning
// or error line a failure writes. The caller still answers the request as it answers any other
// failure, so a client that only half-closed its side and still reads gets the error rather than
// an empty 200 that would read as success (net/http ends the request's context on that half-close
// too). Any other failure that reaches a request its client also ended, as a dependency's answer
// can land together with the close, is that failure and reports false; so does a cancel the client
// did not cause - a handler's own context, the server's lifetime - which leaves the request's
// context live, and a writer that hides the request's (api.keyedAnswer). The debug line carries no
// part of err: its chain carries whatever the request wrapped it in, the caller's own identity
// among it, and the request line already names the route and the caller (CodeQL
// go/clear-text-logging).
func ClosedByClient(w http.ResponseWriter, err error) bool {
	if !errors.Is(err, context.Canceled) || !MarkClosedByClient(w) {
		return false
	}
	slog.Debug(closedByClientMessage)
	return true
}

func (rec *recorder) write(route string, r *http.Request, address string, elapsed time.Duration, aborted bool) {
	rec.mu.Lock()
	kind, id, credential := rec.kind, rec.id, rec.credential
	searchKey, searchShape, searchFallback := rec.searchKey, rec.searchShape, rec.searchFallback
	messageID := rec.messageID
	envelopeID, storedAt, elapsedMs := rec.envoyEnvelopeID, rec.envoyStoredAt, rec.pluginReceiptAcceptMS
	uploadArtifactID, uploadArtifactVersion := rec.uploadArtifactID, rec.uploadArtifactVersion
	directMessageID, liveViewMessage := rec.directMessageID, rec.liveViewMessage
	cut := rec.cut
	inboxDismissed, inboxDismissedSet := rec.inboxDismissed, rec.inboxDismissedSet
	inboxState, inboxPage := rec.inboxState, rec.inboxPage
	inboxGated, inboxGatedSet := rec.inboxGated, rec.inboxGatedSet
	inboxQuoted, inboxQuotedSet := rec.inboxQuoted, rec.inboxQuotedSet
	rec.mu.Unlock()
	status := rec.status
	switch {
	case rec.closedByClient:
		status = StatusClientClosed
	case status == 0:
		// A handler that wrote nothing answered 200 with an empty body. One that panicked is
		// logged as 500, though net/http writes no status: it closes the connection (HTTP/1)
		// or resets the stream (HTTP/2).
		status = http.StatusOK
		if aborted {
			status = http.StatusInternalServerError
		}
	}
	// The four timings come right after bytes and before every field a line may leave out, on
	// every line: a production look reads user_agent, status, elapsed_ms and bytes as one run of
	// adjacent fields (packages/dispatch/e2e/acceptance/priorities-production.sh), so nothing goes
	// between them.
	attrs := []any{
		"method", Clip(r.Method),
		"route", route,
		"path", Clip(r.URL.EscapedPath()),
		"caller_kind", kind,
		"caller", Clip(id),
		"host", Clip(r.Host),
		"address", Clip(address),
		"peer", peerAddress(r),
		"user_agent", Clip(r.UserAgent()),
		"status", status,
		"elapsed_ms", elapsed.Milliseconds(),
		"bytes", rec.written,
		"db_ms", time.Duration(rec.timing.database.Load()).Milliseconds(),
		"db_calls", rec.timing.statements.Load(),
		"db_wait_ms", time.Duration(rec.timing.poolWait.Load()).Milliseconds(),
		"roster_wait_ms", time.Duration(rec.timing.rosterWait.Load()).Milliseconds(),
	}
	if credential != "" {
		attrs = append(attrs, "credential", credential)
	}
	if messageID != "" {
		attrs = append(attrs, "message_id", messageID)
	}
	if envelopeID != "" {
		attrs = append(attrs, "envoy_envelope_id", envelopeID)
	}
	if !storedAt.IsZero() {
		attrs = append(attrs, "envoy_stored_at", storedAt.Format(time.RFC3339Nano), "plugin_receipt_to_accept_ms", elapsedMs)
	}
	if searchKey != "" {
		attrs = append(attrs, "search_key", searchKey)
	}
	if searchShape != "" {
		attrs = append(attrs, "search_shape", searchShape)
	}
	if searchFallback != "" {
		attrs = append(attrs, "search_fallback", searchFallback)
	}
	if word := cut.word(); word != "" {
		attrs = append(attrs, "cut", word)
	}
	if build := pageBuild(route, r); build != "" {
		attrs = append(attrs, "web_build", Clip(build))
	}
	if rec.browserTimingID != "" && kind == KindUser && !aborted && !rec.closedByClient && rec.request.Err() == nil {
		attrs = append(attrs, "request_id", rec.browserTimingID)
	}
	if kind == KindUser && status == http.StatusCreated && !aborted {
		if uploadArtifactID != "" {
			attrs = append(attrs, "upload_source", contracts.DispatchFilePickerUploadSource, "artifact_id", uploadArtifactID, "artifact_version", uploadArtifactVersion)
		}
		if directMessageID != "" {
			attrs = append(attrs, "dispatch_message_id", directMessageID)
			if liveViewMessage {
				attrs = append(attrs, "message_source", contracts.DispatchLiveViewMessageSource)
			}
		}
	}
	// The Inbox fields come after every other field, on a signed-in person's request that
	// succeeded: a refused, failed, aborted or closed request (499) names none of what its
	// handler noted.
	if kind == KindUser && status >= http.StatusOK && status < http.StatusMultipleChoices && !aborted {
		if inboxDismissedSet {
			attrs = append(attrs, "inbox_dismissed", inboxDismissed)
		}
		if word := inboxState.word(); word != "" {
			attrs = append(attrs, "inbox_state", word)
		}
		if word := inboxPage.word(); word != "" {
			attrs = append(attrs, "inbox_page", word)
		}
		if inboxGatedSet {
			attrs = append(attrs, "inbox_gated", inboxGated)
		}
		if inboxQuotedSet {
			attrs = append(attrs, "inbox_quoted", inboxQuoted)
		}
	}
	if aborted {
		attrs = append(attrs, "aborted", true)
	}
	slog.Info(Message, attrs...)
}

// wantsBrowserTiming accepts only the fixed opt-in on the routes the dashboard can time.
// No caller-supplied value becomes part of the ID.
func wantsBrowserTiming(r *http.Request, route string) bool {
	values := r.Header.Values(contracts.DispatchTimingHeader)
	if len(values) != 1 || values[0] != "1" {
		return false
	}
	return contracts.AllowsDispatchTiming(r.Method, route)
}

// peerAddress is the connection's own address without its port: the hop that reached Dispatch,
// which a caller cannot forge as it can an X-Forwarded-For header on a direct path.
func peerAddress(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return Clip(r.RemoteAddr)
}

// pageBuild is the build a dashboard page names on r, served under route: its request header, else,
// on the live socket's route alone (LiveSocketRoute), the query parameter its upgrade names it in.
// A request that names neither, an agent's or a CLI's among them, names none, and no other route's
// query is parsed for it.
func pageBuild(route string, r *http.Request) string {
	if build := r.Header.Get(contracts.DispatchWebBuildHeader); build != "" || route != LiveSocketRoute {
		return build
	}
	return r.URL.Query().Get(contracts.LiveSocketWebBuildParam)
}

// Clip cuts caller-written text to fieldBytes, dropping a rune the cut splits. It is the line's
// cut of every field a caller wrote, exported so a store that keeps such text beside the line (a
// search's record: its caller id and its client) keeps what the line names: byte for byte for text
// a database column can store, and with each run of bytes that are not UTF-8, and each U+0000,
// replaced before the cut (searchorigin).
func Clip(text string) string {
	if len(text) <= fieldBytes {
		return text
	}
	return strings.ToValidUTF8(text[:fieldBytes], "")
}
