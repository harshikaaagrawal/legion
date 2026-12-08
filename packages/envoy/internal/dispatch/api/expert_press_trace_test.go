package api

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/identity"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/pmdoc"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

func TestExpertPressStatementCounts(t *testing.T) {
	t.Parallel()
	rig := newExpertPressRig(t, storetest.Open(t), agentSessions)
	issueKey, askID := seedSmallExpertPress(t, rig, unshownText(expertPressStoredComment))

	// Exercise list hydration with distinct cold bodies, and thread hydration with
	// two replies and two followers. Setup stays outside the measured requests.
	body := unshownText("A **second** top-level comment for the statement count.")
	response := sessionRequest(t, rig.handler, http.MethodPost, "/api/v1/issues/"+issueKey+"/comments", map[string]any{
		"body":  body,
		"actor": map[string]string{"kind": "session", "id": expertPressSession},
	})
	if response.Code != http.StatusCreated {
		t.Fatalf("create second comment: status=%d body=%s", response.Code, response.Body.String())
	}
	forgetExpertPressCommentTree(t, rig.database, body)
	replyToAskAs(t, rig.handler, issueKey, askID, expertPressSession, unshownText("I **checked** the sample."))
	replyToAskAs(t, rig.handler, issueKey, askID, "s2", unshownText("I **checked** it too."))

	// Nonempty ask reply chains add one batched side-table read to each ask GET. The answer
	// and the comment post each also run the settle of the relayed forms queues, the Decisions
	// page's and the store forms' (refs.settleRelayedFormsStatement, kept for one release). Each of
	// the three writes also runs the supertag check of the graph nodes it writes (graphstore's
	// supertag_check.go), and the Send writes its request key to a table of its own
	// (message_send_request_keys). The answer, by the person it records as answering, also
	// dismisses that person's own reply thread (ownReplyDismissal).
	rig.wantStatements = map[string]int{
		"cookie-get-ask":        11,
		"bearer-get-ask":        9,
		expertPressColdComments: 5,
		"cookie-post-answer":    40,
		"cookie-post-comment":   36,
		expertPressSendName:     37,
	}
	reads, writes := smallExpertPressCases(issueKey, askID)
	for _, cases := range [][]expertPressCase{reads, writes} {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) { rig.request(t, tc) })
		}
	}
	t.Run(expertPressSendName, func(t *testing.T) { rig.send(t, expertPressSession) })
}

const (
	expertPressSendName        = "cookie-keyed-send"
	expertPressCommentsTree    = "0.body_tree"
	expertPressColdComments    = "cookie-get-comments-cold"
	expertPressSession         = "s1"
	expertPressStoredComment   = "A **stored** comment for the expert press trace."
	expertPressBaselineComment = expertPressStoredComment + " (1)"
	expertPressNewComment      = "A **new** comment for the expert press trace."
	expertPressSendBody        = "Please check the sample."
)

type expertPressCase struct {
	name, method, path string
	body               any
	status             int
	bearer             bool
	treePath           string
}

func expertPressCases(issueKey, askID, option string) (reads, writes []expertPressCase) {
	askPath := "/api/v1/asks/" + askID
	commentsPath := "/api/v1/issues/" + issueKey + "/comments"
	answer := map[string]any{"text": "Proceed with the sample."}
	if option != "" {
		answer["selected"] = []string{option}
	}
	reads = []expertPressCase{
		{name: "cookie-get-ask", method: http.MethodGet, path: askPath, status: http.StatusOK, treePath: "ask.question_tree"},
		{name: "bearer-get-ask", method: http.MethodGet, path: askPath, status: http.StatusOK, bearer: true, treePath: "ask.question_tree"},
		{name: "cookie-get-comments", method: http.MethodGet, path: commentsPath, status: http.StatusOK, treePath: expertPressCommentsTree},
	}
	writes = []expertPressCase{
		{name: "cookie-post-answer", method: http.MethodPost, path: askPath + "/answer", status: http.StatusOK, body: answer},
		{name: "cookie-post-comment", method: http.MethodPost, path: commentsPath, status: http.StatusCreated,
			body: map[string]string{"body": expertPressNewComment}},
	}
	return reads, writes
}

func seedSmallExpertPress(t *testing.T, rig *expertPressRig, commentBody string) (issueKey, askID string) {
	t.Helper()
	// Reuse the issue and comment setup requests, but authenticate them with the same
	// real cookie as the measured browser requests.
	setup := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Header.Del("X-Dispatch-User")
		r.AddCookie(rig.cookie)
		rig.handler.ServeHTTP(w, r)
	})
	issueKey = commentingIssue(t, setup, "PRESS", commentBody)
	askID = openAskAs(t, rig.handler, issueKey, expertPressSession, "Proceed with the **sample**?")

	// No GET has filled the list cache. The seed write does not fill the process tree
	// cache, but it stores the tree in Postgres. Remove that row for a cold tree read too.
	forgetExpertPressCommentTree(t, rig.database, commentBody)
	return issueKey, askID
}

func forgetExpertPressCommentTree(t *testing.T, database *store.Store, body string) {
	t.Helper()
	sum := pmdoc.TextSum(body)
	if _, err := database.Pool.Exec(t.Context(), `delete from text_trees where sum = $1`, sum[:]); err != nil {
		t.Fatalf("forget the comment's stored tree: %v", err)
	}
}

func smallExpertPressCases(issueKey, askID string) (reads, writes []expertPressCase) {
	reads, writes = expertPressCases(issueKey, askID, "Yes")
	for i := range reads {
		if reads[i].treePath == expertPressCommentsTree {
			reads[i].name = expertPressColdComments
		}
	}
	return reads, writes
}

type expertPressRig struct {
	database    *store.Store
	handler     http.Handler
	cookie      *http.Cookie
	sends       *broadcastListener
	sendTrace   expertPressRequestTrace // One Send per rig, the only listener request we time.
	responseDir string

	wantStatements map[string]int // Only set for TestExpertPressStatementCounts.
}

func newExpertPressRig(t *testing.T, database *store.Store, sessionsJSON string) *expertPressRig {
	t.Helper()
	rig := &expertPressRig{database: database}
	listener, sends := newBroadcastListener(t, sessionsJSON, rig.sendTrace.listenerRequestReceived)
	rig.sends = sends
	tracer := expertPressTracer{}
	// Trace the cookie's lookup pool as well as the server's traced pool.
	sessions := store.NewPgSessionStore(storetest.Traced(t, database.Pool, tracer, nil))
	generation, err := sessions.EnsureSession(t.Context(), signedInLogin)
	if err != nil {
		t.Fatalf("establish cookie session: %v", err)
	}
	seedPeople(t, database, signedInLogin)
	rig.cookie, err = http.ParseSetCookie(auth.IssueSessionCookie(signedInLogin, generation, testSigningKey, true))
	if err != nil {
		t.Fatalf("parse session cookie: %v", err)
	}
	rig.handler, _, _ = newTestServer(t, testServerOptions{
		store:    database,
		tracer:   tracer,
		identity: identity.CookieIdentity{SigningKey: testSigningKey, Sessions: sessions},
		envoyURL: listener.URL,
		settle:   time.Hour,
	})
	return rig
}

func (rig *expertPressRig) request(t *testing.T, tc expertPressCase) *httptest.ResponseRecorder {
	t.Helper()
	request := newDispatchRequest(t, tc.method, tc.path, tc.body, "")
	if tc.bearer {
		request.Header.Set("Authorization", "Bearer agent-token")
	} else {
		request.AddCookie(rig.cookie)
		request.Header.Set(displayTreesHeader, "1")
		if tc.method == http.MethodPost {
			request.Header.Set(contracts.DispatchLoginHeader, signedInLogin)
			request.Header.Set(contracts.IdempotencyKeyHeader, uuid.NewString())
		}
	}

	trace := &expertPressRequestTrace{}
	ctx := t.Context()
	observeListener := tc.name == expertPressSendName
	if observeListener {
		trace = &rig.sendTrace
		ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
			GetConn: trace.listenerRequestStarted, GotFirstResponseByte: trace.listenerFirstByte,
		})
	}
	request = request.WithContext(context.WithValue(ctx, expertPressTraceKey{}, trace))
	response := httptest.NewRecorder()
	started := time.Now()
	rig.handler.ServeHTTP(response, request)
	elapsed := time.Since(started)
	statements := trace.statementCounter.mark()
	trace.log(t, request, response, started, elapsed, statements, observeListener)

	body := response.Body.Bytes()
	if rig.responseDir != "" {
		path := filepath.Join(rig.responseDir, tc.name+".json")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatalf("save response bytes: %v", err)
		}
		t.Logf("raw_response=%s", path)
	}
	if response.Code != tc.status {
		snippet := body[:min(512, len(body))]
		t.Fatalf("status=%d, want %d; first %d response bytes: %q", response.Code, tc.status, len(snippet), snippet)
	}
	if rig.wantStatements != nil {
		want, ok := rig.wantStatements[tc.name]
		if !ok {
			t.Fatalf("no expected statement count for %s", tc.name)
		}
		if statements != want {
			t.Errorf("statement count = %d, want %d", statements, want)
		}
	}
	return response
}

func (rig *expertPressRig) send(t *testing.T, sessionID string) *httptest.ResponseRecorder {
	t.Helper()
	response := rig.request(t, expertPressCase{
		name: expertPressSendName, method: http.MethodPost, path: "/api/v1/agents/" + sessionID + "/messages",
		status: http.StatusCreated, body: map[string]string{"body": expertPressSendBody, "delivery": "steer"},
	})
	message := decodeExpertPressBody[model.Message](t, response)
	if len(message.Deliveries) != 1 {
		t.Fatalf("response attempts=%d, want 1", len(message.Deliveries))
	}
	attempt := message.Deliveries[0]
	if attempt.Attempt != 1 || attempt.SessionID != sessionID || attempt.State != "sent" {
		t.Fatalf("response attempt=%d session=%q state=%q, want 1 %q sent", attempt.Attempt, attempt.SessionID, attempt.State, sessionID)
	}
	if got := rig.sends.targets(); !equalStrings(got, []string{sessionID}) {
		t.Fatalf("fake listener sends=%v, want [%s]", got, sessionID)
	}
	var attempts, sent int
	err := rig.database.Pool.QueryRow(t.Context(), `
		select count(*), count(*) filter (
			where attempt = 1 and state = 'sent' and session_id = $2 and envelope_id = $3)
		from message_deliveries where message_id = $1
	`, message.ID, sessionID, "envelope-"+sessionID).Scan(&attempts, &sent)
	if err != nil {
		t.Fatalf("read stored Send attempts: %v", err)
	}
	if attempts != 1 || sent != 1 {
		t.Fatalf("stored Send attempts=%d sent_to_fake=%d, want 1 and 1", attempts, sent)
	}
	t.Logf("attempt=1 state=sent target=%s fake_send_posts=1", sessionID)
	return response
}

func decodeExpertPressBody[T any](t *testing.T, response *httptest.ResponseRecorder) T {
	t.Helper()
	var value T
	if err := json.Unmarshal(response.Body.Bytes(), &value); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	return value
}

type expertPressTraceKey struct{}

type expertPressSpanKind string

const (
	expertPressQuery             expertPressSpanKind = "db_query"
	expertPressBatch             expertPressSpanKind = "db_batch"
	expertPressAcquire           expertPressSpanKind = "db_pool_acquire"
	expertPressListenerFirstByte expertPressSpanKind = "fake_listener_client_to_first_byte"
)

type expertPressEvent struct {
	kind    expertPressSpanKind
	sql     string
	start   time.Time
	elapsed time.Duration
	pid     uint32
	failed  bool
}

type expertPressRequestTrace struct {
	statementCounter
	mu           sync.Mutex
	events       []expertPressEvent
	listenerFrom time.Time
	listenerName string
}

// The tracer shares no state between requests or pools. The marker selects the six
// requests. The access-log timing marker excludes work detached via detachedFrom,
// even when a background write starts before ServeHTTP returns.
type expertPressTracer struct{}

func expertPressTraceOf(ctx context.Context) *expertPressRequestTrace {
	trace, _ := ctx.Value(expertPressTraceKey{}).(*expertPressRequestTrace)
	if trace == nil || accesslog.TimingOf(ctx) == nil {
		return nil
	}
	return trace
}

type expertPressSpan struct {
	trace *expertPressRequestTrace
	start time.Time
	sql   string
}

func (expertPressTracer) TraceQueryStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if trace := expertPressTraceOf(ctx); trace != nil {
		span := expertPressSpan{trace: trace, start: time.Now(), sql: data.SQL}
		ctx = trace.statementCounter.TraceQueryStart(ctx, conn, data)
		return context.WithValue(ctx, expertPressQuery, span)
	}
	return ctx
}

func (expertPressTracer) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceQueryEndData) {
	if span, ok := ctx.Value(expertPressQuery).(expertPressSpan); ok {
		span.trace.statementCounter.TraceQueryEnd(ctx, conn, data)
		span.record(expertPressQuery, span.sql, conn, data.Err)
	}
}

func (expertPressTracer) TraceBatchStart(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchStartData) context.Context {
	if trace := expertPressTraceOf(ctx); trace != nil {
		span := expertPressSpan{trace: trace, start: time.Now()}
		ctx = trace.statementCounter.TraceBatchStart(ctx, conn, data)
		return context.WithValue(ctx, expertPressBatch, span)
	}
	return ctx
}

func (expertPressTracer) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	if span, ok := ctx.Value(expertPressBatch).(expertPressSpan); ok {
		span.trace.statementCounter.TraceBatchQuery(ctx, conn, data)
		// pgx consumes the results in order. This is cumulative from batch start,
		// including any earlier results and client work, not a server time per query.
		span.record("db_batch_statement_cumulative", data.SQL, conn, data.Err)
	}
}

func (expertPressTracer) TraceBatchEnd(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchEndData) {
	if span, ok := ctx.Value(expertPressBatch).(expertPressSpan); ok {
		span.trace.statementCounter.TraceBatchEnd(ctx, conn, data)
		span.record(expertPressBatch, "", conn, data.Err)
	}
}

func (expertPressTracer) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	if trace := expertPressTraceOf(ctx); trace != nil {
		return context.WithValue(ctx, expertPressAcquire, expertPressSpan{trace: trace, start: time.Now()})
	}
	return ctx
}

func (expertPressTracer) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	if span, ok := ctx.Value(expertPressAcquire).(expertPressSpan); ok {
		span.record(expertPressAcquire, "", data.Conn, data.Err)
	}
}

func (span expertPressSpan) record(kind expertPressSpanKind, sql string, conn *pgx.Conn, err error) {
	elapsed := time.Since(span.start)
	var pid uint32
	if conn != nil {
		pid = conn.PgConn().PID()
	}
	span.trace.mu.Lock()
	defer span.trace.mu.Unlock()
	span.trace.events = append(span.trace.events, expertPressEvent{
		kind: kind, sql: sql, start: span.start, elapsed: elapsed, pid: pid, failed: err != nil,
	})
}

// The direct Send's listener calls are sequential. These hooks measure the real
// client's time to first byte, including connection acquisition, against a local
// fake. They measure neither fake service alone nor a production delivery receipt.
func (trace *expertPressRequestTrace) listenerRequestStarted(_ string) {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	trace.listenerFrom = time.Now()
	trace.listenerName = ""
}

// The fixture receives each request after GetConn and before the first byte. The
// intercept only names the call; the existing fake serves it.
func (trace *expertPressRequestTrace) listenerRequestReceived(_ http.ResponseWriter, r *http.Request) bool {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	if !trace.listenerFrom.IsZero() {
		trace.listenerName = r.Method + " " + r.URL.Path
	}
	return false
}

func (trace *expertPressRequestTrace) listenerFirstByte() {
	now := time.Now()
	trace.mu.Lock()
	defer trace.mu.Unlock()
	if start := trace.listenerFrom; !start.IsZero() {
		trace.events = append(trace.events, expertPressEvent{
			kind: expertPressListenerFirstByte, sql: trace.listenerName, start: start, elapsed: now.Sub(start),
		})
		trace.listenerFrom = time.Time{}
	}
}

func (trace *expertPressRequestTrace) log(t *testing.T, request *http.Request, response *httptest.ResponseRecorder, started time.Time, elapsed time.Duration, statements int, observeListener bool) {
	t.Helper()
	trace.mu.Lock()
	defer trace.mu.Unlock()
	var dbElapsed, acquireElapsed time.Duration
	var calls int
	for _, event := range trace.events {
		switch event.kind {
		case expertPressQuery, expertPressBatch:
			dbElapsed += event.elapsed
			calls++
		case expertPressAcquire:
			acquireElapsed += event.elapsed
		}
	}
	// These are sums of client-side spans, which can overlap. Count a batch's span
	// once in the sum. Query spans include consumption of rows, not just server work.
	t.Logf("%s %s status=%d bytes=%d sha256=%x handler_started_utc=%s handler_elapsed=%s statements=%d db_client_calls=%d db_client_elapsed_sum=%s db_pool_acquire_elapsed_sum=%s",
		request.Method, request.URL.Path, response.Code, response.Body.Len(), sha256.Sum256(response.Body.Bytes()),
		started.UTC().Format(time.RFC3339Nano), elapsed, statements, calls, dbElapsed, acquireElapsed)
	for _, event := range trace.events {
		offset := event.start.Sub(started)
		switch {
		case event.kind == expertPressListenerFirstByte:
			t.Logf("%s offset=%s elapsed=%s request=%q", event.kind, offset, event.elapsed, event.sql)
		case event.sql != "":
			t.Logf("%s offset=%s elapsed=%s failed=%t backend_pid=%d sql=%q", event.kind, offset, event.elapsed, event.failed,
				event.pid, strings.Join(strings.Fields(event.sql), " "))
		default:
			t.Logf("%s offset=%s elapsed=%s failed=%t backend_pid=%d", event.kind, offset, event.elapsed, event.failed, event.pid)
		}
	}
	if observeListener {
		trace.logFirstAttempt(t, started)
	}
}

// Bound the first attempt on the baseline path from the pending route lookup to
// completion of the settlement COMMIT on the UPDATE's connection. This includes
// both listener calls, Dispatch work and database waits, not receipt by an agent.
// A path with different SQL markers should not manufacture the same measurement.
func (trace *expertPressRequestTrace) logFirstAttempt(t *testing.T, started time.Time) {
	t.Helper()
	var from time.Time
	var settlePID uint32
	var sawSend bool
	for _, event := range trace.events {
		if event.failed {
			continue
		}
		if event.kind == expertPressListenerFirstByte && event.sql == "POST /v1/messages/send" {
			sawSend = true
		}
		if event.kind != expertPressQuery {
			continue
		}
		switch sql := strings.TrimSpace(event.sql); {
		case from.IsZero() && strings.HasPrefix(sql, "select session_id from message_deliveries"):
			from = event.start
		case sawSend && strings.HasPrefix(sql, "update message_deliveries set envelope_id"):
			settlePID = event.pid
		case !from.IsZero() && settlePID != 0 && event.pid == settlePID && sql == "commit":
			t.Logf("first_attempt_client_bounds offset=%s elapsed=%s start=pending_route_lookup_start end=settle_commit_end settle_backend_pid=%d",
				from.Sub(started), event.start.Add(event.elapsed).Sub(from), settlePID)
			return
		}
	}
	t.Log("first_attempt_client_bounds unavailable: pending route lookup, fake send POST or settlement commit marker not found")
}
