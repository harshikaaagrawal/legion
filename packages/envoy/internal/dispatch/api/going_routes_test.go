package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/going"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// fakeAnswerer is the model of these tests: it answers with the frames the test named, and, when
// the test asks it to, makes the one search and the one body read a real answer makes first, so
// the closures the route hands the answerer are exercised rather than described. It calls no
// service and holds no credential.
type fakeAnswerer struct {
	// frames are emitted in order, the last of them ending the stream.
	frames []going.Event
	// searches, when set, is what the run searches for before it emits anything; the hits and
	// their bodies are kept for the test to read.
	searches string

	mu     sync.Mutex
	asked  []string
	hits   []going.Hit
	bodies map[string]string
}

func (f *fakeAnswerer) Run(ctx context.Context, request going.Request, emit func(going.Event) error) error {
	f.mu.Lock()
	f.asked = append(f.asked, request.Words)
	f.mu.Unlock()
	if f.searches != "" {
		hits, err := request.Search(ctx, f.searches)
		if err != nil {
			return emit(going.Fault(contracts.GoingErrorAnswerFailed))
		}
		bodies, err := request.Bodies(ctx, hits)
		if err != nil {
			return emit(going.Fault(contracts.GoingErrorAnswerFailed))
		}
		f.mu.Lock()
		f.hits, f.bodies = hits, bodies
		f.mu.Unlock()
	}
	for _, frame := range f.frames {
		if err := emit(frame); err != nil {
			return err
		}
	}
	return nil
}

// read answers what the run was asked, the hits it was given and their bodies.
func (f *fakeAnswerer) read() ([]string, []going.Hit, map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.asked, f.hits, f.bodies
}

// goingRoutesRig is the server the route tests drive: the mux, the record behind it (read
// directly, as the run's own writes reach it) and the store both run on.
type goingRoutesRig struct {
	handler  http.Handler
	server   *server
	database *store.Store
}

// newGoingRoutesRig is the server on answerer, whose clock (Deps.Clock) is a held fake
// (clocktest.Held): the wall clock plus what a test adds, so the server's moments and the
// database's now() that stamps a run's created_at and ends_at still agree, and a timer armed on it
// fires only when a test moves it. A run's window and its writes' deadline (startGoingRun) and a
// stream's deadline (streamGoingAnswer) are armed on that clock, so none of them ends inside a
// test's steps however long a loaded machine takes over them. Whether a run is past its ends_at is
// the database's own reading (goingRunStateOf), which no clock of the server's holds. A stream's
// wait between two reads (goingStreamPoll) runs on the wall clock (Deps.GoingStreamPollClock nil),
// so a stream still polls while nothing moves the held fake.
func newGoingRoutesRig(t *testing.T, answerer Answerer) goingRoutesRig {
	t.Helper()
	handler, database, deps, _ := newRegisteredTestServer(t, testServerOptions{answerer: answerer, clock: clocktest.Held()})
	return goingRoutesRig{handler: handler, server: directServer(deps), database: database}
}

// ask asks one question as login, answering the route's response.
func (rig goingRoutesRig) ask(t *testing.T, login string, body any) *httptest.ResponseRecorder {
	t.Helper()
	return dispatchRequest(t, rig.handler, http.MethodPost, "/api/v1/going/requests", body, login)
}

// askedRun is the run a POST answers, which is the row the record stored.
type askedRun struct {
	ID        string    `json:"id"`
	Project   string    `json:"project"`
	Words     string    `json:"words"`
	CreatedAt time.Time `json:"created_at"`
	EndsAt    time.Time `json:"ends_at"`
}

// stream reads one run's stream as login, resuming after lastEventID when it is not empty.
func (rig goingRoutesRig) stream(t *testing.T, id, login, lastEventID string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/going/requests/"+id+"/stream", nil)
	if login != "" {
		request.Header.Set("X-Dispatch-User", login)
	}
	if lastEventID != "" {
		request.Header.Set("Last-Event-ID", lastEventID)
	}
	response := httptest.NewRecorder()
	rig.handler.ServeHTTP(response, request)
	return response
}

// askUnder asks one question under a bearer token, which is how every credential with no cookie
// behind it asks one: a person's own dsp_ token, and the deployment's shared token.
func (rig goingRoutesRig) askUnder(t *testing.T, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	return agentRequest(t, rig.handler, http.MethodPost, "/api/v1/going/requests", body, token)
}

// streamUnder reads one run's stream under a bearer token.
func (rig goingRoutesRig) streamUnder(t *testing.T, id, token string) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest(http.MethodGet, "/api/v1/going/requests/"+id+"/stream", nil)
	request.Header.Set("Authorization", "Bearer "+token)
	response := httptest.NewRecorder()
	rig.handler.ServeHTTP(response, request)
	return response
}

// awaitTerminal waits for the run to have stored its ending and answers every frame it holds,
// rendered "<sequence> <name> <data>" as going_test.go renders them. It reads the run's frames at
// the shared wait's pace and gives up at its bound, the test binary's deadline less testwait's
// margin (testwait.Until); a run that never ends fails naming how many frames it held.
func (rig goingRoutesRig) awaitTerminal(t *testing.T, id string) []string {
	t.Helper()
	var stored []goingEvent
	testwait.Until(t, "the run to store its ending (the frames it holds)", func() (int, bool) {
		var err error
		stored, _, err = rig.server.readGoingStream(context.Background(), id, 0)
		if err != nil {
			t.Fatalf("read the run's frames: %v", err)
		}
		return len(stored), len(stored) > 0 && stored[len(stored)-1].Event.Terminal()
	})
	rendered := make([]string, 0, len(stored))
	for _, frame := range stored {
		data, err := json.Marshal(frame.Event.Data)
		if err != nil {
			t.Fatalf("marshal frame %d: %v", frame.Sequence, err)
		}
		rendered = append(rendered, fmt.Sprintf("%d %s %s", frame.Sequence, frame.Event.Name, data))
	}
	return rendered
}

// seedGoingProject records a project and an issue the answer's search can find, and answers the
// issue's key and title.
func seedGoingProject(t *testing.T, handler http.Handler, project string) (string, string) {
	t.Helper()
	if created := dispatchRequest(t, handler, http.MethodPost, "/api/v1/projects", map[string]any{
		"key": project, "name": project + " project",
	}, "alice"); created.Code != http.StatusCreated {
		t.Fatalf("create project %s: status=%d body=%s", project, created.Code, created.Body.String())
	}
	const title = "The pelican migration"
	issue := dispatchRequest(t, handler, http.MethodPost, "/api/v1/issues", map[string]any{
		"project": project, "title": title, "spec": "# Spec\n\nThe pelicans arrive in spring.",
	}, "alice")
	if issue.Code != http.StatusCreated {
		t.Fatalf("create an issue in %s: status=%d body=%s", project, issue.Code, issue.Body.String())
	}
	return decodeBody[struct {
		Key string `json:"key"`
	}](t, issue).Key, title
}

// The POST records the question and answers its run, and the answer that runs behind it reaches
// the record: the words, the hits of the project's own search and each hit's text are what the
// answerer is given, and every frame it emits is stored in order, the last of them ending the
// stream.
func TestGoingRequestRecordsTheQuestionAndItsFramesReachTheRecord(t *testing.T) {
	t.Parallel()
	answerer := &fakeAnswerer{
		searches: "pelican",
		frames: []going.Event{
			going.Text("The pelicans "),
			going.Text("arrive in spring."),
			going.Item(going.Hit{Kind: "issue", ID: "SEED-1", Title: "The pelican migration", Href: "/issues/SEED-1"}),
			going.End(4, 1),
		},
	}
	rig := newGoingRoutesRig(t, answerer)
	issueKey, issueTitle := seedGoingProject(t, rig.handler, "GOI")

	response := rig.ask(t, "alice", map[string]any{"words": "when do the pelicans arrive?", "project": "GOI"})
	if response.Code != http.StatusCreated {
		t.Fatalf("ask: status=%d body=%s", response.Code, response.Body.String())
	}
	run := decodeBody[askedRun](t, response)
	if run.ID == "" || run.Words != "when do the pelicans arrive?" || run.Project != "GOI" {
		t.Fatalf("the POST answered %+v, want the stored run of that question", run)
	}
	if window := run.EndsAt.Sub(run.CreatedAt); window != contracts.GoingRunWindow {
		t.Errorf("the run's window is %v, want %v", window, contracts.GoingRunWindow)
	}
	recorded, err := rig.server.readGoingRequest(context.Background(), run.ID)
	if err != nil {
		t.Fatalf("read the recorded run: %v", err)
	}
	if !recorded.Author.SameAs(goingAsker) || recorded.Words != run.Words || recorded.Project != "GOI" {
		t.Fatalf("the record holds %+v, want alice's GOI question", recorded)
	}

	frames := rig.awaitTerminal(t, run.ID)
	// The payloads read back in the key order jsonb stores them in, which is what the stream
	// writes: the frame a reader is written is the frame that was stored, byte for byte.
	want := []string{
		`1 text {"text":"The pelicans "}`,
		`2 text {"text":"arrive in spring."}`,
		`3 item {"id":"SEED-1","href":"/issues/SEED-1","kind":"issue","title":"The pelican migration"}`,
		`4 end {"items":1,"words":4}`,
	}
	if strings.Join(frames, "\n") != strings.Join(want, "\n") {
		t.Fatalf("the record holds\n%s\nwant\n%s", strings.Join(frames, "\n"), strings.Join(want, "\n"))
	}

	asked, hits, bodies := answerer.read()
	if len(asked) != 1 || asked[0] != run.Words {
		t.Fatalf("the answerer was asked %q, want the one question %q", asked, run.Words)
	}
	var found *going.Hit
	for index, hit := range hits {
		if hit.Kind == "issue" && hit.ID == issueKey {
			found = &hits[index]
		}
	}
	if found == nil {
		t.Fatalf("the answerer's search answered %+v, want the seeded issue %s among them", hits, issueKey)
	}
	if found.Title != issueTitle || found.Href == "" {
		t.Errorf("the issue hit is %+v, want the issue's own title %q and its href", *found, issueTitle)
	}
	if body := bodies[found.Key()]; !strings.Contains(body, "pelicans arrive in spring") {
		t.Errorf("the hit's body is %q, want the issue's own text", body)
	}
}

// The question itself is held to its bounds: blank words are no question, and a question past
// contracts.GoingWordsMax is refused as search refuses a query past its own cap. Neither records
// a run.
func TestGoingRequestRefusesAQuestionItCannotAsk(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, &fakeAnswerer{frames: []going.Event{going.End(0, 0)}})

	for name, words := range map[string]any{"missing": nil, "blank": "   "} {
		t.Run("words "+name, func(t *testing.T) {
			response := rig.ask(t, "alice", map[string]any{"words": words, "project": ""})
			refusal := decodeBody[struct {
				Code string `json:"code"`
			}](t, response)
			if response.Code != http.StatusBadRequest || refusal.Code != "GOING_INPUT" {
				t.Fatalf("status=%d code=%q, want 400 GOING_INPUT", response.Code, refusal.Code)
			}
		})
	}
	for name, over := range overCapCases(contracts.GoingWordsMax) {
		t.Run("words "+name, func(t *testing.T) {
			response := rig.ask(t, "alice", map[string]any{"words": over.text})
			assertCapExceeded(t, "ask", response, "words", over.length, contracts.GoingWordsMax, "")
		})
	}

	var runs int
	if err := rig.database.Pool.QueryRow(context.Background(), `select count(*) from going_requests`).Scan(&runs); err != nil {
		t.Fatalf("count the recorded runs: %v", err)
	}
	if runs != 0 {
		t.Fatalf("%d runs were recorded, want none: a question the route refuses is never asked", runs)
	}
}

// A credential scoped to one project asks of any project, as a credential that names no project
// does (INFRA-4799): of another project, of every project, and of its own, each question recorded
// with the project its body names.
func TestAProjectScopedCallerAsksAnotherProjectAndEveryProject(t *testing.T) {
	t.Parallel()
	rig := newBrokerTokenRig(t)
	caller := newBrokerCaller(t)
	const token = "a-token-scoped-to-one-project"
	rig.broker.Says(token, liveNamedToken(caller.jkt))
	seedProject(t, rig, brokerTestProject, "Broker")
	seedProject(t, rig, "OTH", "Other")

	for _, asked := range []struct{ name, project string }{
		{"another project", "OTH"},
		{"every project", ""},
		{"its own project", brokerTestProject},
	} {
		t.Run(asked.name, func(t *testing.T) {
			response := rig.serve(caller.presenting(t, http.MethodPost, "/api/v1/going/requests", token, map[string]any{
				"words": "what is going on in " + asked.name + "?", "project": asked.project,
			}))
			if response.Code != http.StatusCreated {
				t.Fatalf("asking of %s: status=%d body=%s, want 201", asked.name, response.Code, response.Body.String())
			}
			if recorded := decodeBody[goingRequest](t, response); recorded.Project != asked.project {
				t.Fatalf("the question was recorded of project %q, want %q", recorded.Project, asked.project)
			}
		})
	}
}

// The stream is the stored frames, in order: each one its sequence as the frame's id, its name
// as the event and the stored JSON as the data, and the stream ends on the terminal frame.
// Last-Event-ID answers the frames past the one a reader holds, which is what a reader that
// dropped asks for.
func TestGoingStreamReplaysStoredFramesAndResumes(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)
	run, err := rig.server.recordGoingRequest(context.Background(), goingAsker, "GOI", "who closed it?")
	if err != nil {
		t.Fatalf("record the run: %v", err)
	}
	ctx := context.Background()
	for _, frame := range []going.Event{going.Text("Nobody "), going.Text("has.")} {
		if _, err := appendGoingEvent(ctx, rig.database.Pool, run.ID, frame); err != nil {
			t.Fatalf("append %s: %v", frame.Name, err)
		}
	}
	if _, err := endGoingRun(ctx, rig.database.Pool, run.ID, going.End(2, 0)); err != nil {
		t.Fatalf("end the run: %v", err)
	}

	whole := rig.stream(t, run.ID, "alice", "")
	if whole.Code != http.StatusOK {
		t.Fatalf("stream: status=%d body=%s", whole.Code, whole.Body.String())
	}
	if kind := whole.Header().Get("Content-Type"); kind != "text/event-stream" {
		t.Errorf("Content-Type = %q, want text/event-stream", kind)
	}
	if cache := whole.Header().Get("Cache-Control"); cache != "no-cache" {
		t.Errorf("Cache-Control = %q, want no-cache", cache)
	}
	// The ending's payload in the key order the record stored it in (jsonb's), since the stream
	// writes the frame that was stored and not one it marshals again.
	const ending = "id: 3\nevent: end\ndata: {\"items\":0,\"words\":2}\n\n"
	want := "id: 1\nevent: text\ndata: {\"text\":\"Nobody \"}\n\n" +
		"id: 2\nevent: text\ndata: {\"text\":\"has.\"}\n\n" + ending
	if whole.Body.String() != want {
		t.Fatalf("the stream wrote\n%q\nwant\n%q", whole.Body.String(), want)
	}

	resumed := rig.stream(t, run.ID, "alice", "2")
	if resumed.Code != http.StatusOK {
		t.Fatalf("resumed stream: status=%d body=%s", resumed.Code, resumed.Body.String())
	}
	if got := resumed.Body.String(); got != ending {
		t.Fatalf("resuming after frame 2 wrote %q, want the ending alone", got)
	}
	if done := rig.stream(t, run.ID, "alice", "3"); done.Body.String() != "" {
		t.Fatalf("resuming after the ending wrote %q, want nothing: the stream is over", done.Body.String())
	}
}

// goingStreamSink is one reader of an open stream: it keeps what the handler wrote and says when
// the handler flushed, so a test acts at a point the handler has reached rather than after a
// sleep. The body is held behind a mutex because the handler writes it on a goroutine of its own
// while the test reads it.
type goingStreamSink struct {
	header  http.Header
	flushed chan struct{}

	mu   sync.Mutex
	body strings.Builder
}

func (s *goingStreamSink) Header() http.Header { return s.header }

func (s *goingStreamSink) WriteHeader(int) {}

func (s *goingStreamSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.body.Write(p)
}

// Flush says one flush happened and never blocks: the handler flushes its headers before it
// reads anything and then every frame it writes, and a test waits for the first of those.
func (s *goingStreamSink) Flush() {
	select {
	case s.flushed <- struct{}{}:
	default:
	}
}

// text is what the handler has written so far.
func (s *goingStreamSink) text() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.body.String()
}

// A stream ends on the frame that ends it and never on the run merely holding one. One poll
// reads the frames and the run's state at two moments, so an ending committed between them is in
// the state's answer and in no frame the reader was handed: a reader that stopped there would
// close a stream that never carried its ending, which is the one way a stream may not end. The
// lock asks for that order rather than waiting for it to happen: the ending is written and held
// uncommitted, under a lock on going_requests that the state read (goingRunStateOf) needs and the
// frames read (goingEventsAfter) does not, so every frames read answers nothing, and committed
// only once the state read is waiting on that lock, so the state it answers holds an ending no
// frames read could have seen.
//
// The lock meets the state read after the frames read only on a connection that has prepared
// both. A poll sends the two in one pipelined batch (readGoingStream), and pgx, in its default
// mode (QueryExecModeCacheStatement), prepares every statement of a batch its connection has not
// prepared before it binds and runs any of them. Preparing the state read takes its lock on
// going_requests, so on a connection new to it the whole batch waits on the lock before the
// frames read runs, and that read then answers the committed ending itself. On a connection that
// prepared both, the batch runs the frames read and only then binds the state read, and
// PostgreSQL takes a prepared statement's locks at its bind. So the server's store is one
// connection (storetest.SingleConnection), which every poll of the stream takes, and the row
// reads from it, between the stream's first poll and its second, that both statements are
// prepared there. The row's own statements - the staged ends_at, the ending's transaction and its
// reads of pg_locks and pg_stat_activity - run on base, a second pool on the same database that
// the server never uses, so none of them takes the stream's connection or waits behind it;
// recordGoingRequest and appendGoingEvent run on the server's store before the stream opens.
//
// The stream's wait between two reads runs on a fake (Deps.GoingStreamPollClock), so the row
// picks the poll the lock meets: the stream's first poll, which found nothing past frame 2, has
// armed its wait before the lock is taken, and the row moves the fake to that wait only once the
// ending is held, so the second poll's state read is the one that waits on the lock, and the row
// reads in pg_locks and pg_stat_activity that the backend waiting there is the stream's, at that
// statement. A state that holds an ending the reader has not reached sends the stream to read
// again at once, arming no wait, so a wait armed after the commit says the state read missed the
// ending, and the row would prove nothing; the frames reads goingFramesReads counts, three, say
// the ending fell between the second poll's two reads. The stream's own deadline is armed on a
// held clock (clocktest.Held), as newGoingRoutesRig arms it, and ends inside no step of the row,
// but each poll also asks the database whether the run is past its ends_at, by the database's
// now() (goingRunStateOf), which no fake holds: a poll that read it so would end the run itself
// with the deadline's error in the place of the row's ending. So the run's ends_at is staged
// pastTheRun ahead of the database's now() before the stream opens, and no poll reads the run
// past it however long the row's steps take.
func TestGoingStreamCarriesAnEndingStoredBetweenItsTwoReads(t *testing.T) {
	t.Parallel()
	polls := clocktest.New(time.Now())
	start := polls.Now()
	// The row proves its subject only where the stream's second frames read misses the ending
	// and its state read answers it, so the stream reads its frames a third time: the server's
	// store counts the stream's frames reads (goingFramesReads). That store is one connection
	// (storetest.SingleConnection, which storetest.Traced reopens at one), so every poll of the
	// stream runs on the connection its first poll prepared both statements on. base, the pool it
	// is opened from, is the row's own, and the server never takes a connection of it.
	reads := &goingFramesReads{}
	base := storetest.Open(t)
	handler, database, deps, _ := newRegisteredTestServer(t, testServerOptions{store: storetest.SingleConnection(t, base), clock: clocktest.Held(), goingStreamPollClock: polls, tracer: reads})
	rig := goingRoutesRig{handler: handler, server: directServer(deps), database: database}
	ctx := context.Background()
	run, err := rig.server.recordGoingRequest(ctx, goingAsker, "", "who is answering this?")
	if err != nil {
		t.Fatalf("record the run: %v", err)
	}
	staged, err := base.Pool.Exec(ctx, `update going_requests set ends_at = now() + make_interval(secs => $2) where id = $1::uuid`,
		run.ID, pastTheRun.Seconds())
	if err != nil || staged.RowsAffected() != 1 {
		t.Fatalf("stage the run's ends_at ahead of the database's now(): %d rows (%v)", staged.RowsAffected(), err)
	}
	for _, frame := range []going.Event{going.Text("Nobody "), going.Text("has.")} {
		if _, err := appendGoingEvent(ctx, rig.database.Pool, run.ID, frame); err != nil {
			t.Fatalf("append %s: %v", frame.Name, err)
		}
	}

	// A reader holding frame 2, polling for whatever comes after it.
	sink := &goingStreamSink{header: http.Header{}, flushed: make(chan struct{}, 4)}
	request := httptest.NewRequest(http.MethodGet, "/api/v1/going/requests/"+run.ID+"/stream", nil)
	request.Header.Set("X-Dispatch-User", "alice")
	request.Header.Set("Last-Event-ID", "2")
	served := make(chan struct{})
	go func() {
		defer close(served)
		rig.handler.ServeHTTP(sink, request)
	}()
	polls.AwaitArmedAt(t, "the stream's wait after its first poll, which read nothing past frame 2", start.Add(goingStreamPoll))

	// Between its two polls the stream holds no connection, so the server's one connection is
	// read here as the second poll will find it: its backend, which the row looks for among the
	// lock's waiters below, and the frames read and the state read both prepared on it, which is
	// what leaves the state read's lock to its bind, after the frames read has run.
	var backend uint32
	var prepared int
	if err := rig.database.Pool.QueryRow(ctx, `
		select pg_backend_pid(), count(distinct statement) from pg_prepared_statements where statement = any($1::text[])
	`, []string{goingEventsAfter, goingRunStateOf}).Scan(&backend, &prepared); err != nil {
		t.Fatalf("read the statements the stream's connection has prepared: %v", err)
	}
	if prepared != 2 {
		t.Fatalf("the stream's connection (backend %d) has prepared %d of its poll's two statements, want both: its second poll would prepare the state read, and wait on the lock there, before its frames read runs", backend, prepared)
	}

	ending, err := base.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("open the transaction that ends the run: %v", err)
	}
	defer ending.Rollback(ctx)
	if _, err := ending.Exec(ctx, `lock table going_requests in access exclusive mode`); err != nil {
		t.Fatalf("lock going_requests: %v", err)
	}
	if _, err := ending.Exec(ctx, `
		insert into going_events (request_id, sequence, name, data)
		values ($1::uuid, 3, $2, '{"items":0,"words":2}'::jsonb)
	`, run.ID, contracts.GoingEventEnd); err != nil {
		t.Fatalf("store the ending: %v", err)
	}
	// The stream's second poll, on that one connection: its batch runs the frames read, which
	// answers nothing past frame 2 while the ending is uncommitted, and then binds the state read,
	// whose lock on going_requests waits on the ending's. The row reads pg_locks on base, so its
	// wait never asks for the connection the stream holds.
	polls.Advance(goingStreamPoll)
	testwait.Until(t, "the stream's state read waiting on going_requests (the waiters pg_locks holds)", func() (int, bool) {
		var waiting int
		if err := base.Pool.QueryRow(ctx, `
			select count(*) from pg_locks where relation = 'going_requests'::regclass and not granted
			  and database = (select oid from pg_database where datname = current_database())
		`).Scan(&waiting); err != nil {
			t.Fatalf("read what is waiting on going_requests: %v", err)
		}
		return waiting, waiting > 0
	})
	// The waiter is the stream's backend, at its state read: pg_stat_activity names the statement
	// a backend waits at.
	var waitingAt string
	if err := base.Pool.QueryRow(ctx, `
		select coalesce((select a.query from pg_stat_activity a where a.pid = $1 and exists (
		  select from pg_locks l where l.pid = a.pid and l.relation = 'going_requests'::regclass and not l.granted
		)), '')
	`, backend).Scan(&waitingAt); err != nil {
		t.Fatalf("read where the stream's backend waits: %v", err)
	}
	if waitingAt != goingRunStateOf {
		t.Fatalf("the stream's backend %d waits on going_requests at %q, want its state read (goingRunStateOf): the lock the row holds is not what the second poll's state read waits on", backend, waitingAt)
	}

	if err := ending.Commit(ctx); err != nil {
		t.Fatalf("commit the ending: %v", err)
	}

	testwait.Until(t, "the stream's end once its run's ending committed (the waits it armed since)", func() ([]time.Time, bool) {
		armed := polls.Armed()
		select {
		case <-served:
			return armed, true
		default:
		}
		if len(armed) > 0 {
			t.Fatalf("the stream armed another wait (%v) once the ending committed: the state read the lock held did not answer the ending, so no ending fell between the stream's two reads", armed)
		}
		return armed, false
	})
	want := "id: 3\nevent: " + contracts.GoingEventEnd + "\ndata: {\"items\":0,\"words\":2}\n\n"
	if got := sink.text(); got != want {
		t.Fatalf("the stream wrote %q, want the ending %q: the frame a run ended on reaches the reader waiting for it", got, want)
	}
	if n := reads.n.Load(); n != 3 {
		t.Fatalf("the stream read its frames %d times, want 3 (the first poll, the second whose frames read missed the ending its state read held, and the read that state sent it to): "+
			"no ending was stored between the stream's two reads, so the row proves nothing of a stream that ends on the run merely holding one", n)
	}
}

// goingFramesReads counts the frames reads (goingEventsAfter) a going stream sends inside its
// polls' pipelined batches (readGoingStream).
type goingFramesReads struct{ n atomic.Int64 }

func (r *goingFramesReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (r *goingFramesReads) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (r *goingFramesReads) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (r *goingFramesReads) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if data.SQL == goingEventsAfter {
		r.n.Add(1)
	}
}

func (r *goingFramesReads) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// A run nobody asked for, an id that could be nobody's, and a run that is somebody else's are
// one answer, word for word: an id tells a caller nothing it did not already know.
func TestGoingStreamAnswersEveryRunItWillNotServeAlike(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)
	mine, err := rig.server.recordGoingRequest(context.Background(), goingAsker, "", "what is going on?")
	if err != nil {
		t.Fatalf("record the run: %v", err)
	}

	answers := map[string]*httptest.ResponseRecorder{
		"a run nobody asked for":   rig.stream(t, "00000000-0000-4000-8000-00000000000a", "alice", ""),
		"an id that is not a uuid": rig.stream(t, "not-a-uuid", "alice", ""),
		"another caller's run":     rig.stream(t, mine.ID, "bob", ""),
	}
	for name, response := range answers {
		if response.Code != http.StatusNotFound {
			t.Fatalf("%s: status=%d body=%s, want 404", name, response.Code, response.Body.String())
		}
		refusal := decodeBody[refusalAnswer](t, response)
		if refusal.Code != apicode.GoingRequestNotFound.V1Name() {
			t.Fatalf("%s: code=%q, want %s", name, refusal.Code, apicode.GoingRequestNotFound.V1Name())
		}
	}
	bodies := map[string]bool{}
	for _, response := range answers {
		bodies[response.Body.String()] = true
	}
	if len(bodies) != 1 {
		t.Fatalf("the three refusals read %v, want one body for all three", bodies)
	}
}

// The case no live run can fake: the pod that took the POST is gone, so the run is past its
// ends_at with no ending stored and nothing is writing it. The reader ends it itself, with the
// deadline's error, and stores it, so the next reader of that run is answered the same ending.
func TestGoingStreamEndsARunWhosePodIsGone(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)
	var id string
	if err := rig.database.Pool.QueryRow(context.Background(), `
		insert into going_requests (author, project, words, created_at, ends_at)
		values ('{"kind":"user","id":"alice"}'::jsonb, '', 'what happened to the pod?',
		        now() - interval '2 minutes', now() - interval '90 seconds')
		returning id::text
	`).Scan(&id); err != nil {
		t.Fatalf("write the run of a pod that died: %v", err)
	}

	response := rig.stream(t, id, "alice", "")
	if response.Code != http.StatusOK {
		t.Fatalf("stream: status=%d body=%s", response.Code, response.Body.String())
	}
	want := fmt.Sprintf("id: 1\nevent: %s\ndata: {\"code\":\"%s\"}\n\n", contracts.GoingEventError, contracts.GoingErrorAnswerDidNotArrive)
	if response.Body.String() != want {
		t.Fatalf("the stream wrote %q, want the deadline's error %q", response.Body.String(), want)
	}
	stored, err := readGoingTerminalEvent(context.Background(), rig.database.Pool, id)
	if err != nil {
		t.Fatalf("read the stored ending: %v", err)
	}
	if stored.Sequence != 1 || stored.Event.Name != contracts.GoingEventError {
		t.Fatalf("the record holds %+v, want the deadline's error stored as the run's one ending", stored)
	}
	if again := rig.stream(t, id, "alice", ""); again.Body.String() != want {
		t.Fatalf("reading it again wrote %q, want the stored ending %q", again.Body.String(), want)
	}
}

// The capability route says whether a model is configured and nothing else, to any caller
// Dispatch admits - a pod holding nothing but an agent token included - so no endpoint,
// deployment name or credential can be read from it.
func TestGoingCapabilitySaysWhetherAModelIsConfigured(t *testing.T) {
	t.Parallel()
	none, _, _, _ := newRegisteredTestServer(t, testServerOptions{})
	response := sessionRequest(t, none, http.MethodGet, "/api/v1/going/capability", nil)
	if response.Code != http.StatusOK || strings.TrimSpace(response.Body.String()) != `{"model_configured":false}` {
		t.Fatalf("with no model: status=%d body=%s, want {\"model_configured\":false}", response.Code, response.Body.String())
	}

	configured, _, _, _ := newRegisteredTestServer(t, testServerOptions{answerer: &fakeAnswerer{}})
	answered := sessionRequest(t, configured, http.MethodGet, "/api/v1/going/capability", nil)
	if answered.Code != http.StatusOK || strings.TrimSpace(answered.Body.String()) != `{"model_configured":true}` {
		t.Fatalf("with a model: status=%d body=%s, want {\"model_configured\":true}", answered.Code, answered.Body.String())
	}
	if body := answered.Body.String(); strings.Contains(body, "fake:model") || strings.Contains(body, "identity") {
		t.Fatalf("the capability names a configured value: %s", body)
	}
	if unauthenticated := dispatchRequest(t, configured, http.MethodGet, "/api/v1/going/capability", nil, ""); unauthenticated.Code != http.StatusUnauthorized {
		t.Fatalf("with no credential: status=%d body=%s, want 401", unauthenticated.Code, unauthenticated.Body.String())
	}
}

// With no model configured the question is recorded all the same and its stream carries the
// error that says so, which is how a reader learns it: the POST answers exactly as it does with
// a model, since nothing of this route's own status says what the deployment configured.
func TestGoingRequestWithNoModelConfiguredStreamsThatFault(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)

	response := rig.ask(t, "alice", map[string]any{"words": "is anybody answering?"})
	if response.Code != http.StatusCreated {
		t.Fatalf("ask with no model: status=%d body=%s", response.Code, response.Body.String())
	}
	run := decodeBody[askedRun](t, response)
	if frames := rig.awaitTerminal(t, run.ID); len(frames) != 1 ||
		frames[0] != fmt.Sprintf(`1 %s {"code":"%s"}`, contracts.GoingEventError, contracts.GoingErrorNoModelConfigured) {
		t.Fatalf("the record holds %v, want the one no-model-configured frame", frames)
	}

	stream := rig.stream(t, run.ID, "alice", "")
	want := fmt.Sprintf("id: 1\nevent: %s\ndata: {\"code\":\"%s\"}\n\n", contracts.GoingEventError, contracts.GoingErrorNoModelConfigured)
	if stream.Code != http.StatusOK || stream.Body.String() != want {
		t.Fatalf("the stream wrote %q (status %d), want %q", stream.Body.String(), stream.Code, want)
	}
}

// A run is served to the credential that asked it and to no other, whole identity against whole
// identity: two personal tokens of different owners each resolve as {Kind: "session", ID: "",
// Owner: &owner} (agent_tokens.go), so a comparison of kind and id alone - model.Actor.SameAs -
// would hand Bob every run Alice asked under her own token.
func TestGoingStreamRefusesAnotherOwnersPersonalToken(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)
	alice := personalTokenOwnedBy(t, rig.database, "alice", model.ScopePerson)
	bob := personalTokenOwnedBy(t, rig.database, "bob", model.ScopePerson)

	asked := rig.askUnder(t, alice, map[string]any{"words": "who owns the broadcast order?"})
	if asked.Code != http.StatusCreated {
		t.Fatalf("ask under alice's token: status=%d body=%s", asked.Code, asked.Body.String())
	}
	run := decodeBody[askedRun](t, asked)
	rig.awaitTerminal(t, run.ID)

	refused := rig.streamUnder(t, run.ID, bob)
	if refused.Code != http.StatusNotFound {
		t.Fatalf("bob's token reading alice's run: status=%d body=%s, want 404", refused.Code, refused.Body.String())
	}
	if refusal := decodeBody[refusalAnswer](t, refused); refusal.Code != apicode.GoingRequestNotFound.V1Name() {
		t.Fatalf("bob's token reading alice's run: code=%q, want %s", refusal.Code, apicode.GoingRequestNotFound.V1Name())
	}
	own := rig.streamUnder(t, run.ID, alice)
	if own.Code != http.StatusOK || own.Body.String() == "" {
		t.Fatalf("alice's own token reading her run: status=%d body=%q, want the run's frames", own.Code, own.Body.String())
	}
}

// A run an earlier build stored keeps its asker's owner in the case that build wrote it, and no
// backfill rewrites it, while the token that asked it now resolves with its owner canonical. The
// stream compares the two through model.Actor.SameCredential, which reads an owner in its
// canonical form on both sides, so the run is served to the token that asked it. The run is
// asked through the route and its author's owner then restated under "Dana@Example.COM", in case
// only, as such a build stored it.
func TestAGoingRunAskedUnderAnEarlierBuildsOwnerAnswersItsCanonicalOwner(t *testing.T) {
	t.Parallel()
	const owner, stored = "dana@example.com", "Dana@Example.COM"
	rig := newGoingRoutesRig(t, nil)
	dana := personalTokenOwnedBy(t, rig.database, owner, model.ScopePerson)

	asked := rig.askUnder(t, dana, map[string]any{"words": "who asked this run?"})
	if asked.Code != http.StatusCreated {
		t.Fatalf("ask under dana's token: status=%d body=%s", asked.Code, asked.Body.String())
	}
	run := decodeBody[askedRun](t, asked)
	rig.awaitTerminal(t, run.ID)
	if moved, err := rig.database.Pool.Exec(context.Background(),
		`update going_requests set author = jsonb_set(author, '{owner}', to_jsonb($2::text)) where id = $1::uuid`, run.ID, stored); err != nil {
		t.Fatalf("store the run under the owner %s: %v", stored, err)
	} else if moved.RowsAffected() != 1 {
		t.Fatalf("restated %d run(s) with id %s, want the run", moved.RowsAffected(), run.ID)
	}
	recorded, err := rig.server.readGoingRequest(context.Background(), run.ID)
	if err != nil {
		t.Fatalf("read the recorded run: %v", err)
	}
	if recorded.Author.Owner == nil || *recorded.Author.Owner != stored {
		t.Fatalf("the record holds the author %+v, want the owner %s an earlier build stored", recorded.Author, stored)
	}

	response := rig.streamUnder(t, run.ID, dana)
	if response.Code != http.StatusOK {
		t.Fatalf("the going run asked under the owner %s answers %d to the same token's canonical owner %s, want 200", stored, response.Code, owner)
	}
	want := fmt.Sprintf("id: 1\nevent: %s\ndata: {\"code\":\"%s\"}\n\n", contracts.GoingEventError, contracts.GoingErrorNoModelConfigured)
	if response.Body.String() != want {
		t.Fatalf("the stream wrote %q, want the run's one frame %q", response.Body.String(), want)
	}
}

// The POST refuses a credential that names nobody and records nothing. The deployment's shared
// token resolves as {} (server.go), so the run it asked for would name no session, no person
// and no workload, and the stream serves such a run to nobody: the model would be called and
// the deployment's paced quota spent on frames every reader of them is answered 404.
func TestGoingRequestRefusesAnAskerThatNamesNobody(t *testing.T) {
	t.Parallel()
	answerer := &fakeAnswerer{frames: []going.Event{going.End(1, 0)}}
	rig := newGoingRoutesRig(t, answerer)

	asked := rig.askUnder(t, "agent-token", map[string]any{"words": "whose run is this?"})
	if asked.Code != http.StatusForbidden {
		t.Fatalf("ask under the shared token: status=%d body=%s, want 403", asked.Code, asked.Body.String())
	}
	if refusal := decodeBody[refusalAnswer](t, asked); refusal.Code != apicode.GoingAskerNamesNobody.V1Name() {
		t.Fatalf("ask under the shared token: code=%q, want %s", refusal.Code, apicode.GoingAskerNamesNobody.V1Name())
	}
	var recorded int
	if err := rig.database.Pool.QueryRow(context.Background(), `select count(*) from going_requests`).Scan(&recorded); err != nil {
		t.Fatalf("count the recorded runs: %v", err)
	}
	if recorded != 0 {
		t.Fatalf("the refused ask recorded %d runs, want none", recorded)
	}
	if questions, _, _ := answerer.read(); len(questions) != 0 {
		t.Fatalf("the refused ask reached the model with %q, want nothing asked of it", questions)
	}
}

// A run whose recorded author names nobody is nobody's to read: model.Actor.SameCredential
// calls two credentials that name nobody the one credential, so that comparison alone would
// serve a row authored by {} to the deployment's shared token, which resolves as {} too. The
// POST refuses an asker that names nobody and records nothing, so the row is written straight
// to the record here. The pod's run that follows is what the rest of the same comparison
// rests on: {Service: &subject} carries the same empty kind and id as {}, so comparing kind
// and id alone - SameAs - would serve the pod's run to the shared token.
func TestGoingStreamRefusesARunWhoseAuthorNamesNobody(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)

	nobodys, err := rig.server.recordGoingRequest(context.Background(), model.Actor{}, "", "whose run is this?")
	if err != nil {
		t.Fatalf("record a run naming nobody: %v", err)
	}
	refused := rig.streamUnder(t, nobodys.ID, "agent-token")
	if refused.Code != http.StatusNotFound {
		t.Fatalf("the shared token reading a run naming nobody: status=%d body=%s, want 404", refused.Code, refused.Body.String())
	}
	if refusal := decodeBody[refusalAnswer](t, refused); refusal.Code != apicode.GoingRequestNotFound.V1Name() {
		t.Fatalf("the shared token reading a run naming nobody: code=%q, want %s", refusal.Code, apicode.GoingRequestNotFound.V1Name())
	}

	subject := "system:serviceaccount:dispatch:answerer"
	pod, err := rig.server.recordGoingRequest(context.Background(), model.Actor{Service: &subject}, "", "what is this pod running?")
	if err != nil {
		t.Fatalf("record a pod's run: %v", err)
	}
	crossed := rig.streamUnder(t, pod.ID, "agent-token")
	if crossed.Code != http.StatusNotFound {
		t.Fatalf("the shared token reading a pod's run: status=%d body=%s, want 404", crossed.Code, crossed.Body.String())
	}
}

// A Last-Event-ID past what going_events.sequence can hold is no resumption point, as a
// negative one is not: the whole stream is answered. Bound as a sequence it could never be, the
// read that carries the stream would fail against the integer column and the reader would be
// answered 200 with no frame at all.
func TestGoingStreamReadsAResumePointPastTheSequenceColumnAsNone(t *testing.T) {
	t.Parallel()
	rig := newGoingRoutesRig(t, nil)
	ctx := context.Background()
	run, err := rig.server.recordGoingRequest(ctx, goingAsker, "", "how far can a reader resume?")
	if err != nil {
		t.Fatalf("record the run: %v", err)
	}
	if _, err := appendGoingEvent(ctx, rig.database.Pool, run.ID, going.Text("Nobody has.")); err != nil {
		t.Fatalf("append the answer: %v", err)
	}
	if _, err := endGoingRun(ctx, rig.database.Pool, run.ID, going.End(2, 0)); err != nil {
		t.Fatalf("end the run: %v", err)
	}

	want := "id: 1\nevent: text\ndata: {\"text\":\"Nobody has.\"}\n\n" +
		"id: 2\nevent: end\ndata: {\"items\":0,\"words\":2}\n\n"
	for _, resume := range []string{"2147483648", "9223372036854775808", "-1"} {
		response := rig.stream(t, run.ID, "alice", resume)
		if response.Code != http.StatusOK || response.Body.String() != want {
			t.Fatalf("resuming from %s wrote %q (status %d), want the whole stream %q",
				resume, response.Body.String(), response.Code, want)
		}
	}
}

// cursorAnswerer is a run that holds one of the shared pool's connections while it answers, as
// every real run does the moment it searches: store.Pool.Query holds its connection until the
// rows close, and marks the context it was given as holding one. It opens that cursor on the
// context the route detached it with, says so, and holds it until the test lets go.
type cursorAnswerer struct {
	pool    *store.Pool
	opened  chan struct{}
	release chan struct{}
	// failed is what opening the cursor answered, read once opened is closed.
	failed error
}

func (c *cursorAnswerer) Run(ctx context.Context, _ going.Request, emit func(going.Event) error) error {
	rows, err := c.pool.Query(ctx, `select 1`)
	if err == nil {
		close(c.opened)
		<-c.release
		rows.Close()
	} else {
		c.failed = err
		close(c.opened)
	}
	return emit(going.Fault(contracts.GoingErrorAnswerFailed))
}

// The run the POST detaches reads the store on a connection mark of its own and never on the
// request's. The request's mark is still in use when the run begins: keyedWrites settles the
// Idempotency-Key with an Exec on it the moment this handler returns, and the pool refuses a
// second connection under a mark that already holds one (store.ErrNestedAcquire), so a run
// sharing it would take that settle's connection away for the length of its first search and
// the key would store no answer - a repeat would then be recorded as a second question instead
// of being answered this run's id. Here the run's cursor is held open while the settle's own
// statement runs, which is the collision itself rather than a window it might fall into.
func TestGoingRequestGivesItsRunAConnectionMarkOfItsOwn(t *testing.T) {
	t.Parallel()
	answerer := &cursorAnswerer{opened: make(chan struct{}), release: make(chan struct{})}
	rig := newGoingRoutesRig(t, answerer)
	answerer.pool = rig.database.Pool
	// The run's cursor is let go however this test ends: a failure that left it open would hold
	// a connection of the pool past the test, and the store's own cleanup would wait on it.
	release := sync.OnceFunc(func() { close(answerer.release) })
	defer release()

	// The mark every route's handler runs under (server.Register), held here so the test can
	// run the settle's statement on it.
	marked := store.WithTransactionTracking(context.Background())
	request := httptest.NewRequestWithContext(marked, http.MethodPost, "/api/v1/going/requests",
		strings.NewReader(`{"words":"who holds the connection?"}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Dispatch-User", "alice")
	response := httptest.NewRecorder()
	rig.server.createGoingRequest(response, request)
	if response.Code != http.StatusCreated {
		t.Fatalf("ask: status=%d body=%s", response.Code, response.Body.String())
	}
	run := decodeBody[askedRun](t, response)

	testwait.Receive(t, "the detached run to open its cursor", answerer.opened)
	if answerer.failed != nil {
		t.Fatalf("the detached run could not open a cursor: %v", answerer.failed)
	}
	// What settleRequestKey runs on the request's mark once the handler has returned.
	if _, err := rig.database.Pool.Exec(marked, `select 1`); err != nil {
		t.Fatalf("the key's settle was refused while the run held a cursor: %v", err)
	}
	release()
	rig.awaitTerminal(t, run.ID)
}

// A POST whose run cannot be given a connection mark of its own answers that failure and
// records nothing. The mark is taken before the question is recorded, as every other caller of
// store.ForConcurrentRead answers its refusal (comment_create.go): a run nothing will answer
// must not leave a caller a 201 and a stream that only runs out its deadline. Here the
// request's own context already holds one of the pool's connections, which is the one thing
// ForConcurrentRead refuses (store.ErrNestedAcquire). Its caller is resolved before the hold, as
// keyedWrites resolves a keyed write's caller before its handler (resolvedCallerKey): resolving
// alice reads the people table, which the held mark would refuse first, and the row would then
// prove only the identity lookup's refusal. The same mark refuses the record too, so this row
// cannot tell which of the two comes first: it proves that the refusal is answered as the
// failure it is, never a 201, and that nothing is recorded or asked of the model.
func TestGoingRequestAnswersTheFailureWhenItsRunCannotBeDetached(t *testing.T) {
	t.Parallel()
	answerer := &fakeAnswerer{frames: []going.Event{going.End(1, 0)}}
	rig := newGoingRoutesRig(t, answerer)
	signedIn := httptest.NewRequest(http.MethodPost, "/api/v1/going/requests", nil)
	signedIn.Header.Set("X-Dispatch-User", "alice")
	actor, human, err := rig.server.optionalActor(signedIn)
	if err != nil {
		t.Fatalf("resolve alice before the hold: %v", err)
	}
	resolved := context.WithValue(context.Background(), resolvedCallerKey{}, resolvedCaller{actor: actor, human: human})
	held, release := store.HoldsConnection(resolved)
	defer release()

	request := httptest.NewRequestWithContext(held, http.MethodPost, "/api/v1/going/requests",
		strings.NewReader(`{"words":"who answers a run nothing can detach?"}`))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("X-Dispatch-User", "alice")
	response := httptest.NewRecorder()
	rig.server.createGoingRequest(response, request)

	if response.Code != http.StatusInternalServerError {
		t.Fatalf("ask: status=%d body=%s, want 500, the refusal of a second connection, and not a run nothing answers", response.Code, response.Body.String())
	}
	var recorded int
	if err := rig.database.Pool.QueryRow(context.Background(), `select count(*) from going_requests`).Scan(&recorded); err != nil {
		t.Fatalf("count the recorded runs: %v", err)
	}
	if recorded != 0 {
		t.Fatalf("the failed ask recorded %d runs, want none: nothing would ever answer them", recorded)
	}
	if questions, _, _ := answerer.read(); len(questions) != 0 {
		t.Fatalf("the failed ask reached the model with %q, want nothing asked of it", questions)
	}
}
