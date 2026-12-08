package cancel_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/githubapptest"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The worker's own lines, which every row reads.
const (
	decisionLine = "dispatch: merge group cancel decision"
	outcomeLine  = "dispatch: merge group cancel outcome"
	requestLine  = "dispatch: merge group cancel request"
	scopeLine    = "dispatch: merge group cancel token scope"
	waitsLine    = "dispatch: merge group cancel waits"
)

// appKey is the cancel App's one key every rig signs with, generated once per test binary on
// first use: each rig has a fake GitHub of its own, so no row needs a key of its own, and
// rsa.PrivateKey signs safely from many goroutines.
var appKey = sync.OnceValues(func() (*rsa.PrivateKey, error) { return rsa.GenerateKey(rand.Reader, 2048) })

// rig is one row's world: a database of its own, a fake GitHub, the fake clock every worker reads
// and the log every worker writes, one JSON object a line.
type rig struct {
	t      *testing.T
	db     *store.Store
	clock  *clocktest.Fake
	gh     *fakeGitHub
	logs   *logtest.Buffer
	pem    string
	limits *ratelimit.Store
}

func newRig(t *testing.T) *rig {
	t.Helper()
	db := storetest.Open(t)
	key, err := appKey()
	if err != nil {
		t.Fatalf("generate the App key: %v", err)
	}
	clock := clocktest.New(t0)
	return &rig{
		t: t, db: db, clock: clock, gh: startFakeGitHub(t, clock, &key.PublicKey), logs: &logtest.Buffer{},
		pem:    string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})),
		limits: ratelimit.New(db.Pool),
	}
}

// worker is a worker with a memory of its own, as a second process's is: its own cancel client and
// token cache, its own HTTP connections, whose requests the fake attributes to name, on db.
func (r *rig) worker(name string, db cancel.DB) *cancel.Worker {
	r.t.Helper()
	transport := &http.Transport{}
	r.t.Cleanup(transport.CloseIdleConnections)
	client, err := githubapp.NewCancelClient(&auth.AppConfig{ID: testAppID, ClientID: testClientID, PEM: r.pem}, r.gh.server.URL,
		githubapp.WithHTTPClient(&http.Client{Transport: namedTransport{name: name, base: transport}}),
		githubapp.WithLimits(r.limits), githubapp.WithRequestDeadline(githubapptest.RequestDeadlineAtTheGiveUp(r.t)))
	if err != nil {
		r.t.Fatalf("new cancel client: %v", err)
	}
	return &cancel.Worker{
		DB: db, GitHub: client, Entries: []cancel.Entry{{Repo: testRepo, Workflow: testWorkflow}}, Clock: r.clock,
		Log: slog.New(slog.NewJSONHandler(r.logs, nil)).With("worker", name),
	}
}

// namedTransport names its worker on each request it sends.
type namedTransport struct {
	name string
	base http.RoundTripper
}

func (t namedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set(workerHeader, t.name)
	return t.base.RoundTrip(r)
}

// otherPool is a pool of its own on the rig's database, as another process holds: closing it is a
// process that stops making statements.
func (r *rig) otherPool() *pgxpool.Pool {
	r.t.Helper()
	pool, err := pgxpool.NewWithConfig(context.Background(), r.db.Pool.Config().Copy())
	if err != nil {
		r.t.Fatalf("open another pool on the database: %v", err)
	}
	r.t.Cleanup(pool.Close)
	return pool
}

// record records d as the intake does, received at the fake's moment, and answers its event's id.
func (r *rig) record(d cancel.Delivery) int64 {
	r.t.Helper()
	return r.recordAt(d, r.clock.Now())
}

func (r *rig) recordAt(d cancel.Delivery, receivedAt time.Time) int64 {
	r.t.Helper()
	record(r.t, r.db.Pool, d, receivedAt)
	var id int64
	if err := r.db.Pool.QueryRow(r.t.Context(), `select id from merge_group_cancel_events where delivery_key = $1 and workflow = $2`,
		d.Key, d.Workflow).Scan(&id); err != nil {
		r.t.Fatalf("read the event of %s: %v", d.GUID, err)
	}
	return id
}

// startedOf is the checks_requested delivery guid of the group whose run asking is.
func startedOf(guid string, asking *fakeRun) cancel.Delivery {
	return cancel.Delivery{
		Key: "github." + guid, GUID: guid, Repo: testRepo, Workflow: testWorkflow, Action: cancel.ChecksRequested,
		HeadRef: "refs/heads/" + asking.HeadBranch, HeadSHA: asking.HeadSHA, BaseRef: "refs/heads/main", BaseSHA: baseSHA,
		IssuedAt: t0.Add(-time.Second),
	}
}

// destroyedOf is the destroyed delivery guid of the group whose run of is, for reason.
func destroyedOf(guid string, of *fakeRun, reason string) cancel.Delivery {
	return cancel.Delivery{
		Key: "github." + guid, GUID: guid, Repo: testRepo, Workflow: testWorkflow, Action: cancel.Destroyed,
		HeadRef: "refs/heads/" + of.HeadBranch, HeadSHA: of.HeadSHA, BaseRef: "refs/heads/main", BaseSHA: baseSHA,
		Reason: reason, IssuedAt: t0.Add(-time.Second),
	}
}

// drain runs w's passes, moving the clock to each due time a pass answers, until one answers none,
// and answers the moments the passes started.
func (r *rig) drain(w *cancel.Worker) []time.Time {
	r.t.Helper()
	var started []time.Time
	for range 40 {
		started = append(started, r.clock.Now())
		next := w.Pass(r.t.Context())
		if next.IsZero() {
			return started
		}
		if !next.After(r.clock.Now()) {
			r.t.Fatalf("a pass at %s answered %s, no later than itself: %v", r.clock.Now().Sub(t0), next.Sub(t0), r.gh.sent())
		}
		r.clock.Set(next)
	}
	r.t.Fatalf("the passes at %v never ended", started)
	return nil
}

// lines is the worker lines of msg about delivery guid (every delivery for "").
func (r *rig) lines(msg, guid string) []map[string]any {
	r.t.Helper()
	var lines []map[string]any
	for _, line := range logtest.JSONLines(r.t, r.logs.String()) {
		if line["msg"] == msg && (guid == "" || line["delivery_guid"] == guid) {
			lines = append(lines, line)
		}
	}
	return lines
}

// verdicts is each run the decision lines of guid judged, and the verdict of its last line.
func (r *rig) verdicts(guid string) map[int64]string {
	r.t.Helper()
	verdicts := map[int64]string{}
	for _, line := range r.lines(decisionLine, guid) {
		verdicts[int64(line["run_id"].(float64))] = line["verdict"].(string)
	}
	return verdicts
}

// why is the reason guid's last decision line gives run.
func (r *rig) why(guid string, run int64) string {
	r.t.Helper()
	why := ""
	for _, line := range r.lines(decisionLine, guid) {
		if int64(line["run_id"].(float64)) == run {
			why, _ = line["why"].(string)
		}
	}
	return why
}

// outcome is guid's last outcome line.
func (r *rig) outcome(guid string) map[string]any {
	r.t.Helper()
	lines := r.lines(outcomeLine, guid)
	if len(lines) == 0 {
		r.t.Fatalf("no outcome line of %s in the log:\n%s", guid, r.logs.String())
	}
	return lines[len(lines)-1]
}

// requireOutcome fails the row unless event id of guid is decided want, in the table and in its
// outcome line.
func (r *rig) requireOutcome(id int64, guid string, want cancel.Outcome) {
	r.t.Helper()
	if got := decision(r.t, r.db.Pool, id); got != string(want) {
		r.t.Fatalf("event %s is decided %q, want %q; outcome line %v", guid, got, want, r.lines(outcomeLine, guid))
	}
	if _, ok := logtest.LineWhere(r.lines(outcomeLine, guid), func(line map[string]any) bool { return line["outcome"] == string(want) }); !ok {
		r.t.Fatalf("the outcome lines of %s are %v, want one of outcome %q", guid, r.lines(outcomeLine, guid), want)
	}
}

// timeOf is the time a log line's value v writes.
func timeOf(t *testing.T, v any) time.Time {
	t.Helper()
	text, _ := v.(string)
	at, err := time.Parse(time.RFC3339Nano, text)
	if err != nil {
		t.Fatalf("%v is no time: %v", v, err)
	}
	return at
}

// requirePosts fails the row unless the fake was sent force-cancels of exactly want, in order.
func (r *rig) requirePosts(want ...int64) {
	r.t.Helper()
	if got := r.gh.posts(); !slices.Equal(got, want) {
		r.t.Fatalf("force-cancels of %v, want %v; requests:\n%s", got, want, r.sentText())
	}
}

// requireVerdicts fails the row unless guid's decision lines judged exactly the runs of want, each
// as want says.
func (r *rig) requireVerdicts(guid string, want map[int64]string) {
	r.t.Helper()
	got := r.verdicts(guid)
	if len(got) != len(want) {
		r.t.Fatalf("the decision lines of %s judged %v, want %v", guid, got, want)
	}
	for run, verdict := range want {
		if got[run] != verdict {
			r.t.Fatalf("the decision lines of %s judged %v, want %v", guid, got, want)
		}
	}
}

func (r *rig) sentText() string {
	var text strings.Builder
	for _, req := range r.gh.sent() {
		text.WriteString(req.String() + "\n")
	}
	return text.String()
}

// requireEveryRequestLogged fails the row unless each request the fake was sent has its request
// line, naming the cancel App, the call, the template and the authentication, and unless no line
// of the log holds a token.
func (r *rig) requireEveryRequestLogged() {
	r.t.Helper()
	lines := r.lines(requestLine, "")
	if sent := r.gh.sent(); len(lines) != len(sent) {
		r.t.Errorf("%d request lines for %d requests:\n%s", len(lines), len(sent), r.sentText())
	}
	for _, line := range lines {
		if line["app_id"] != float64(testAppID) || line["call"] == "" || line["template"] == "" || line["auth"] == "unknown" || line["delivery_guid"] == nil {
			r.t.Errorf("a request line names no App, call, template, authentication or delivery: %v", line)
		}
	}
	if strings.Contains(r.logs.String(), "ghs_") {
		r.t.Errorf("the log holds a token:\n%s", r.logs.Lines("ghs_"))
	}
}

// lookups is the asking run's reads: the listings of one branch and head with no status.
func (r *rig) lookups() []request {
	var lookups []request
	for _, req := range r.gh.of("list") {
		if req.Query.Has("head_sha") && !req.Query.Has("status") && req.Query.Get("event") == "merge_group" {
			lookups = append(lookups, req)
		}
	}
	return lookups
}

// moments is the fake moments of reqs, from t0.
func moments(reqs []request) []time.Duration {
	at := make([]time.Duration, len(reqs))
	for i, req := range reqs {
		at[i] = req.At.Sub(t0)
	}
	return at
}

// every is the moments from first to last, step apart.
func every(first, last, step time.Duration) []time.Duration {
	var at []time.Duration
	for d := first; d <= last; d += step {
		at = append(at, d)
	}
	return at
}

// sha is a commit named by n, and branchOf the queue branch of pull request pr's group on parent.
func sha(n int) string { return fmt.Sprintf("%040x", n) }

func branchOf(pr, parent int) string {
	return fmt.Sprintf("gh-readonly-queue/main/pr-%d-%s", pr, sha(parent))
}

// ago is minutes before t0.
func ago(minutes int) time.Time { return t0.Add(-time.Duration(minutes) * time.Minute) }

// groupRun is the in_progress merge_group run id of pull request pr's group on parent at head.
func groupRun(id int64, pr, parent, head int, created time.Time) *fakeRun {
	return &fakeRun{ID: id, HeadBranch: branchOf(pr, parent), HeadSHA: sha(head), Status: "in_progress", CreatedAt: created}
}

// replacement is a queued replacement run id of run of: on its branch at its head, by
// github-actions[bot], titled for it.
func replacement(id int64, of *fakeRun, created time.Time) *fakeRun {
	return &fakeRun{
		ID: id, Event: "workflow_dispatch", HeadBranch: of.HeadBranch, HeadSHA: of.HeadSHA, Status: "queued", CreatedAt: created,
		DisplayTitle: fmt.Sprintf("CI replacement: run %d, work test, attempt 1, head %s", of.ID, of.HeadSHA), Actor: "github-actions[bot]",
	}
}

// gone is a ref answer for a branch that is gone at every moment, at names one commit at every
// moment, and until names before until and after from it.
func gone(time.Time) string { return "" }

func until(at time.Time, before, after string) func(time.Time) string {
	return func(now time.Time) string {
		if now.Before(at) {
			return before
		}
		return after
	}
}

// removal is a destroyed row's world: run of a group on pull request 7, unfinished, whose branch is
// gone at every read unless the row says otherwise.
func (r *rig) removal(id int64) *fakeRun {
	a := groupRun(id, 7, 1, int(id), ago(10))
	r.gh.add(a)
	r.gh.change(func(f *fakeGitHub) { f.refs[a.HeadBranch] = gone })
	return a
}

// olderAndAsking adds pull request 7's older group run older and its asking group run asking.
func (r *rig) olderAndAsking(older, asking int64) (*fakeRun, *fakeRun) {
	a, b := groupRun(older, 7, 1, int(older), ago(10)), groupRun(asking, 7, 2, int(asking), ago(5))
	r.gh.add(a, b)
	return a, b
}

// stopMidRequest runs a pass of w, the worker named name, whose process stops while the fake holds
// a request of w's that holding names: the pass's context is cancelled once the fake holds the
// request, and stopMidRequest returns once the pass has.
func (r *rig) stopMidRequest(w *cancel.Worker, name string, holding func(request) bool) {
	r.t.Helper()
	held := make(chan struct{}, 1)
	r.gh.change(func(f *fakeGitHub) {
		f.hold = func(req request) bool {
			if req.Worker != name || !holding(req) {
				return false
			}
			select {
			case held <- struct{}{}:
			default:
			}
			return true
		}
	})
	ctx, stop := context.WithCancel(r.t.Context())
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.Pass(ctx)
	}()
	testwait.Receive(r.t, "the request of "+name+" the fake holds", held)
	stop()
	testwait.Receive(r.t, "the pass of "+name+", whose process stopped", done)
	r.gh.change(func(f *fakeGitHub) { f.hold = nil })
}

// requireReleased fails the row unless event id of guid is open, held by no pass and due at once,
// with no outcome line, and the stopped pass's line says its process is stopping. It answers the
// event.
func (r *rig) requireReleased(id int64, guid string) cancel.Event {
	r.t.Helper()
	now := r.clock.Now()
	events := due(r.t, r.db.Pool, now)
	if len(events) != 1 || events[0].ID != id || events[0].Owner != "" || !events[0].ClaimExpiresAt.IsZero() ||
		!events[0].RequestDeadline.IsZero() || !events[0].NextDueAt.Equal(now) {
		r.t.Fatalf("the open events due at %s are %+v, want %s alone, held by no pass and due at once; decided %q, outcome lines %v",
			now.Sub(t0), events, guid, decision(r.t, r.db.Pool, id), r.lines(outcomeLine, guid))
	}
	if lines := r.lines(outcomeLine, guid); len(lines) != 0 {
		r.t.Fatalf("the outcome lines of %s are %v, want none from a pass whose process stopped", guid, lines)
	}
	if _, ok := logtest.LineWhere(r.lines(waitsLine, guid), func(line map[string]any) bool {
		why, _ := line["why"].(string)
		return strings.Contains(why, "the process is stopping")
	}); !ok {
		r.t.Fatalf("no line of %s saying the process is stopping:\n%s", guid, r.logs.String())
	}
	return events[0]
}

// failingDB is a store that refuses each statement fail names, as one whose connection dropped
// would: the statement is not sent and answers errRefused. Every other statement goes to DB. Exec
// and Query are the routes of the statements a row refuses (RecordAnswer's, MarkUnknown's).
type failingDB struct {
	cancel.DB
	fail    func(sql string) bool
	refused atomic.Int32
}

var errRefused = errors.New("the test's store refused the statement")

func (d *failingDB) refuses(sql string) bool {
	if !d.fail(sql) {
		return false
	}
	d.refused.Add(1)
	return true
}

func (d *failingDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if d.refuses(sql) {
		return pgconn.CommandTag{}, errRefused
	}
	return d.DB.Exec(ctx, sql, args...)
}

func (d *failingDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if d.refuses(sql) {
		return nil, errRefused
	}
	return d.DB.Query(ctx, sql, args...)
}

// markUnknownSQL and recordAnswerSQL name MarkUnknown's statement and RecordAnswer's, by text each
// alone holds. A row counts what its store refused, so a statement that no longer holds its text
// fails the row rather than passing it unrefused.
func markUnknownSQL(sql string) bool { return strings.Contains(sql, "set state = 'unknown'") }

func recordAnswerSQL(sql string) bool {
	return strings.Contains(sql, "then 'answered' else 'unknown'")
}

// requireLapsed fails the row unless event id of guid is open and still held under an owner token,
// its claim and request deadline lapsing at expiry, with no release, and worker logged that it left
// its claim to lapse. It answers the event.
func (r *rig) requireLapsed(id int64, guid, worker string, expiry time.Time) cancel.Event {
	r.t.Helper()
	var held *cancel.Event
	for _, e := range due(r.t, r.db.Pool, r.clock.Now()) {
		if e.ID == id {
			held = &e
		}
	}
	if held == nil || held.Owner == "" || !held.ClaimExpiresAt.Equal(expiry) || !held.RequestDeadline.Equal(expiry) {
		r.t.Fatalf("event %s is %+v, want it open and still held, its claim and request deadline lapsing at %s; decided %q",
			guid, held, expiry.Sub(t0), decision(r.t, r.db.Pool, id))
	}
	if lines := r.logs.Lines("the claim is left to lapse"); !strings.Contains(lines, `"worker":"`+worker+`"`) || !strings.Contains(lines, guid) {
		r.t.Fatalf("no line of worker %s leaving its claim on %s to lapse:\n%s", worker, guid, r.logs.String())
	}
	if waits := r.lines(waitsLine, guid); len(waits) != 0 {
		r.t.Fatalf("lines %v of %s released, want the claim left to lapse", waits, guid)
	}
	return *held
}

// takeOverAfterLapse holds next, the worker named name, to the lapsing claim on the one open
// event: a pass before expiry claims nothing, sends nothing and answers expiry. It then moves the
// clock to expiry, drains next's passes and fails the row unless next took the event over.
func (r *rig) takeOverAfterLapse(next *cancel.Worker, name string, expiry time.Time) {
	r.t.Helper()
	sent := len(r.gh.sent())
	if due := next.Pass(r.t.Context()); !due.Equal(expiry) {
		r.t.Fatalf("beside the lapsing claim worker %s answered %s, want the claim's expiry, %s", name, due.Sub(t0), expiry.Sub(t0))
	}
	if early := r.gh.sent()[sent:]; len(early) != 0 {
		r.t.Fatalf("worker %s sent %v while the lapsing claim lasted", name, early)
	}
	r.clock.Set(expiry)
	r.drain(next)
	if lines := r.logs.Lines("took the event over"); !strings.Contains(lines, `"worker":"`+name+`"`) {
		r.t.Fatalf("no line of worker %s taking the event over:\n%s", name, r.logs.String())
	}
}

// runReads is the run of each read by ID worker sent, in order.
func (r *rig) runReads(worker string) []int64 {
	var reads []int64
	for _, req := range r.gh.of("run") {
		if req.Worker == worker {
			reads = append(reads, req.Run)
		}
	}
	return reads
}

// kinds counts reqs by what each asked for.
func kinds(reqs []request) map[string]int {
	counted := map[string]int{}
	for _, req := range reqs {
		counted[req.Kind]++
	}
	return counted
}

// atOnceUntilDecided runs the workers' passes at once (atOnce), moving the clock to the earliest due
// time they answer, until none answers one.
func atOnceUntilDecided(t *testing.T, r *rig, workers ...*cancel.Worker) {
	t.Helper()
	for range 10 {
		next := atOnce(t, r, workers...)
		if next.IsZero() {
			return
		}
		r.clock.Set(next)
	}
	t.Fatalf("the workers' passes never ended:\n%s", r.sentText())
}

// atOnce runs one pass of each worker at once, each request held at the fake until a pass has
// returned or every worker has sent, so every pass reads the events before any decides one. It
// fails the row unless one worker alone sent requests, and answers the earliest due time a pass
// answered.
func atOnce(t *testing.T, r *rig, workers ...*cancel.Worker) time.Time {
	t.Helper()
	before := len(r.gh.sent())
	gate := make(chan struct{})
	r.gh.change(func(f *fakeGitHub) {
		f.hold = func(request) bool {
			select {
			case <-gate:
			case <-f.closing:
			}
			return false
		}
	})
	var returned atomic.Int32
	passes := make(chan time.Time, len(workers))
	for _, w := range workers {
		go func() {
			next := w.Pass(context.WithoutCancel(t.Context()))
			returned.Add(1)
			passes <- next
		}()
	}
	testwait.Eventually(t, "a pass to return, or every worker to send", func() bool {
		return returned.Load() > 0 || len(workersOf(r.gh.sent()[before:])) == len(workers)
	})
	close(gate)
	var next time.Time
	for range workers {
		if due := testwait.Receive(t, "a worker's pass", passes); !due.IsZero() && (next.IsZero() || due.Before(next)) {
			next = due
		}
	}
	r.gh.change(func(f *fakeGitHub) { f.hold = nil })
	if sent := r.gh.sent()[before:]; len(workersOf(sent)) > 1 {
		t.Fatalf("workers %v sent requests in one round at once, want one worker alone; force-cancels %v:\n%v", workersOf(sent), r.gh.posts(), sent)
	}
	return next
}

// workersOf is the workers reqs came from.
func workersOf(reqs []request) []string {
	var workers []string
	for _, req := range reqs {
		if !slices.Contains(workers, req.Worker) {
			workers = append(workers, req.Worker)
		}
	}
	return workers
}
