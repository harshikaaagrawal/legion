package cireconcile

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp/ratelimit"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/internal/webhook"
)

// The repository every test below reconciles. The row is what a project's default repository or
// an issue's own holds, lower-cased as both are stored; gitHubOwner and gitHubName are what GitHub
// itself answers with, in its own casing, and every record and every settlement is keyed by those
// rather than the row's.
const (
	rowRepository    = "acme/widgets"
	gitHubOwner      = "Acme"
	gitHubName       = "Widgets"
	gitHubRepository = gitHubOwner + "/" + gitHubName
	repositoryID     = 4242

	pullNumber = "7"
	headSHA    = "abcdef1234567890abcdef1234567890abcdef12"

	// App IDs as GitHub's JSON carries them.
	fixtureVerdictApp = verdictApp
	otherApp          = 98765

	webhookSecret = "cireconcile-secret"
)

// checksSubject is where the listener publishes the head's settlement: the owner and name GitHub
// gave, which is why a pass keyed from the lower-cased row would settle somewhere else.
const checksSubject = "notifications.github." + gitHubOwner + "." + gitHubName + ".pr." + pullNumber + ".checks"

// checkRunsPath and checkSuitesPath are the paths of the head's two listings, which a pass reads
// page by page and a test counts the reads of.
const (
	checkRunsPath   = "/repos/" + gitHubRepository + "/commits/" + headSHA + "/check-runs"
	checkSuitesPath = "/repos/" + gitHubRepository + "/commits/" + headSHA + "/check-suites"
)

// verdictAppID is the fixture's configured verdict App ID as a decimal string.
var verdictAppID = strconv.Itoa(fixtureVerdictApp)

// harnessStart is the moment the listener's clock of every harness starts at (ciClock): the
// test's own, never the wall's.
var harnessStart = time.Date(2026, time.November, 5, 3, 0, 0, 0, time.UTC)

// listenerDebounce and listenerTick are the settings cmd/listener runs the summary loop with
// (ENVOY_CI_DEBOUNCE's default and ciSummaryTick, cmd/listener/main.go), which this harness runs
// it with too: the loop's grid and its debounce read the CI store's clock (ciClock), which only a
// test moves (driveLoop), so a wait for the loop costs no wall time and no test shortens them.
const (
	listenerDebounce = 5 * time.Second
	listenerTick     = time.Second
)

// harness is one test's whole stack: the GitHub stand-in, a Postgres of this test's own with no
// delivery_settings row, the package's shared NATS under a JetStream account of this test's own
// (testnats.URL) carrying the listener's real CI store and its real summary loop, both on a clock
// the test moves (ciClock), the listener's real webhook handler over them, and the reconcile pass.
type harness struct {
	t          *testing.T
	ctx        context.Context
	github     *fakeGitHub
	pool       *store.Pool
	bus        *bus.Client
	listener   *cistore.Store
	webhook    http.HandlerFunc
	logs       *syncBuffer
	reconciler *Reconciler
	// verdict is the App ID passed to both the reconciler and the listener.
	verdict string
	// issues counts the issues issueInRepository has recorded, so each one it records has a key
	// and a number of its own without its caller passing them.
	issues int
	// verify says startListener opens the listener's store with ENVOY_CI_VERIFY on
	// (cistore.WithVerify), so its summary loop publishes only after a verify pass answers.
	verify bool
	// loopLogs is what the listener's summary loop logged.
	loopLogs *syncBuffer
	// defaults counts the projects seedProjectDefault has made, so each one it makes has a key of
	// its own.
	defaults int
	// bound is the fake clock this harness's passes put their own bound on where the test ends
	// that bound rather than the wall clock (boundByTheTest), and nil until a test asks for it.
	bound *clocktest.Fake
	// ciClock is the time the listener's CI store runs its summary loop on (cistore.WithClock):
	// the loop's grid, its debounce, and the backoff of a claim that lost a compare-and-swap; and
	// the moments the store stamps on what the listener's webhook writes, its mark among them. The
	// reconciler's CI writer stamps its records on it too (openWriter), and each Reconciler of the
	// harness reads its time from it until a test gives one a clock of its own (clockAt,
	// successorAt), so a record falls due a debounce after a moment on this clock, and a pass
	// judges a mark's age on it. It moves only while a test waits for what the loop writes or
	// publishes (driveLoop), so two events a test sends with no such wait between them fall in one
	// debounce.
	ciClock *clocktest.Fake
	summary *summaryWitness
	// ci is the CI bucket the listener makes, opened once as startListener makes it: the test's
	// own reads and writes of it (record, recordAt, subjectRecords, whileWrittenAgain) go through
	// this one handle, where opening the bucket again for each would cost one or two JetStream
	// requests more than the read or write itself.
	ci bus.KeyValue
	// giveUp is the shared wait's context (testwait.Context), made once for the harness: the
	// listener's opens (startListener), the witness's listings (subjectRecords) and the read of a
	// settlement run within it, and the moves of one try of drivenUntil end where it ends.
	giveUp context.Context
	// natsGiveUp is the context the harness's flushes and the end of its writers' watch take
	// (testnats.Context), driveLoop's, the absence witness's (queuedSettlementError) and
	// openWriter's, made once for the harness: nats.go refuses a flush whose context names no
	// deadline, as giveUp's does not under -timeout 0.
	natsGiveUp context.Context
}

// newHarness is the whole stack with the listener already running, which every test wants but
// the one about a pass that runs before the listener has made the CI bucket.
func newHarness(t *testing.T, verdict string) *harness {
	t.Helper()
	h := newHarnessBeforeTheListener(t, verdict)
	h.startListener()
	return h
}

// newVerifyHarness is newHarness with the listener's ENVOY_CI_VERIFY on. GitHub answers a
// repository's installation and identity under any casing of its name, and a verify request names
// the repository as GitHub spells it, where a pass reads it under its lower-cased row;
// the stand-in answers only the names it was given, so it is given GitHub's spelling too.
func newVerifyHarness(t *testing.T, verdict string) *harness {
	t.Helper()
	return newVerifyHarnessOn(t, verdict, testnats.URL(t))
}

// newVerifyHarnessOn is newVerifyHarness on the NATS server at uri: a test that stops and starts
// its server passes one of its own (testnats.Start). Any options are its client's (newHarnessOn).
func newVerifyHarnessOn(t *testing.T, verdict, uri string, options ...bus.ConnectOption) *harness {
	t.Helper()
	h := newHarnessOn(t, verdict, uri, options...)
	h.verify = true
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	h.startListener()
	return h
}

// verifyPass runs one pass of the verify loop (Reconciler.Verify).
func (h *harness) verifyPass() {
	h.t.Helper()
	h.reconciler.Verify(h.ctx)
}

// clockAt sets the clock the Reconciler's waits are timed by (Reconciler.now), which reads ciClock
// until a test calls this, to start, and answers what moves it on. The passes and the verify loop
// read it on the test's own goroutine.
func (h *harness) clockAt(start time.Time) (advance func(time.Duration)) {
	now := start
	h.reconciler.now = func() time.Time { return now }
	return func(by time.Duration) { now = now.Add(by) }
}

// newHarnessBeforeTheListener is the stack with no CI bucket: NATS is up, so a pass runs, but
// nothing has made envoy_ci_state yet, which is where a Dispatch process booted ahead of the
// listener stands. startListener then makes the bucket, as the listener itself does.
func newHarnessBeforeTheListener(t *testing.T, verdict string) *harness {
	t.Helper()
	return newHarnessOn(t, verdict, testnats.URL(t))
}

// newHarnessOn is newHarnessBeforeTheListener on the NATS server at uri. Any options are added to
// the harness's client after its own, so a test that restarts its server can shorten nats.go's wait
// between reconnect attempts (bus.WithReconnectWait).
func newHarnessOn(t *testing.T, verdict, uri string, options ...bus.ConnectOption) *harness {
	t.Helper()
	ctx := t.Context()
	database := storetest.Open(t)
	client, err := bus.ConnectOwningStream([]string{uri}, append([]bus.ConnectOption{bus.WithReplicas(1)}, options...)...)
	if err != nil {
		t.Fatalf("bus connect: %v", err)
	}
	t.Cleanup(client.Close)

	logs := &syncBuffer{}
	limits := ratelimit.New(database.Pool)
	github := newFakeGitHub(t)
	ciClock := clocktest.New(harnessStart)
	h := &harness{
		t:       t,
		ctx:     ctx,
		github:  github,
		pool:    database.Pool,
		bus:     client,
		logs:    logs,
		verdict: verdict,
		ciClock: ciClock,
		reconciler: &Reconciler{
			Pool:         database.Pool,
			GitHub:       github.client(limits),
			Limits:       limits,
			VerdictAppID: verdict,
			Logger:       slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
			// A test waits for no pace.
			Pace: 0,
			// The listener's time, which stamps every mark the pass judges.
			now: ciClock.Now,
		},
		giveUp:     testwait.Context(t),
		natsGiveUp: testnats.Context(t),
	}
	// The writer is bound by the first pass that finds NATS connected and the bucket made, as the
	// running pass binds it, rather than here.
	h.reconciler.Open = h.openWriter(h.ciClock.Now)
	return h
}

// openWriter is the Open a Reconciler of this harness binds through: cistore's own writer, which
// creates no bucket and so fails until the listener has made one. Every writer it binds shares one
// watch of the verify requests, as every writer of a Dispatch process does (cistore.VerifyWatch),
// and the test's end ends that watch, within natsGiveUp, before it closes the client the test
// connected first.
//
// The writer's clock: the moments it stamps and the retry budget it reads come from now (usually
// h.ciClock.Now, the listener's, so its records stand on the clock the summary loop judges them
// by, or h.reconciler.now where a test advances the reconciler's clock past ciClock), while its
// pause after a lost compare-and-swap runs on the real clock, a few milliseconds of the pass that
// makes it: on ciClock it would end only when driveLoop moved it, and a pass a test runs with
// nothing driving the loop would wait for ever on a race it lost.
func (h *harness) openWriter(now func() time.Time, watchOptions ...kvwatch.Option) func() (Writer, error) {
	requests := cistore.NewVerifyWatch(logging.New("writer"), watchOptions...)
	h.t.Cleanup(func() { requests.End(h.natsGiveUp) })
	stamps := cistore.WithWriterClock(clocktest.WithNow(clock.Real(), now))
	return func() (Writer, error) {
		writer, err := cistore.OpenWriter(h.bus.Connection(), h.bus.JS(), logging.New("writer"), requests, stamps)
		if err != nil {
			return nil, err
		}
		return writer, nil
	}
}

// boundByTheTest gives the pass a fake clock. The test ends its deadline at a held read or write,
// and checkedPassClock checks that production requested the configured PassTimeout.
func (h *harness) boundByTheTest() {
	h.bound = clocktest.New(harnessStart)
	h.reconciler.passClock = checkedPassClock{Clock: h.bound, h: h}
}

type checkedPassClock struct {
	clock.Clock
	h *harness
}

func (c checkedPassClock) WithTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if want := c.h.reconciler.PassTimeout; timeout != want {
		c.h.t.Errorf("the pass bound itself at %s, want its PassTimeout, %s", timeout, want)
	}
	return c.Clock.WithTimeout(ctx, timeout)
}

// boundEndsAtTheStall is boundByTheTest with the bound ended at the moment GitHub begins holding
// an answer back (stall): what a GitHub slower than the pass has left comes to, with no wait for
// PassTimeout to pass.
func (h *harness) boundEndsAtTheStall() {
	h.boundByTheTest()
	h.github.atStall(h.endBound)
}

// endBound ends the bound of the pass running now: it moves the fake clock to the one deadline
// pending on it, which that pass armed as it began (boundByTheTest). It fails the test where no
// deadline is pending, which is a pass that put no bound on itself, and where more than one is.
func (h *harness) endBound() {
	armed, moved := h.bound.SetWhen(func(now time.Time, armed []time.Time) (time.Time, bool) {
		if len(armed) != 1 {
			return now, false
		}
		return armed[0], true
	})
	if !moved {
		h.t.Errorf("the test ended the pass's bound with %d deadlines pending, want the one its pass armed: %v", len(armed), armed)
	}
}

// startListener opens the listener's own store, which makes the bucket and watches it, and its
// real summary loop, both on ciClock at cmd/listener's debounce and tick, and mounts the
// listener's real webhook handler over them: the pass's job is to make this listener settle, and
// a record alone does not prove that.
func (h *harness) startListener() {
	h.t.Helper()
	h.summary = &summaryWitness{records: map[string]scheduledRecord{}, ended: make(chan struct{})}
	listener, err := cistore.Open(h.ctx, h.bus.Conn, logging.New("listener"), cistore.WithReplicas(1), cistore.WithTTL(time.Hour),
		cistore.WithClock(h.ciClock), cistore.WithVerify(h.verify), cistore.WithSummaryObserver(h.summary))
	if err != nil {
		h.t.Fatalf("open the listener's CI store: %v", err)
	}
	// The bucket the listener has just made, which the test's own reads and writes go through (ci).
	ci, err := bus.OpenKeyValue(h.giveUp, h.bus.Conn, h.bus.JS(), bus.CIStateBucket)
	if err != nil {
		h.t.Fatalf("open the CI bucket: %v", err)
	}
	h.ci = ci
	if err := listener.WaitForCacheReady(h.giveUp); err != nil {
		h.t.Fatalf("the listener's cache is not ready: %v", err)
	}
	loop, endLoop := context.WithCancel(h.ctx)
	h.t.Cleanup(endLoop)
	h.loopLogs = &syncBuffer{}
	cistore.StartSummaryLoop(loop, listener, h.bus, listenerDebounce, listenerTick,
		metrics.New().NewGauge("held", ""), logging.NewWithWriter("loop", h.loopLogs))
	h.listener = listener
	h.webhook = webhook.GitHubHandler(webhookSecret, "@legion", h.verdict, h.bus, listener, webhook.NewBodyBudget(webhook.DefaultBodyBudget, nil))
}

// driveLoop moves the CI store's clock to the earliest moment armed on it when that moment is no
// later than until, and reports whether it moved. When it moved, it returns only once the summary
// loop's pass that the move set going, or set going again, has ended (summaryWitness.passEnd) and
// the bus has delivered what that pass published (a flush on the connection the loop publishes and
// the test subscribes on): so the read after a move reads what that pass left, a settlement it
// published already waits on its subscription, and a wait reads again at once (drivenUntil)
// rather than at the shared wait's pace.
//
// Each moment it can move to ends a pass. What is armed on that clock while a test drives the
// loop is the loop's own: its next pass, armed only between two passes, at the grid instant after
// a change of a record the store's watch delivered or at the one a record falls due by
// (cistore.StartSummaryLoop arms it before its pass reports its end); and the backoff of a claim
// or a mark that lost a compare-and-swap (cistore.Store.casState), armed only inside a running
// pass, which the move lets go on to its end. The channel is taken before the move, so the end
// that closes it is that pass's: the next one's, or the running one's. A webhook the listener
// records arms its RecordWait and the backoff of a write it lost on the same clock (cistore's
// update), but only while the record is in flight, and no test drives the loop while one is
// (serve); the reconcile passes' writer waits on the real clock (openWriter). And a pass a move
// set going loses no compare-and-swap, which would leave it in a backoff only a later move ends:
// nothing else writes a record while a test drives the loop, since each pass, verify pass and
// webhook a test runs has returned before the test waits again, and whileWrittenAgain writes only
// while reads that drive nothing run. A pass that did lose one would hold this wait to the shared
// wait's give-up, which names it.
//
// The reading and the move are one SetWhen, so no moment the loop arms between them is passed over
// unread.
func (h *harness) driveLoop(until time.Time) bool {
	h.t.Helper()
	ended := h.summary.passEnd()
	_, moved := h.ciClock.SetWhen(func(now time.Time, armed []time.Time) (time.Time, bool) {
		if len(armed) == 0 || armed[0].After(until) {
			return now, false
		}
		return armed[0], true
	})
	if !moved {
		return false
	}
	testwait.Receive(h.t, "the end of the summary loop's pass at the moment its clock was moved to", ended)
	if err := h.bus.Conn.FlushWithContext(h.natsGiveUp); err != nil {
		h.t.Fatalf("flush the bus after a pass of the summary loop: %v", err)
	}
	return true
}

// loopStep is the furthest one move of driveLoop takes the loop: a debounce and a tick, which
// holds the loop's next pass and a record's falling due, and never a far later moment the loop
// arms for (a stale claim, a verify request's timeout, a handover's grace, a record held for ten
// minutes) that the settling a test waits for does not reach.
func (h *harness) loopStep() time.Time {
	return h.ciClock.Now().Add(listenerDebounce + listenerTick)
}

// drivenUntil waits through the shared wait until read holds, and returns what it read then, for
// a fact the summary loop brings about: each read that does not hold moves the loop's clock on to
// the next moment the loop arms within a debounce and a tick (driveLoop), and a read after a move
// that moved it is made at once, since driveLoop has waited for the pass that move set going. Only
// a read whose move found nothing armed in that span waits the shared wait's pace, for what the
// loop has not armed yet: a change the bucket's watch has still to deliver. The moves of one try
// stop where the shared wait gives up (giveUp), so a loop that arms for ever and never brings the
// fact fails the wait there.
func drivenUntil[T any](h *harness, what string, read func() (T, bool)) T {
	h.t.Helper()
	return testwait.Until(h.t, what, func() (drivenRead[T], bool) {
		for {
			value, holds := read()
			if holds {
				return drivenRead[T]{Read: value}, true
			}
			moved := h.driveLoop(h.loopStep())
			if !moved || h.giveUp.Err() != nil {
				return drivenRead[T]{Read: value, Moved: moved, Armed: h.ciClock.Armed()}, false
			}
		}
	}).Read
}

// drivenRead is one try of drivenUntil as its failure prints it: the try's last read, whether the
// move after it moved the summary loop's clock, and what was armed on that clock then.
type drivenRead[T any] struct {
	Read  T
	Moved bool
	Armed []time.Time
}

// replica is a second Reconciler standing for the other Dispatch process of a deployment: a
// GitHub client of its own over the one stand-in, and a log of its own, over the database, the
// NATS and the shared rate limits this harness's own Reconciler uses, reading its time from
// ciClock as the harness's own does.
func (h *harness) replica() *Reconciler {
	h.t.Helper()
	limits := ratelimit.New(h.pool)
	return &Reconciler{
		Pool:         h.pool,
		GitHub:       h.github.client(limits),
		Limits:       limits,
		Open:         h.openWriter(h.ciClock.Now),
		VerdictAppID: h.verdict,
		Logger:       slog.New(slog.NewJSONHandler(&syncBuffer{}, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Pace:         0,
		now:          h.ciClock.Now,
	}
}

// longAgo is the event time a seeded head row carries: older than UnreadGrace, so a pass takes the
// head up at once.
var longAgo = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

// databaseTime is the test database's now() less ago, read in SQL: a moment on the clock the pass
// judges a head's grace by (headsQueryOrder), so a test that seeds a head on one side of that grace
// sets no moment of its own clock against the database's.
func (h *harness) databaseTime(ago time.Duration) time.Time {
	h.t.Helper()
	var at time.Time
	if err := h.pool.QueryRow(h.ctx, `select now() - make_interval(secs => $1)`, ago.Seconds()).Scan(&at); err != nil {
		h.t.Fatalf("read the database's clock less %s: %v", ago, err)
	}
	return at
}

// seedHead stores one pull request's head row as a `pull_request` event's write stores it
// (delivery.UpsertPullRequestHead), in state, with its event at eventAt: the row a pass takes up
// once its head is unread for CI. The repository is GitHub's own spelling, which is what the
// intake stores and every CI record is keyed by. The write's read time is the database's now()
// (databaseTime), so no moment of the row comes from the test's own clock.
func (h *harness) seedHead(repository string, number int64, sha, state string, eventAt time.Time) {
	h.t.Helper()
	read := h.databaseTime(0)
	if err := delivery.UpsertPullRequestHead(h.ctx, h.pool, nil, delivery.PullRequestHead{
		Repo: repository, Number: int(number), HeadSHA: sha, HeadRef: fmt.Sprintf("topic-%d", number), BaseRef: "main",
		State: state, AttributionSource: "none", AttributionComplete: true, Title: "the work",
		URL: fmt.Sprintf("https://github.com/%s/pull/%d", repository, number), EventAt: &eventAt, CheckedAt: &read,
	}); err != nil {
		h.t.Fatalf("store the head row of %s#%d: %v", repository, number, err)
	}
}

// ciReadSHA is the head commit a pass last took up for one row (pull_request_heads.ci_read_sha),
// and "" where no pass has.
func (h *harness) ciReadSHA(repository string, number int64) string {
	h.t.Helper()
	var sha *string
	if err := h.pool.QueryRow(h.ctx, `select ci_read_sha from pull_request_heads where repo = $1 and number = $2`, repository, number).Scan(&sha); err != nil {
		h.t.Fatalf("read the CI read of %s#%d: %v", repository, number, err)
	}
	if sha == nil {
		return ""
	}
	return *sha
}

// listHead makes the App installed on the harness's repository and stores one open pull request
// at one head, its event long ago, so a pass takes it up.
func (h *harness) listHead() {
	h.listHeads(fakePull{number: 7, sha: headSHA})
}

// listHeads is listHead for each of these open pull requests of the harness's repository.
func (h *harness) listHeads(pulls ...fakePull) {
	h.github.setRepository(gitHubRepository, gitHubRepository, repositoryID)
	for _, pull := range pulls {
		h.seedHead(gitHubRepository, pull.number, pull.sha, "open", longAgo)
	}
}

// head is open pull request number of the harness's repository, at a head commit of its own.
func head(number int64) fakePull {
	return fakePull{number: number, sha: fmt.Sprintf("%040x", number)}
}

// heads is the open pull requests 1..count.
func heads(count int64) []fakePull {
	made := make([]fakePull, 0, count)
	for number := int64(1); number <= count; number++ {
		made = append(made, head(number))
	}
	return made
}

// atHead is item, a check object, as GitHub lists it for sha of repository.
func atHead(repository, sha string, item object) object {
	item["head_sha"] = sha
	item["html_url"] = fmt.Sprintf("https://github.com/%s/runs/%v", repository, item["id"])
	return item
}

// runsOf and suitesOf are the paths the stand-in lists one head's check runs and check suites at.
func runsOf(pull fakePull) string {
	return "/repos/" + gitHubRepository + "/commits/" + pull.sha + "/check-runs"
}

func suitesOf(pull fakePull) string {
	return "/repos/" + gitHubRepository + "/commits/" + pull.sha + "/check-suites"
}

// pass runs one reconcile pass.
func (h *harness) pass() {
	h.t.Helper()
	h.reconciler.Pass(h.ctx)
}

// subscribe listens for the head's settlements before anything can publish one.
func (h *harness) subscribe() *nats.Subscription {
	h.t.Helper()
	sub, err := h.bus.Conn.SubscribeSync(checksSubject)
	if err != nil {
		h.t.Fatalf("subscribe to %s: %v", checksSubject, err)
	}
	h.t.Cleanup(func() { _ = sub.Unsubscribe() })
	return sub
}

// settlement is the next settlement published for the head, which must arrive. It waits on sub,
// taking a settlement once one waits there, and each try that finds none moves the summary loop's
// clock on to the next moment the loop arms within a debounce and a tick (drivenUntil), so the
// loop runs the passes that publish one.
func (h *harness) settlement(sub *nats.Subscription, why string) cistore.Summary {
	h.t.Helper()
	var message *nats.Msg
	drivenUntil(h, why+": a settlement of the head", func() (string, bool) {
		waiting, _, err := sub.Pending()
		if err != nil {
			h.t.Fatalf("%s: read the settlements waiting: %v", why, err)
		}
		if waiting > 0 {
			next, err := sub.NextMsgWithContext(h.giveUp)
			if err != nil {
				h.t.Fatalf("%s: reading the settlement published failed: %v", why, err)
			}
			message = next
			return "a settlement waiting", true
		}
		return "no settlement waiting", false
	})
	var envelope contracts.Envelope
	if err := json.Unmarshal(message.Data, &envelope); err != nil {
		h.t.Fatalf("%s: the settlement is not an envelope: %v", why, err)
	}
	var summary cistore.Summary
	if err := json.Unmarshal([]byte(envelope.Payload), &summary); err != nil {
		h.t.Fatalf("%s: the settlement's payload is not JSON: %v\n%s", why, err, envelope.Payload)
	}
	return summary
}

// noSettlement waits for completed summary decisions for this harness's default pull request.
func (h *harness) noSettlement(sub *nats.Subscription, why string) {
	h.t.Helper()
	h.noSettlementAt(sub, why, gitHubOwner, gitHubName, pullNumber)
}

// settledRecord is the head's record once the summary loop has finished with it. Publishing a
// settlement is itself two writes of the record -- the claim, and the mark that says it was
// emitted -- so a revision read the moment a settlement arrives still moves afterwards, and a
// test comparing revisions across a pass has to start from one that has stopped.
func (h *harness) settledRecord() (cistore.State, uint64) {
	h.t.Helper()
	return h.settledRecordAt(gitHubRepository, 7, headSHA)
}

// settledRecordAt is settledRecord for one head of any repository, keyed as recordAt keys it: the
// record once it is settled and unclaimed, and a pass of the summary loop that has completed filed
// it idle at the revision the bucket holds (summaryWitness, decidedOn). Idle is the loop's decision
// on a settled record, which it looks at again only when a write names the record, so from that
// pass on the loop writes the record no more, and its revision is one a test compares across a
// pass. Each read that does not find that moves the summary loop's clock on as settlement does
// (drivenUntil), so the loop's pass that marks the settlement emitted, a mark held in a
// compare-and-swap backoff, and the pass that files the marked record run.
func (h *harness) settledRecordAt(repository string, number int64, sha string) (cistore.State, uint64) {
	h.t.Helper()
	owner, name, _ := strings.Cut(repository, "/")
	key := cistore.Key(owner, name, strconv.FormatInt(number, 10), sha)
	read := drivenUntil(h, fmt.Sprintf("the record of %s#%d settled, unclaimed, and filed idle at the revision the bucket holds by a completed pass of the summary loop", repository, number),
		func() (settledRead, bool) {
			state, revision := h.recordAt(repository, number, sha)
			note, reported, completed := h.summary.record(key)
			read := settledRead{Revision: revision, Decision: note.kind}
			if state != nil {
				read.State = *state
			}
			settled := state != nil && state.SettledEmitted && state.Claim == nil &&
				reported && note.kind == "idle" && decidedOn(note, completed, revision)
			return read, settled
		})
	return read.State, read.Revision
}

// settledRead is one read of a head's record, its revision and the summary loop's last decision
// on it, as settledRecordAt's wait reports them: a record the bucket does not hold reads as the
// zero State at revision zero, and a key the loop has not filed as no decision.
type settledRead struct {
	State    cistore.State
	Revision uint64
	Decision string
}

// record is the head's record as the bucket holds it, with its revision, and ok false when the
// bucket holds none.
func (h *harness) record() (state cistore.State, revision uint64, ok bool) {
	h.t.Helper()
	entry, err := h.ci.Get(cistore.Key(gitHubOwner, gitHubName, pullNumber, headSHA))
	if err != nil {
		return cistore.State{}, 0, false
	}
	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		h.t.Fatalf("the record is not JSON: %v", err)
	}
	return state, entry.Revision(), true
}

// recordOf is the record of any head of the harness's repository, and nil when the bucket holds
// none: record answers for the one head most tests reconcile, and a test of the cursor reads
// heads the pass reached at other pages.
func (h *harness) recordOf(pull fakePull, number int64) *cistore.State {
	h.t.Helper()
	return h.stateAt(gitHubRepository, number, pull.sha)
}

// stateAt is the record of one head of any repository, keyed as the pass keys it: the owner and
// name GitHub itself gives the repository, the pull request number and the head commit. It is
// nil when the bucket holds no such record.
func (h *harness) stateAt(repository string, number int64, sha string) *cistore.State {
	h.t.Helper()
	state, _ := h.recordAt(repository, number, sha)
	return state
}

// recordAt is stateAt with the record's revision beside it, which is what a test comparing a
// record across a pass reads.
func (h *harness) recordAt(repository string, number int64, sha string) (*cistore.State, uint64) {
	h.t.Helper()
	owner, name, ok := strings.Cut(repository, "/")
	if !ok {
		h.t.Fatalf("%q is no owner/name", repository)
	}
	entry, err := h.ci.Get(cistore.Key(owner, name, strconv.FormatInt(number, 10), sha))
	if err != nil {
		return nil, 0
	}
	var state cistore.State
	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		h.t.Fatalf("the record is not JSON: %v", err)
	}
	return &state, entry.Revision()
}

// post sends the listener's real webhook handler one GitHub event, as GitHub sends it, and fails
// the test unless the handler answers 200.
func (h *harness) post(event, body, delivery string) {
	h.t.Helper()
	if code, answer := h.serve(event, body, delivery); code != http.StatusOK {
		h.t.Fatalf("the webhook answered %d: %s", code, answer)
	}
}

// serve sends the listener's real webhook handler one GitHub event, as GitHub sends it, waits
// through the shared wait for its answer, and answers the status and body the handler answered.
// The listener records on ciClock, which only a test moves, so a record that waits there (the
// backoff after a lost compare-and-swap) fails naming the delivery, where a handler run on the
// test's own goroutine would hang the test binary.
func (h *harness) serve(event, body, delivery string) (int, string) {
	h.t.Helper()
	request := httptest.NewRequest(http.MethodPost, "/webhook/github", strings.NewReader(body))
	request.Header.Set("X-GitHub-Delivery", delivery)
	request.Header.Set("X-GitHub-Event", event)
	mac := hmac.New(sha256.New, []byte(webhookSecret))
	mac.Write([]byte(body))
	request.Header.Set("X-Hub-Signature-256", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	recorder := httptest.NewRecorder()
	testwait.Returns(h.t, "the listener's webhook handler to answer the "+event+" delivery "+delivery, func() {
		h.webhook.ServeHTTP(recorder, request)
	})
	return recorder.Code, recorder.Body.String()
}

// lines is the fields of every line the pass logged under msg, oldest first.
func (h *harness) lines(msg string) []map[string]any {
	h.t.Helper()
	var found []map[string]any
	for _, text := range strings.Split(strings.TrimSpace(h.logs.String()), "\n") {
		if text == "" {
			continue
		}
		var fields map[string]any
		if err := json.Unmarshal([]byte(text), &fields); err != nil {
			h.t.Fatalf("a log line is not JSON: %v\n%s", err, text)
		}
		if fields["msg"] == msg {
			found = append(found, fields)
		}
	}
	return found
}

// passLine is the fields of the last "ci reconcile pass" line the pass logged.
func (h *harness) passLine() map[string]any {
	h.t.Helper()
	lines := h.lines("ci reconcile pass")
	if len(lines) == 0 {
		h.t.Fatalf("no pass line was logged:\n%s", h.logs.String())
	}
	return lines[len(lines)-1]
}

// logged reports whether any line the pass logged carries text.
func (h *harness) logged(text string) bool {
	return strings.Contains(h.logs.String(), text)
}

// number is one field of the pass line, which JSON decodes as a float.
func number(t *testing.T, line map[string]any, field string) int {
	t.Helper()
	value, ok := line[field].(float64)
	if !ok {
		t.Fatalf("the pass line has no %s: %v", field, line)
	}
	return int(value)
}

// syncBuffer is a log buffer two goroutines may write, since a pass and the test read and write
// it from their own.
type syncBuffer = logtest.Buffer

// checkRun is one check run object as GitHub's listing answers it, and as its webhook carries it.
func checkRun(id int64, name, status, conclusion string, appID int, observedAt string) object {
	return object{
		"id":           id,
		"name":         name,
		"status":       status,
		"conclusion":   conclusion,
		"head_sha":     headSHA,
		"completed_at": observedAt,
		"started_at":   observedAt,
		"html_url":     fmt.Sprintf("https://github.com/%s/runs/%d", gitHubRepository, id),
		"app":          object{"id": appID},
		"check_suite":  object{"id": 900, "head_branch": "feature/x"},
	}
}

// checkSuite is one check suite object as GitHub's listing answers it.
func checkSuite(id int64, status, conclusion string, appID int, observedAt string) object {
	return object{
		"id":         id,
		"status":     status,
		"conclusion": conclusion,
		"head_sha":   headSHA,
		"app":        object{"id": appID},
		"updated_at": observedAt,
	}
}
