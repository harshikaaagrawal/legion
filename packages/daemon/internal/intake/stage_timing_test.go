package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/lockwaittest"
	"github.com/sjawhar/legion/daemon/internal/clock"
	"github.com/sjawhar/legion/daemon/internal/clock/clocktest"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// The real turn and advisory lock hold the handling at its boundaries. Only the test moves the
// measurement clock. The commit hook stays blocked until the test observes the committed write,
// the released turn and the absence of a premature timing line.
func TestIntakeStageTimingAttributesRealBoundaries(t *testing.T) {
	t.Parallel()
	ctx := testwait.Context(t)
	raw := migratedPool(t)
	createWrites(t, raw)
	pool := store.NewPool(raw)
	turn, err := pool.FactTurn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer turn()
	locker, err := raw.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locker.Rollback(context.Background()) }()
	if err := SerializeFacts(ctx, locker); err != nil {
		t.Fatal(err)
	}

	fake := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	measured := &stageTimingClock{Clock: fake}
	logs := &lockedBuffer{}
	spec, err := normalizedSpec(wakeSpec(logs))
	if err != nil {
		t.Fatal(err)
	}
	spec.AckWait, spec.HandlerLimit = testwait.Remaining(t), testwait.Remaining(t)
	sample := newStageSample(spec.Project, spec.Logger)
	sample.clock = measured
	sample.start()
	defer sample.stop()
	hookEntered, hookRelease := make(chan struct{}), make(chan struct{})
	letHookReturn := sync.OnceFunc(func() { close(hookRelease) })
	defer letHookReturn()
	handler := stageTimingReader{clock: fake, Handler: handlerFunc(func(ctx context.Context, tx pgx.Tx, fact Fact) (Result, error) {
		fake.Advance(4 * time.Second)
		store.OnCommit(ctx, func() {
			close(hookEntered)
			<-hookRelease
		})
		return writeHandler("timed", nil).Apply(ctx, tx, fact)
	})}
	delivery := &wakeDelivery{data: envelopeJSON(t, "timed-wake", "envoy", `{"kind":"agent_message","session":"timed-session","at":1793610000000}`)}
	metadata, _ := delivery.Metadata()
	run := consumerRun{spec: spec, pool: stageTimingPool{Pool: pool, clock: fake}, names: &issueNames{},
		remade: &remadeFailures{}, dropped: newDroppedSettlements(), timing: &sample.consumers[2]}
	done := make(chan bool, 1)
	go func() { done <- consumeMessage(ctx, delivery, metadata, run, []Handler{handler}) }()

	// start and take read the clock once each. The third read ends preparation and precedes
	// FactTurn, which cannot answer while the test holds the turn.
	testwait.Eventually(t, "the handling to finish preparation before the held turn", func() bool { return measured.reads.Load() >= 3 })
	fake.Advance(2 * time.Second)
	turn()
	testwait.Eventually(t, "the handling to wait for the held advisory lock", func() bool {
		var waiting int
		err := raw.QueryRow(ctx, `select count(*) from pg_stat_activity where datname = current_database() and `+lockwaittest.WaitingOn("advisory")).Scan(&waiting)
		return err == nil && waiting == 1
	})
	fake.Advance(3 * time.Second)
	if err := locker.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	testwait.Receive(t, "the committed fact's remaining hook", hookEntered)
	if got := writeCount(t, raw); got != 1 {
		t.Fatalf("writes visible during the commit hook = %d, want 1", got)
	}
	released, err := pool.FactTurn(ctx)
	if err != nil {
		t.Fatalf("take the turn while a later commit hook is held: %v", err)
	}
	released()
	if line := logLine(logs.String(), intakeTimingFact); line != "" {
		t.Fatalf("timing was logged before the commit hook returned: %s", line)
	}
	fake.Advance(6 * time.Second)
	letHookReturn()
	if !testwait.Receive(t, "the timed handling to return", done) {
		t.Fatalf("the timed handling was not acknowledged:\n%s", logs)
	}
	line := logLine(logs.String(), intakeTimingFact)
	for i, field := range intakeStageFields {
		if got := timingDuration(t, line, field); got != time.Duration(i+1)*time.Second {
			t.Errorf("%s = %s, want %ds: %s", field, got, i+1, line)
		}
	}
	if timingDuration(t, line, "total") != 21*time.Second || logValue(line, "commit_observed") != "true" ||
		logValue(line, "last_stage") != "after_commit" || logValue(line, "outcome") != "applied" {
		t.Fatalf("timing does not describe the completed commit and hooks: %s", line)
	}
}

type stageTimingClock struct {
	clock.Clock
	reads atomic.Int64
}

func (c *stageTimingClock) Now() time.Time {
	at := c.Clock.Now()
	c.reads.Add(1)
	return at
}

type stageTimingReader struct {
	Handler
	clock *clocktest.Fake
}

func (h stageTimingReader) ReadFact(ctx context.Context, _ store.TxPool, _ Fact) context.Context {
	h.clock.Advance(time.Second)
	return ctx
}

type stageTimingPool struct {
	*store.Pool
	clock *clocktest.Fake
}

func (p stageTimingPool) BeginTx(ctx context.Context, options pgx.TxOptions) (pgx.Tx, error) {
	tx, err := p.Pool.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return stageTimingTx{Tx: tx, clock: p.clock}, nil
}

type stageTimingTx struct {
	pgx.Tx
	clock *clocktest.Fake
}

func (tx stageTimingTx) Commit(ctx context.Context) error {
	tx.clock.Advance(5 * time.Second)
	return tx.Tx.Commit(ctx)
}

// Each consumer spends only its own allowance. Simultaneous consumers still write exactly one
// fact line per accepted handling, and coverage reports the facts excluded by the count limit.
func TestIntakeStageTimingLimitsAndCoverage(t *testing.T) {
	t.Parallel()
	logs := &lockedBuffer{}
	sample := newStageSample("CAPTURE", slog.New(slog.NewTextHandler(logs, nil)))
	fake := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sample.clock, sample.limit = fake, 2
	sample.start()
	defer sample.stop()
	var group sync.WaitGroup
	for i := range sample.consumers {
		group.Add(1)
		go func() {
			defer group.Done()
			c := &sample.consumers[i]
			for n := range 5 {
				timing := c.take()
				if (timing != nil) != (n < 2) {
					t.Errorf("%s take %d accepted = %t, want %t", c.kind, n+1, timing != nil, n < 2)
				}
				if timing != nil {
					timing.mark(returnedStage)
					c.finish(timing, decodedMessage{EventID: "not-logged", Fact: ListenerWake{}}, nil, ackOutcome())
				}
			}
		}()
	}
	done := make(chan struct{})
	go func() { group.Wait(); close(done) }()
	testwait.Receive(t, "all consumers to spend their timing allowance", done)
	fake.Advance(intakeTimingWindow)
	if got := strings.Count(logs.String(), intakeTimingFact); got != 6 {
		t.Fatalf("fact lines = %d, want 6:\n%s", got, logs)
	}
	for i := range sample.consumers {
		c := &sample.consumers[i]
		requireLogLine(t, logs, intakeTimingStart, "consumer="+c.name, "facts_per_consumer=2")
		requireLogLine(t, logs, intakeTimingEnd, "consumer="+c.name, "sampled=2", "excluded=3", "reason=window_elapsed")
		if timing := c.take(); timing != nil {
			t.Error("a closed sample accepted another fact")
		}
	}
	sample.stop()
	if got := strings.Count(logs.String(), intakeTimingEnd); got != 3 {
		t.Fatalf("end lines after another stop = %d, want 3:\n%s", got, logs)
	}
}

// The time bound is exclusive. A fact admitted just before it is still logged after its hooks
// return, before coverage. Later facts are not timed or counted after the window closes.
func TestIntakeStageTimingWindowBoundary(t *testing.T) {
	t.Parallel()
	logs := &lockedBuffer{}
	sample := newStageSample("CAPTURE", slog.New(slog.NewTextHandler(logs, nil)))
	fake := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sample.clock = fake
	sample.start()
	defer sample.stop()
	fake.Advance(intakeTimingWindow - time.Nanosecond)
	timing := sample.consumers[0].take()
	if timing == nil {
		t.Fatal("a fact just before the window's end was excluded")
	}
	fake.Advance(time.Nanosecond)
	for i := range sample.consumers {
		if sample.consumers[i].take() != nil {
			t.Error("a fact at the window's end was sampled")
		}
	}
	if line := logLine(logs.String(), intakeTimingEnd); line != "" {
		t.Fatalf("coverage preceded an admitted fact's return: %s", line)
	}
	fake.Advance(time.Second)
	timing.mark(returnedStage)
	sample.consumers[0].finish(timing, decodedMessage{EventID: "before-the-end", Fact: DispatchIssue{}}, nil, ackOutcome())
	for i := range sample.consumers {
		want := "sampled=0"
		if i == 0 {
			want = "sampled=1"
		}
		requireLogLine(t, logs, intakeTimingEnd, "consumer="+sample.consumers[i].name, want, "excluded=0", "reason=window_elapsed")
	}
	if strings.Index(logs.String(), intakeTimingEnd) < strings.Index(logs.String(), intakeTimingFact) {
		t.Fatalf("coverage preceded the timing line:\n%s", logs)
	}
}

// A late commit hook must release the turn but cannot rewrite the already logged unknown outcome
// or its timing snapshot. The watcher and caller can use this record on different goroutines.
func TestIntakeStageTimingLateCommit(t *testing.T) {
	t.Parallel()
	logs := &lockedBuffer{}
	sample := newStageSample("CAPTURE", slog.New(slog.NewTextHandler(logs, nil)))
	fake := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sample.clock = fake
	sample.start()
	defer sample.stop()
	timing := sample.consumers[2].take()
	ctx := withFactTiming(context.Background(), timing)
	if applyTiming(ctx, true) != nil || applyTiming(ctx, false) != timing || applyTiming(ctx, false) != nil {
		t.Fatal("joined or nested applications took the delivery's measurements")
	}
	for stage := preparedStage; stage <= handledStage; stage++ {
		fake.Advance(time.Second)
		timing.mark(stage)
	}
	var released atomic.Int64
	late := timing.release(sync.OnceFunc(func() { released.Add(1) }))
	fake.Advance(2 * time.Second)
	timing.mark(returnedStage)
	before := timing.appendAttributes(nil)
	sample.consumers[2].finish(timing, decodedMessage{EventID: "private-event-id", Fact: ListenerWake{}}, nil,
		nakOutcome("", "", store.ErrCommitOutcomeUnknown))
	fake.Advance(3 * time.Second)
	done := make(chan struct{})
	go func() { late(); close(done) }()
	testwait.Receive(t, "the late commit hook", done)
	late()
	if released.Load() != 1 || !reflect.DeepEqual(timing.appendAttributes(nil), before) {
		t.Fatal("the late hook did not release once or changed the frozen timing snapshot")
	}
	line := logLine(logs.String(), intakeTimingFact)
	if logValue(line, "outcome") != "commit_unknown" || logValue(line, "commit_observed") != "false" ||
		logValue(line, "last_stage") != "commit" || timingDuration(t, line, "commit") != 2*time.Second ||
		timingDuration(t, line, "after_commit") != 0 || strings.Contains(logs.String(), "private-event-id") ||
		strings.Count(logs.String(), intakeTimingFact) != 1 {
		t.Fatalf("the unknown outcome was not frozen or exposed the raw identity:\n%s", logs)
	}
}

// Early outcomes use real preparation and transaction paths. A stopped stage owns the remaining
// time, while later stages are zero rather than being mistaken for completed work.
func TestIntakeStageTimingEarlyOutcomes(t *testing.T) {
	t.Parallel()
	pool := store.NewPool(migratedPool(t))
	for _, row := range []struct {
		name, outcome, last string
		fact                Fact
		prepareError        bool
		handlerError        error
		duplicate           bool
	}{
		{name: "preparation failed", outcome: "retry", last: "prepare", fact: DispatchIssue{Key: "CAPTURE-3"}, prepareError: true},
		{name: "unrecorded checks", outcome: "no_transaction", last: "prepare", fact: PullRequestChecks{Repo: "sjawhar/legion", Number: 42}},
		{name: "handler failed", outcome: "retry", last: "commit", fact: ListenerWake{}, handlerError: errors.New("private handler error")},
		{name: "waiting", outcome: "waiting", last: "commit", fact: ListenerWake{}, handlerError: &RetryLater{Waiting: true, Err: errors.New("private wait reason")}},
		{name: "duplicate", outcome: "duplicate", last: "after_commit", fact: ListenerWake{}, duplicate: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			ctx := testwait.Context(t)
			fake := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
			logs := &lockedBuffer{}
			spec, err := normalizedSpec(consumerSpec(logs))
			if err != nil {
				t.Fatal(err)
			}
			spec.AckWait = testwait.Remaining(t)
			if row.prepareError {
				spec.PrepareRepository = func(_ context.Context, issue DispatchIssue) (DispatchIssue, error) {
					fake.Advance(time.Second)
					return issue, errors.New("private preparation error")
				}
			}
			sample := newStageSample(spec.Project, spec.Logger)
			sample.clock = fake
			sample.start()
			defer sample.stop()
			consumer, source := 2, "envoy"
			switch row.fact.(type) {
			case DispatchIssue:
				consumer, source = 0, "dispatch"
			case PullRequestChecks:
				consumer, source = 1, "github"
			}
			decoded := decodedMessage{Source: source, EventID: row.name, Fact: row.fact}
			if row.duplicate {
				if _, err := ApplyFact(ctx, pool, decoded.Source, decoded.EventID, decoded.Fact); err != nil {
					t.Fatal(err)
				}
			}
			timing := sample.consumers[consumer].take()
			var called int
			handler := handlerFunc(func(context.Context, pgx.Tx, Fact) (Result, error) {
				called++
				fake.Advance(time.Second)
				return Result{}, row.handlerError
			})
			log := func(level slog.Level, text string, attrs ...any) { spec.Logger.Log(ctx, level, text, attrs...) }
			outcome := handleMessage(withFactTiming(ctx, timing), log, nil, spec, pool, decoded, []Handler{handler}, newDroppedSettlements())
			timing.mark(returnedStage)
			sample.consumers[consumer].finish(timing, decoded, nil, outcome)
			line := logLine(logs.String(), intakeTimingFact)
			if logValue(line, "outcome") != row.outcome || logValue(line, "last_stage") != row.last {
				t.Fatalf("outcome or last stage differs: %s", line)
			}
			if (row.prepareError || row.duplicate || row.outcome == "no_transaction") && called != 0 {
				t.Fatalf("an early outcome ran the handler %d times", called)
			}
			if row.last == "prepare" {
				for _, field := range intakeStageFields[1:] {
					if timingDuration(t, line, field) != 0 {
						t.Errorf("an unentered %s stage has a duration: %s", field, line)
					}
				}
			}
			if strings.Contains(line, "private") {
				t.Fatalf("timing exposed an error or payload: %s", line)
			}
		})
	}
}

// This is the diagnostic's real PG/NATS sample, not a replay or a direct ApplyFact call. Run with
// -v to retain its actual log lines in go test's output on success.
func TestIntakeStageTimingSample(t *testing.T) {
	// Not parallel: this sample must contain a real fact under five seconds, a wall-clock bound other tests' load can consume.
	raw := migratedPool(t)
	createWrites(t, raw)
	js, stream := testJetStream(t)
	logs := &lockedBuffer{}
	spec := consumerSpec(logs)
	spec.AckWait, spec.HandlerLimit = testwait.Remaining(t), testwait.Remaining(t)
	consumers, err := OpenConsumers(testwait.Context(t), js, store.NewPool(raw), spec)
	if err != nil {
		t.Fatal(err)
	}
	stop := runConsumers(t, consumers, writeHandler("sampled", nil))
	defer stop()
	github := publish(t, js, "notifications.github.sjawhar.legion.push.branch.legion/LEGION-208", capturedGitHubEnvelope(t, "push.json"))
	dispatch := publish(t, js, "notifications.dispatch.issue.CAPTURE-3.issue.updated", capturedIssueUpdatedEnvelope(t))
	wake := publish(t, js, legionWakeSubject, envelopeJSON(t, "stage-sample-wake", "envoy",
		`{"kind":"agent_message","session":"stage-sample-session","at":1793610000000}`))
	assertAcknowledgedThrough(t, stream, githubConsumerName(spec.Project), github)
	assertAcknowledgedThrough(t, stream, dispatchConsumerName(spec.Project), dispatch)
	assertAcknowledgedThrough(t, stream, wakeConsumerName(spec.Project), wake)
	stop()
	if got := writeCount(t, raw); got != 3 {
		t.Fatalf("committed writes = %d, want one from each consumer", got)
	}
	fast := false
	for _, row := range []struct{ consumer, class string }{
		{githubConsumerName(spec.Project), "push"},
		{dispatchConsumerName(spec.Project), "intake.DispatchIssue"},
		{wakeConsumerName(spec.Project), "wake"},
	} {
		line := logLine(logs.String(), intakeTimingFact, "consumer="+row.consumer)
		if logValue(line, "subject_class") != row.class || logValue(line, "outcome") != "applied" ||
			logValue(line, "commit_observed") != "true" || logValue(line, "last_stage") != "after_commit" {
			t.Fatalf("no complete applied timing for %s: %s\n%s", row.consumer, line, logs)
		}
		var sum time.Duration
		for _, field := range intakeStageFields {
			sum += timingDuration(t, line, field)
		}
		total := timingDuration(t, line, "total")
		if sum != total {
			t.Errorf("stages = %s, total = %s: %s", sum, total, line)
		}
		fast = fast || total < 5*time.Second
		if key := logValue(line, "event_key"); len(key) != 64 {
			t.Errorf("event_key = %q, want a SHA-256 digest", key)
		}
		for _, field := range []string{"stream_seq", "delivery_seq"} {
			if value, err := strconv.ParseUint(logValue(line, field), 10, 64); err != nil || value == 0 {
				t.Errorf("%s is not a real stream position: %s", field, line)
			}
		}
		requireLogLine(t, logs, intakeTimingStart, "consumer="+row.consumer)
		requireLogLine(t, logs, intakeTimingEnd, "consumer="+row.consumer, "sampled=1", "excluded=0", "reason=intake_stopped")
	}
	for line := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
		if strings.Contains(line, "stage timing") {
			fmt.Println(line)
		}
	}
	if !fast {
		t.Fatalf("the real sample contained no fact under five seconds:\n%s", logs)
	}
}

// Class labels come from decoded fact types, not arbitrary payload text or subject segments.
func TestIntakeStageTimingClassifiesDecodedFacts(t *testing.T) {
	t.Parallel()
	for _, row := range []struct{ fixture, subject, class string }{
		{"push.json", "notifications.github.sjawhar.legion.push.branch.legion/LEGION-208", "push"},
		{"push-base.json", "notifications.github.sjawhar.legion.push.branch.main", "push"},
		{"pr-opened.json", "notifications.github.sjawhar.legion.pr.42", "pr"},
		{"pr-closed.json", "notifications.github.sjawhar.legion.pr.42", "pr"},
		{"pr-merged.json", "notifications.github.sjawhar.legion.pr.42", "pr"},
		{"pr-synchronized.json", "notifications.github.sjawhar.legion.pr.42", "pr"},
		{"review.json", "notifications.github.sjawhar.legion.pr.42.review", "review"},
		{"checks.json", "notifications.github.sjawhar.legion.pr.42.checks", "checks"},
	} {
		decoded, err := decodeMessage(row.subject, "CAPTURE", capturedRepositories, capturedGitHubEnvelope(t, row.fixture), nil)
		if err != nil || decoded.Fact == nil {
			t.Fatalf("decode %s: fact = %T, error = %v", row.fixture, decoded.Fact, err)
		}
		class, factType := timingClass("github", decoded.Fact)
		if class != row.class || factType != fmt.Sprintf("%T", decoded.Fact) {
			t.Errorf("%s class = %s, fact = %s, want %s and the concrete fact type", row.fixture, class, factType, row.class)
		}
	}
	decoded, err := decodeMessage("notifications.dispatch.issue.CAPTURE-3.issue.updated", "CAPTURE", capturedRepositories,
		capturedIssueUpdatedEnvelope(t), nil)
	if err != nil || decoded.Fact == nil {
		t.Fatalf("decode Dispatch issue update: %v", err)
	}
	if class, _ := timingClass("dispatch", decoded.Fact); class != "intake.DispatchIssue" {
		t.Errorf("Dispatch class = %s, want the decoded event family", class)
	}
}

func timingDuration(t *testing.T, line, field string) time.Duration {
	t.Helper()
	value := logValue(line, field)
	duration, err := time.ParseDuration(value)
	if err != nil || duration < 0 {
		t.Fatalf("%s = %q, want a nonnegative duration in: %s", field, value, line)
	}
	return duration
}
