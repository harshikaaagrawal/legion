package intake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/sjawhar/legion/daemon/internal/clock"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
)

// A separate allowance for each consumer prevents a busy consumer from using the others' sample.
// The count caps fact lines at 3,000 per intake run. The window also ends a quiet sample without
// waiting for a restart. The correction based on this temporary diagnostic removes it.
const (
	intakeTimingFacts  = 1000
	intakeTimingWindow = 10 * time.Minute
	intakeTimingStart  = "intake: stage timing sample started"
	intakeTimingFact   = "intake: fact stage timing"
	intakeTimingEnd    = "intake: stage timing sample ended"
)

type intakeStage uint8

const (
	preparedStage intakeStage = iota
	turnedStage
	lockedStage
	handledStage
	committedStage
	returnedStage
)

var intakeStageFields = [...]string{
	preparedStage:  "prepare",
	turnedStage:    "turn_wait",
	lockedStage:    "lock_wait",
	handledStage:   "handler",
	committedStage: "commit",
	returnedStage:  "after_commit",
}

// factTiming holds only timestamps, never a fact or message. The store's outcome watcher can run
// the first commit hook after ApplyFact has returned. The mutex and frozen snapshot let that hook
// record no new timing after the single return line, and keep that path free of data races.
type factTiming struct {
	mu      sync.Mutex
	clock   clock.Clock
	started time.Time
	ends    [len(intakeStageFields)]time.Time
	applied bool
	frozen  bool
}

type factTimingKey struct{}

func withFactTiming(ctx context.Context, timing *factTiming) context.Context {
	if timing == nil {
		return ctx
	}
	return context.WithValue(ctx, factTimingKey{}, timing)
}

// A joined or nested fact must not overwrite the delivery's outer transaction measurements.
func applyTiming(ctx context.Context, joins bool) *factTiming {
	timing, _ := ctx.Value(factTimingKey{}).(*factTiming)
	if timing == nil || joins {
		return nil
	}
	timing.mu.Lock()
	defer timing.mu.Unlock()
	if timing.applied || timing.frozen {
		return nil
	}
	timing.applied = true
	return timing
}

func (t *factTiming) mark(stage intakeStage) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.frozen && t.ends[stage].IsZero() {
		t.ends[stage] = t.clock.Now()
		if stage == returnedStage {
			t.frozen = true
		}
	}
}

// The existing turn release stays first. Neither this hook nor any mark performs I/O.
func (t *factTiming) release(turn func()) func() {
	if t == nil {
		return turn
	}
	return func() {
		turn()
		t.mark(committedStage)
	}
}

func (t *factTiming) appendAttributes(attributes []any) []any {
	t.mu.Lock()
	defer t.mu.Unlock()
	previous, returned := t.started, t.ends[returnedStage]
	last, stopped := intakeStageFields[len(intakeStageFields)-1], false
	for stage, field := range intakeStageFields {
		var took time.Duration
		if !stopped {
			end := t.ends[stage]
			if end.IsZero() {
				end, last, stopped = returned, field, true
			}
			took = end.Sub(previous)
			previous = end
		}
		attributes = append(attributes, field, took)
	}
	return append(attributes, "total", returned.Sub(t.started), "last_stage", last,
		"commit_observed", !t.ends[committedStage].IsZero())
}

// stageSample is one intake run's bounded diagnostic, shared by its three consumers. It keeps
// counters, not event identities. Coverage counts only decoded facts that enter
// handleMessage during the window. No-fact messages, replays and other ApplyFact callers are
// outside this sample. A closing window waits for sampled handlings to return before its end
// lines, so their sampled counts equal the number of timing lines actually written.
type stageSample struct {
	mu        sync.Mutex
	clock     clock.Clock
	log       *slog.Logger
	limit     uint64
	started   bool
	closing   atomic.Bool
	ended     bool
	deadline  time.Time
	timer     clock.Timer
	reason    string
	active    uint64
	consumers [3]consumerSample
}

type consumerSample struct {
	sample            *stageSample
	name, kind        string
	sampled, excluded uint64
}

func newStageSample(project string, log *slog.Logger) *stageSample {
	s := &stageSample{clock: clock.Real(), log: log, limit: intakeTimingFacts}
	s.consumers = [3]consumerSample{
		{sample: s, name: dispatchConsumerName(project), kind: "dispatch"},
		{sample: s, name: githubConsumerName(project), kind: "github"},
		{sample: s, name: wakeConsumerName(project), kind: "wake"},
	}
	return s
}

func (s *stageSample) start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return
	}
	s.started = true
	s.deadline = s.clock.Now().Add(intakeTimingWindow)
	for i := range s.consumers {
		s.log.Info(intakeTimingStart, "consumer", s.consumers[i].name,
			"facts_per_consumer", s.limit, "window", intakeTimingWindow)
	}
	s.timer = s.clock.AfterFunc(intakeTimingWindow, func() { s.close("window_elapsed") })
}

func (s *stageSample) stop() {
	s.timer.Stop()
	s.close("intake_stopped")
}

func (s *stageSample) close(reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeLocked(reason)
}

func (s *stageSample) closeLocked(reason string) {
	if s.closing.CompareAndSwap(false, true) {
		s.reason = reason
	}
	if !s.ended && s.active == 0 {
		s.ended = true
		for i := range s.consumers {
			c := &s.consumers[i]
			s.log.Info(intakeTimingEnd, "consumer", c.name, "sampled", c.sampled,
				"excluded", c.excluded, "reason", s.reason)
		}
	}
}

func (c *consumerSample) take() *factTiming {
	if c == nil {
		return nil
	}
	s := c.sample
	// After the window closes, a take returns here without the mutex the three consumers share.
	// The check under the mutex below still catches a close that races this take.
	if s.closing.Load() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.closing.Load() {
		return nil
	}
	now := s.clock.Now()
	if !now.Before(s.deadline) {
		s.closeLocked("window_elapsed")
		return nil
	}
	if c.sampled == s.limit {
		c.excluded++
		return nil
	}
	c.sampled++
	s.active++
	return &factTiming{clock: s.clock, started: now}
}

func (c *consumerSample) finish(timing *factTiming, decoded decodedMessage, metadata *jetstream.MsgMetadata, outcome messageOutcome) {
	if timing == nil {
		return
	}
	// Hash the store's normalized event identity. No payload, raw subject, arbitrary event ID or
	// error text enters this diagnostic. Stream and delivery sequences correlate a delivery too.
	key := sha256.Sum256([]byte(storetext.Text(decoded.EventID)))
	class, factType := timingClass(c.kind, decoded.Fact)
	attributes := make([]any, 0, 34)
	attributes = append(attributes, "consumer", c.name, "subject_class", class,
		"fact", factType, "event_key", hex.EncodeToString(key[:]),
		"outcome", timingOutcome(outcome), "delivered", deliveredCount(metadata))
	if metadata != nil {
		attributes = append(attributes, "stream_seq", metadata.Sequence.Stream, "delivery_seq", metadata.Sequence.Consumer)
	}
	c.sample.log.Info(intakeTimingFact, timing.appendAttributes(attributes)...)
	s := c.sample
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.closing.Load() {
		s.closeLocked(s.reason)
	}
}

func timingClass(consumer string, fact Fact) (class, factType string) {
	factType = fmt.Sprintf("%T", fact)
	if consumer == "dispatch" {
		// Concrete fact names distinguish Dispatch event families without logging a payload field.
		return factType, factType
	}
	if consumer == "wake" {
		return "wake", factType
	}
	switch fact.(type) {
	case Push, BasePush:
		return "push", factType
	case PullRequestReview:
		return "review", factType
	case PullRequestChecks:
		return "checks", factType
	default:
		return "pr", factType
	}
}

func timingOutcome(outcome messageOutcome) string {
	switch outcome.kind {
	case outcomeApplied:
		return "applied"
	case outcomeDuplicate:
		return "duplicate"
	case outcomeNak:
		if errors.Is(outcome.err, store.ErrCommitOutcomeUnknown) {
			return "commit_unknown"
		}
		var later *RetryLater
		if errors.As(outcome.err, &later) && later.Waiting {
			return "waiting"
		}
		return "retry"
	default:
		return "no_transaction"
	}
}
