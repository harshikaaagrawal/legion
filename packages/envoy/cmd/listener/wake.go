// Wake reports for Legion's released issue pods: the wakes only this listener sees, and the
// liveness signal that says its silence means "nothing to report" rather than "nothing reporting".

package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/logging"
)

// The kinds of wake report, as the daemon's decoder reads them
// (packages/daemon/internal/intake/decode.go, decodeListenerWake).
const (
	// wakeKindRole is a message published to a role topic with no live holder that no daemon took
	// (handOffToLegion). The Legion daemon resumes the released claim of that role token, if one of
	// its own is released. The publish route raises it once, beside the 202 kept or the 404 it
	// answers, and never beside a hand-off (reportRoleWake): a kept copy reaches the session the
	// wake brings back inside the copy's hour, and a message sent with keep: false keeps nothing
	// and reaches that session on its sender's next attempt. The sweep raises it again while a copy
	// the listener kept on the role's lane has at least twenty minutes of its hour left and no live
	// session holds the role, at most once for each role in each roleWakeInterval across every
	// listener (publishSweptRoleWake).
	wakeKindRole = "role_message"
	// wakeKindAgent is a message sent to the agent subject of a session that has no record, which
	// no daemon took (handOffToLegion): an Envoy direct message, or a person's answer, comment or
	// message a Dispatch claim routes to that session.
	wakeKindAgent = "agent_message"
	// wakeKindFollowed is a message on a topic a gone session follows. The report names the
	// session and subject, so the daemon can resume its released claim. Its own consumer
	// delivers the message after it registers again.
	wakeKindFollowed = "followed_topic"
	// wakeKindReady is this listener saying it is alive and reporting, published at its start and
	// every listenerReadyInterval after it. The daemon releases no pod unless it has read one
	// within its own window, because without a positive signal "the listener sends no reports"
	// and "the listener has nothing to report" are the same silence.
	wakeKindReady = "listener_ready"
)

// listenerReadyInterval is how often a running listener republishes its liveness report. The
// daemon's window is three times this, so one report lost to a reconnect costs nothing.
const listenerReadyInterval = 5 * time.Minute

// A wake report the send routes raise is retried until the bus acknowledges it. Losing one is not
// "one wake late": a released architect gets no backstop at all (the daemon arms one for a phase
// worker only), a phase worker whose phase is closed gets none either, and the daemon's stranded
// report passes over a released claim no wake ever touched — so a report dropped during a NATS
// reconnect leaves a tree stalled with nothing saying so. R3 asks for the report to reach the
// daemon across a daemon restart too, which the stream's own retention gives once the publish is
// stored, and a publish that never happened defeats in the same way.
//
// wakeReportAttempt bounds one publish in every build but a test's that sets publishAckWaitBuild
// (wakeReportAttemptBound), wakeReportRetry is the first wait between two of them, doubling to
// wakeReportRetryCap, and wakeReportBudget bounds the whole report: past it the listener has been
// unable to reach the stream for minutes, which its own liveness report then says, and holding the
// goroutine longer buys nothing. No caller waits any of it out — a role report is published off the
// path of the 404 or the 202 kept answer it is raised beside, and an agent report off its send's
// answer (reportRoleWake, reportAgentWake). The agent delivery's own report and each followed-topic
// report make one attempt, bounded by wakeReportAttemptBound, and the stream's redelivery of the
// message is their retry (storeAgentWake, reportFollowedWakes). Each of them runs on the clock its
// caller passes, the real one in every deployment, so a test moves a clocktest.Fake past one rather
// than waiting it out.
//
// The sweep's repeated role report is not retried either: it is one attempt, bounded by
// wakeReportAttemptBound, because the next sweep raises it again (publishSweptRoleWake), and it
// holds none of wakeReporter's slots, which the reports raised beside a keep need during a bus
// outage.
const (
	wakeReportAttempt  = 2 * time.Second
	wakeReportRetry    = 250 * time.Millisecond
	wakeReportRetryCap = 15 * time.Second
	wakeReportBudget   = 5 * time.Minute
)

// publishAckWaitBuild is a test build's wait for the stream's acknowledgement of a stored publish,
// as time.ParseDuration reads it, which the tests that run the listener's binary and count its wake
// reports set with -ldflags "-X main.publishAckWaitBuild=1h0m0s" (agent_subject_wake_test.go's
// aloneListenerBinary, which new_durable_replay_test.go's rig builds too). The agent delivery's
// report makes one attempt (storeAgentWake), and a report the stream stored but acknowledged after
// wakeReportAttempt sends its message back and is stored again at the next delivery, so on a
// loaded machine those rows' counts of reports, and the listener's acknowledgement of the delivery
// that reported one, would turn on how soon an acknowledgement came. In such a build it bounds each
// wake report attempt (wakeReportAttemptBound), lifts a reported wake's budget to at least that
// wait (wakeReportBudgetBound), and bounds every stored publish of the main client
// (publishAckWaitOptions, connectListenerBus) in place of the bus's own bound. It is empty in every
// other build, whose attempts take wakeReportAttempt, whose budgets take wakeReportBudget and whose
// stored publishes the bus bounds.
var publishAckWaitBuild string

// publishAckWait is publishAckWaitBuild when a build set it, and 0 otherwise. A build that set it
// to anything but a positive duration is a broken build, and stops.
func publishAckWait() time.Duration {
	if publishAckWaitBuild == "" {
		return 0
	}
	wait, err := time.ParseDuration(publishAckWaitBuild)
	if err != nil || wait <= 0 {
		panic("main.publishAckWaitBuild is " + strconv.Quote(publishAckWaitBuild) + ", which is no positive duration")
	}
	return wait
}

// wakeReportAttemptBound bounds one wake report attempt: publishAckWait in a build that set
// publishAckWaitBuild, and wakeReportAttempt in every other build.
func wakeReportAttemptBound() time.Duration {
	if wait := publishAckWait(); wait > 0 {
		return wait
	}
	return wakeReportAttempt
}

// wakeReportBudgetBound bounds a retried wake report as a whole: at least publishAckWait in a build
// that set publishAckWaitBuild, and wakeReportBudget in every other build.
func wakeReportBudgetBound() time.Duration {
	return max(wakeReportBudget, publishAckWait())
}

// publishAckWaitClock is the main client's acknowledgement clock in a build that set
// publishAckWaitBuild (bus.WithPublishAcknowledgementClock): each stored publish waits up to wait
// for its acknowledgement in place of the bound the bus asks for, so the bus's own bound ends no
// wake report attempt before wakeReportAttemptBound does. It is the wall clock, as the bus's own
// is, and it keeps the parent's deadline when that is the earlier one.
type publishAckWaitClock struct{ wait time.Duration }

func (c publishAckWaitClock) WithTimeout(parent context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, c.wait)
}

// publishAckWaitOptions is the main client's acknowledgement clock (publishAckWaitClock) in a build
// that set publishAckWaitBuild, and no option in every other build, whose client the bus bounds.
func publishAckWaitOptions() []bus.ConnectOption {
	wait := publishAckWait()
	if wait == 0 {
		return nil
	}
	return []bus.ConnectOption{bus.WithPublishAcknowledgementClock(publishAckWaitClock{wait: wait})}
}

// wakeReport is the wire shape of a report on bus.LegionWakeTopic. At is this listener's own
// clock in epoch milliseconds, matching contracts.Envelope's KeptAt, because the stream's store
// time is the NATS server's clock and the daemon measures a wake against its own.
type wakeReport struct {
	Kind    string `json:"kind"`
	Role    string `json:"role,omitempty"`
	Session string `json:"session,omitempty"`
	Topic   string `json:"topic,omitempty"`
	At      int64  `json:"at"`
}

// roleWakeInterval is the interval the sweep's repeated wake report of a role is named by
// (sweptRoleWakeID): every listener that sweeps a role's lane inside one interval publishes the
// same report, and the stream, which keeps a message id for 72 hours, stores the first of them,
// so a role is woken at most once an interval however many listeners sweep it. It is the sweep's
// own cadence (main.go), so each pass of one listener's sweep falls in an interval of its own.
const roleWakeInterval = 5 * time.Minute

// wakeReportEnvelope builds the envelope report crosses the bus in, under eventID and dedupeKey,
// and reports false, having logged why, for a report that cannot be encoded or whose envelope
// contracts.Envelope.Validate refuses. Every field Validate requires is set, SourceEventID
// included, because a report that fails it is never published, and a dropped listener_ready
// leaves every Legion daemon's release gate shut. It is the one envelope every wake report is
// published as: the retried ones (publishWakeReport), the agent delivery's (storeAgentWake) and
// the keyed reports (storeKeyedWake).
func wakeReportEnvelope(logger *logging.Logger, report wakeReport, eventID, dedupeKey string) (contracts.Envelope, bool) {
	payload, err := json.Marshal(report)
	if err != nil {
		logger.Warn("legion wake report not encoded", slog.String("kind", report.Kind),
			slog.String("topic", report.Topic), slog.String("error", err.Error()))
		return contracts.Envelope{}, false
	}
	summary := "legion wake: " + report.Kind
	if report.Role != "" {
		summary += " " + report.Role
	}
	if report.Session != "" {
		summary += " " + report.Session
	}
	item := contracts.Envelope{
		EventID:        eventID,
		Source:         "envoy",
		SourceEventID:  eventID,
		Topic:          bus.LegionWakeTopic,
		DedupeKey:      dedupeKey,
		IssuedAt:       report.At,
		PayloadSummary: summary,
		Payload:        string(payload),
		TraceID:        id.New(),
	}
	if err := item.Validate(); err != nil {
		logger.Warn("legion wake report not valid", slog.String("kind", report.Kind),
			slog.String("topic", report.Topic), slog.String("error", err.Error()))
		return contracts.Envelope{}, false
	}
	return item, true
}

// publishWakeReport publishes one report on bus.LegionWakeTopic, retrying until the stream
// acknowledges it, the server refuses it under the listener's grant (bus.ErrPublishDenied, which
// the server gives again however often it is sent, so a retry would only hold one of
// wakeReportsInFlight's slots until the budget ran out), the whole report's budget runs out, or ctx
// ends with the listener. Nothing waits for it: the 404 or the 202 kept answer it was raised beside
// is answered whatever the bus does, and is answered without waiting for it (reportRoleWake). The
// budget, each attempt's bound and the wait between two attempts run on clk.
//
// Every attempt publishes the one envelope built below (wakeReportEnvelope), under the one event
// id and dedupe key, as the stream keeps no duplicate window for these: an attempt the stream
// stored and failed to acknowledge is reported twice, and a wake the daemon has taken already is
// taken no second time (its mark's key is the report's event id, which every attempt of one report
// carries, and the role and agent reports of one message carry the same name whichever attempt the
// daemon reads).
func publishWakeReport(lifetime context.Context, clk clock.Clock, client *bus.Client, logger *logging.Logger, report wakeReport) {
	if client == nil {
		return
	}
	report.At = contracts.NowMillis()
	eventID := id.New()
	item, ok := wakeReportEnvelope(logger, report, eventID, "legion.wake."+eventID)
	if !ok {
		return
	}
	ctx, cancel := clk.WithTimeout(lifetime, wakeReportBudgetBound())
	defer cancel()
	for attempt, wait := 1, wakeReportRetry; ; attempt++ {
		if err := publishWithinBudget(ctx, clk, client, item); err == nil {
			logger.Info("legion wake report published", slog.String("kind", report.Kind),
				slog.String("role", report.Role), slog.String("session", report.Session),
				slog.String("topic", report.Topic), slog.Int("attempts", attempt))
			return
		} else if ctx.Err() != nil || errors.Is(err, bus.ErrPublishDenied) {
			logger.Warn("legion wake report not published", slog.String("kind", report.Kind),
				slog.String("role", report.Role), slog.String("session", report.Session),
				slog.String("topic", report.Topic),
				slog.Int("attempts", attempt), slog.String("error", err.Error()))
			return
		} else {
			logger.Warn("legion wake report not published; retrying until the bus takes it",
				slog.String("kind", report.Kind), slog.String("role", report.Role),
				slog.String("topic", report.Topic),
				slog.String("session", report.Session), slog.Int("attempts", attempt), slog.String("error", err.Error()))
		}
		if clk.Sleep(ctx, wait) != nil {
			return
		}
		if wait *= 2; wait > wakeReportRetryCap {
			wait = wakeReportRetryCap
		}
	}
}

// storeAgentWake publishes one agent wake report for sessionID on bus.LegionWakeTopic and waits
// for the stream to store it, for at most wakeReportAttemptBound on clk. It is the agent
// delivery's report (reportNoRecordWake, reached through decideNoRecordAgentMessage from
// noRecordAgentDelivery and from unreadAgentDelivery once no daemon took the message), made inside
// the delivery and under no lifetime but its own bound: the delivery acknowledges its message only
// once this answers nil, and a report the stream did not store sends the message back, so the next
// delivery tries again. It makes one attempt, and each attempt is a report with an event id of its
// own: the daemon takes the first wake of a released role and no second one (TakePodWake). A
// report wakeReportEnvelope cannot build answers an error, as one the stream did not store does.
func storeAgentWake(clk clock.Clock, client *bus.Client, logger *logging.Logger, sessionID string) error {
	eventID := id.New()
	report := wakeReport{Kind: wakeKindAgent, Session: sessionID, At: contracts.NowMillis()}
	item, ok := wakeReportEnvelope(logger, report, eventID, "legion.wake."+eventID)
	if !ok {
		return errors.New("the agent wake report of session " + sessionID + " could not be built")
	}
	return publishWithinBudget(context.Background(), clk, client, item)
}

// publishWithinBudget makes one publish attempt, bounded by wakeReportAttemptBound on clk and by
// what is left of the report's whole budget.
func publishWithinBudget(budget context.Context, clk clock.Clock, client *bus.Client, item contracts.Envelope) error {
	ctx, cancel := clk.WithTimeout(budget, wakeReportAttemptBound())
	defer cancel()
	return client.PublishWithin(ctx, item)
}

// sweptRoleWakeID is the message id and the dedupe key of the sweep's wake report of role at now:
// legion.wake.role.<role>.<the start of the roleWakeInterval now falls in, in Unix seconds>. Every
// listener names one role's report in one interval the same way, whichever of them sweeps.
func sweptRoleWakeID(role string, now time.Time) string {
	return "legion.wake.role." + role + "." + strconv.FormatInt(now.Truncate(roleWakeInterval).Unix(), 10)
}

// publishSweptRoleWake publishes role's wake report from the sweep (raiseKeptRoleWake), dated now,
// the listener's clock: one attempt, bounded by wakeReportAttemptBound on clk and by lifetime,
// under the message id and the dedupe key of the interval now falls in (sweptRoleWakeID), and an
// event id made from that key (keyedEventID), so the stream stores one report for a role in each
// interval across every listener. A listener whose report the stream already held logs it as
// already stored and not as published, so a count of published lines is a count of stored
// reports. A report that did not reach the stream is logged and not retried: the next sweep raises
// it again while no live session holds the role and its kept lane still holds a copy that wakes it
// (raiseKeptRoleWake, keptLaneWakesItsRole). A report the bus refuses before it sends anything,
// because the deployed stream does not capture bus.LegionWakeTopic, as a read of its subjects made
// for the publish confirms (bus.ErrSubjectNotDeployed, bus.Client.PublishStoredAck), is such a
// report.
func publishSweptRoleWake(lifetime context.Context, clk clock.Clock, client *bus.Client, logger *logging.Logger, role string, now time.Time) {
	if client == nil {
		return
	}
	key := sweptRoleWakeID(role, now)
	report := wakeReport{Kind: wakeKindRole, Role: role, At: now.UnixMilli()}
	if err := storeKeyedWake(lifetime, clk, client, logger, report, key); err != nil && !errors.Is(err, errWakeReportNotBuilt) {
		logger.Warn("legion wake report not published", slog.String("kind", report.Kind),
			slog.String("role", role), slog.String("session", report.Session), slog.String("topic", report.Topic),
			slog.Int("attempts", 1), slog.String("dedupe_key", key), slog.String("error", err.Error()))
	}
}

var errWakeReportNotBuilt = errors.New("the wake report could not be built")

// storeKeyedWake attempts one stored publish, bounded by wakeReportAttemptBound on clk and by
// lifetime. It uses key as both the message ID and envelope dedupe key. The two success lines
// distinguish a new report from one JetStream already holds.
func storeKeyedWake(lifetime context.Context, clk clock.Clock, client *bus.Client, logger *logging.Logger, report wakeReport, key string) error {
	item, ok := wakeReportEnvelope(logger, report, keyedEventID(key), key)
	if !ok {
		return errWakeReportNotBuilt
	}
	ctx, cancel := clk.WithTimeout(lifetime, wakeReportAttemptBound())
	defer cancel()
	ack, err := client.PublishStoredAck(ctx, bus.LegionWakeTopic, item, key)
	if err != nil {
		return err
	}
	if ack.Duplicate {
		logger.Info("legion wake report was already stored", slog.String("kind", report.Kind),
			slog.String("role", report.Role), slog.String("session", report.Session),
			slog.String("topic", report.Topic), slog.String("dedupe_key", key))
	} else {
		logger.Info("legion wake report published", slog.String("kind", report.Kind),
			slog.String("role", report.Role), slog.String("session", report.Session), slog.String("topic", report.Topic),
			slog.Int("attempts", 1), slog.String("dedupe_key", key))
	}
	return nil
}

// wakeReportsInFlight is how many wake reports may be retrying at once. One report holds its
// goroutine for as long as wakeReportBudget, and during a bus outage every role send with no
// holder and every send to a session with no record raises one, so an unbounded reporter turns a
// minutes-long outage into a goroutine and a report's worth of memory per such request. Past
// the cap a report is dropped and said so in the listener's log. The wake it carried is lost
// until its sender tries again or, for a phase worker whose phase is open, the daemon's
// backstop runs out: a pod the daemon released before the outage stays released.
const wakeReportsInFlight = 64

// wakeReporter publishes wake reports off the paths that raise them: under the listener's own
// lifetime, so the shutdown ends every retry still running, and no more than
// wakeReportsInFlight at a time.
type wakeReporter struct {
	lifetime context.Context
	client   *bus.Client
	slots    chan struct{}
	// clock is what each report's budget, its attempts' bounds and the waits between them run on
	// (publishWakeReport). It is nil in production and in every test that does not drive those
	// timers, and clk reads it as clock.Real then; a test that does sets a clocktest.Fake here once
	// newWakeReporter has returned, and moves it past the wait it reads armed on it.
	clock clock.Clock
}

func newWakeReporter(lifetime context.Context, client *bus.Client) *wakeReporter {
	return &wakeReporter{lifetime: lifetime, client: client, slots: make(chan struct{}, wakeReportsInFlight)}
}

// clk is the clock r's reports run on: the one a test gave it, and clock.Real for a reporter
// built without one.
func (r *wakeReporter) clk() clock.Clock {
	if r.clock == nil {
		return clock.Real()
	}
	return r.clock
}

// report publishes one report off the caller's path. The caller is writing a 404 the report
// owes nothing, and every role send that no holder and no daemon took raises one — including
// the common case where no daemon holds a released claim of that role at all — so publishing it
// inline would put the report's retries in front of each of those 404s.
func (r *wakeReporter) report(logger *logging.Logger, report wakeReport) {
	if r == nil || r.client == nil {
		return
	}
	select {
	case r.slots <- struct{}{}:
	default:
		logger.Warn("legion wake report dropped: too many are already retrying",
			slog.String("kind", report.Kind), slog.String("role", report.Role),
			slog.String("session", report.Session), slog.String("topic", report.Topic), slog.Int("inFlight", wakeReportsInFlight))
		return
	}
	go func() {
		defer func() { <-r.slots }()
		publishWakeReport(r.lifetime, r.clk(), r.client, logger, report)
	}()
}

// reportRoleWake reports that a message was published to role, no live session held it, and no
// daemon took it. The role is the claim token a Legion role topic is named by, which is what the
// daemon matches its own released claims on.
func reportRoleWake(d *listenerDeps, logger *logging.Logger, role string) {
	if d == nil || role == "" {
		return
	}
	d.wakes.report(logger, wakeReport{Kind: wakeKindRole, Role: role})
}

// reportAgentWake reports, off the send route's answer, that a message was sent to the agent
// subject of sessionID while the session had no record, and no daemon took it.
func reportAgentWake(wakes *wakeReporter, logger *logging.Logger, sessionID string) {
	if sessionID == "" {
		return
	}
	wakes.report(logger, wakeReport{Kind: wakeKindAgent, Session: sessionID})
}

// startListenerReadyReports publishes this listener's liveness report at once and every
// listenerReadyInterval until ctx ends. It is the whole of the daemon's R7 gate: a daemon that
// has read no report within its window releases nothing, so a listener that is down, partitioned
// from the stream, or denied the publish by its own grant holds release off rather than letting
// pods be released into a silence nothing would wake them out of. Its reports run on the real
// clock, as its interval does.
func startListenerReadyReports(ctx context.Context, client *bus.Client, logger *logging.Logger, interval time.Duration) {
	if interval <= 0 {
		interval = listenerReadyInterval
	}
	go func() {
		publishWakeReport(ctx, clock.Real(), client, logger, wakeReport{Kind: wakeKindReady})
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				publishWakeReport(ctx, clock.Real(), client, logger, wakeReport{Kind: wakeKindReady})
			}
		}
	}()
}
