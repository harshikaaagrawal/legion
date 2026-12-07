package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// The wake report's wire shape is what the Legion daemon's decoder reads
// (packages/daemon/internal/intake/decode.go, decodeListenerWake): a kind, the listener's own
// clock in epoch milliseconds, and any role token, session or followed topic the kind needs.
// A role report names no session and an agent or followed-topic report no role, so a daemon
// never matches one against the wrong claim.
func TestTheWakeReportsWireShape(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		report wakeReport
		want   map[string]any
	}{
		{
			name:   "a role message",
			report: wakeReport{Kind: wakeKindRole, Role: "legion-legion-legion-208-implementer", At: 1762070400000},
			want:   map[string]any{"kind": "role_message", "role": "legion-legion-legion-208-implementer", "at": float64(1762070400000)},
		},
		{
			name:   "an agent message",
			report: wakeReport{Kind: wakeKindAgent, Session: "session-1", At: 1762070400000},
			want:   map[string]any{"kind": "agent_message", "session": "session-1", "at": float64(1762070400000)},
		},
		{
			name:   "a followed topic",
			report: wakeReport{Kind: wakeKindFollowed, Session: "session-1", Topic: "notifications.team.example", At: 1762070400000},
			want:   map[string]any{"kind": "followed_topic", "session": "session-1", "topic": "notifications.team.example", "at": float64(1762070400000)},
		},
		{
			name:   "the liveness report",
			report: wakeReport{Kind: wakeKindReady, At: 1762070400000},
			want:   map[string]any{"kind": "listener_ready", "at": float64(1762070400000)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			encoded, err := json.Marshal(tc.report)
			if err != nil {
				t.Fatalf("encode the report: %v", err)
			}
			var got map[string]any
			if err := json.Unmarshal(encoded, &got); err != nil {
				t.Fatalf("decode the report: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("report = %v, want exactly %v", got, tc.want)
			}
			for key, value := range tc.want {
				if got[key] != value {
					t.Fatalf("report[%s] = %v, want %v", key, got[key], value)
				}
			}
		})
	}
}

// A report with no bus to publish on is dropped, never a panic: a listener built without a
// client in a test answers its 404s as it always did.
func TestAWakeReportWithNoBusIsDropped(t *testing.T) {
	t.Parallel()
	publishWakeReport(context.Background(), clock.Real(), nil, logging.New("test"), wakeReport{Kind: wakeKindReady})
	reportAgentWake(nil, logging.New("test"), "")
	if !bus.StreamCaptures(bus.LegionWakeTopic) {
		t.Fatalf("the stream does not capture the wake topic")
	}
}

// wakeLogged is the first line of logs, a wake report's log of one JSON object a line, whose
// message is msg, decoded. The row fails, printing the log, when no line is.
func wakeLogged(t *testing.T, logs *lockedBuffer, msg string) map[string]any {
	t.Helper()
	line, ok := logtest.LineWhere(logtest.JSONLines(t, logs.String()), func(line map[string]any) bool {
		return line["msg"] == msg
	})
	if !ok {
		t.Fatalf("the report logged no %q:\n%s", msg, logs.String())
	}
	return line
}

// Every wake report the listener publishes is an envelope the stream takes and a Legion daemon
// reads. The report's payload was proven above and the feature was still dead: an envelope
// missing one required field is dropped by publishWakeReport's own Validate, and a dropped
// listener_ready holds every daemon's release gate shut for ever (the daemon's
// workflowRuntime.listenerLive). So this reads what actually crossed the bus, for each of the
// four kinds, and checks every field contracts.Envelope.Validate requires — source_event_id,
// the one that was missing, among them.
func TestEveryWakeReportCrossesTheBusAsAValidEnvelope(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	requireEveryWakeReportCrossesTheBus(t, url, url, func(_ int, publish func()) { publish() })
}

// TestEveryWakeReportCrossesTheBusOnceThoughTheStreamAcknowledgesItLate is the row above, with the
// reports' client reaching the server through a proxy that holds the stream's acknowledgement of
// the first report for half as long again as a report's attempt (wakeReportAttempt), the latency
// of a stand-in that answers late on purpose (testwait.Pause). The row reads one message for each
// report, so a report the stream stored and acknowledged after its attempt had ended on the wall
// clock, which the report then publishes again, is read in the next report's place: no verdict of
// the row turns on how soon an acknowledgement comes.
func TestEveryWakeReportCrossesTheBusOnceThoughTheStreamAcknowledgesItLate(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	proxy := testnats.StartProxy(t, url)
	requireEveryWakeReportCrossesTheBus(t, proxy.URL(), url, func(report int, publish func()) {
		if report != 0 {
			publish()
			return
		}
		// The reader's own timers are held to the give-up (bus.WithClock(heldToTheGiveUp(t))), so
		// its connect's reads end when the server answers them.
		reader, err := bus.Connect([]string{url}, answeredRequests(t), bus.WithClock(heldToTheGiveUp(t)))
		if err != nil {
			t.Fatalf("connect the reader of what the stream holds: %v", err)
		}
		defer reader.Close()
		proxy.FreezeServerReplies()
		published := make(chan struct{})
		go func() {
			defer close(published)
			publish()
		}()
		testwait.Until(t, "the stream to hold the first report, whose acknowledgement the proxy holds", func() (int, bool) {
			stored := storedWakeCount(t, reader)
			return stored, stored >= 1
		})
		testwait.Pause(wakeReportAttempt + wakeReportAttempt/2)
		proxy.Restore()
		<-published
	})
}

// requireEveryWakeReportCrossesTheBus publishes a report of each kind through a client of the
// server at clientURL, each publish made inside around (around(i, publish) for the i-th report),
// and reads what crossed the bus on a core subscriber of readURL, one message for each report.
func requireEveryWakeReportCrossesTheBus(t *testing.T, clientURL, readURL string, around func(report int, publish func())) {
	t.Helper()
	// The client's own timers are held to the give-up (bus.WithClock(heldToTheGiveUp(t))), as its
	// acknowledgement wait is: the stream's ensure and the bucket opens of its start end when the
	// server answers them. The proxy of the late row holds the server's replies and cuts nothing, so
	// the client never reconnects.
	client, err := bus.ConnectOwningStream([]string{clientURL}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the bus: %v", err)
	}
	t.Cleanup(client.Close)
	conn := testnats.Connect(t, readURL)
	t.Cleanup(conn.Close)
	subscription, err := conn.SubscribeSync(bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("subscribe to %s: %v", bus.LegionWakeTopic, err)
	}
	t.Cleanup(func() { _ = subscription.Unsubscribe() })
	if err := conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the subscription: %v", err)
	}

	for i, report := range []wakeReport{
		{Kind: wakeKindRole, Role: "legion-legion-legion-208-implementer"},
		{Kind: wakeKindAgent, Session: "session-1"},
		{Kind: wakeKindFollowed, Session: "session-1", Topic: "notifications.team.example"},
		{Kind: wakeKindReady},
	} {
		// The report's attempt, budget and retry waits and the client's acknowledgement wait are held
		// to the give-up (heldToTheGiveUp), so each report is one attempt that ends when the stream
		// answers it, however late, and the row reads one message per report. A followed-topic report
		// is stored once under its key (storeKeyedWake), as the delivery stores it.
		reportClock := heldToTheGiveUp(t)
		logger := logging.New("test")
		var key string
		var stored error
		testwait.Returns(t, "the "+report.Kind+" report to be published", func() {
			around(i, func() {
				if report.Kind != wakeKindFollowed {
					publishWakeReport(context.Background(), reportClock, client, logger, report)
					return
				}
				now := time.Now()
				report.At = now.UnixMilli()
				key = followedWakeID(report.Session, report.Topic, now)
				stored = storeKeyedWake(context.Background(), reportClock, client, logger, report, key)
			})
		})
		if stored != nil {
			t.Fatalf("store the followed-topic wake: %v", stored)
		}
		message, err := subscription.NextMsgWithContext(testwait.Context(t))
		if err != nil {
			t.Fatalf("the %s report never reached %s: %v", report.Kind, bus.LegionWakeTopic, err)
		}
		var item contracts.Envelope
		if err := json.Unmarshal(message.Data, &item); err != nil {
			t.Fatalf("decode the %s report's envelope: %v", report.Kind, err)
		}
		if err := item.Validate(); err != nil {
			t.Fatalf("the %s report's envelope is not valid: %v", report.Kind, err)
		}
		for _, required := range []struct{ field, value string }{
			{"event_id", item.EventID},
			{"source", item.Source},
			{"source_event_id", item.SourceEventID},
			{"topic", item.Topic},
			{"dedupe_key", item.DedupeKey},
			{"payload_summary", item.PayloadSummary},
			{"trace_id", item.TraceID},
			{"payload", item.Payload},
		} {
			if strings.TrimSpace(required.value) == "" {
				t.Errorf("the %s report's envelope carries no %s", report.Kind, required.field)
			}
		}
		if item.IssuedAt == 0 {
			t.Errorf("the %s report's envelope carries no issued_at", report.Kind)
		}
		if item.Source != "envoy" || item.Topic != bus.LegionWakeTopic {
			t.Errorf("the %s report crossed as source %q on %q, want envoy on %s",
				report.Kind, item.Source, item.Topic, bus.LegionWakeTopic)
		}
		var payload map[string]any
		if err := json.Unmarshal([]byte(item.Payload), &payload); err != nil {
			t.Fatalf("decode the %s report's payload: %v", report.Kind, err)
		}
		if payload["kind"] != report.Kind {
			t.Errorf("the %s report's payload says kind %v", report.Kind, payload["kind"])
		}
		if report.Kind == wakeKindFollowed {
			if payload["topic"] != report.Topic || payload["session"] != report.Session {
				t.Errorf("followed-topic payload = %v, want topic %s and session %s", payload, report.Topic, report.Session)
			}
			if item.EventID != keyedEventID(key) || item.DedupeKey != key || message.Header.Get(nats.MsgIdHdr) != key {
				t.Errorf("followed-topic event ID %q, dedupe key %q and message ID %q, want IDs derived from %q",
					item.EventID, item.DedupeKey, message.Header.Get(nats.MsgIdHdr), key)
			}
		}
	}
}

// R3: a wake report is retried until the bus takes it. Losing one is not "one wake late": the
// daemon arms a backstop for a phase worker of an open phase alone, so a released architect, and
// a worker whose phase is closed, have nothing else that brings their pod back, and the daemon's
// stranded report passes over a released claim no wake ever touched. A report dropped while the
// stream is out of reach — a reconnect, a stream not yet reconciled — would leave such a tree
// stalled with nothing saying so.
//
// The bus here is out of reach exactly that way: a client of an account whose stream does not
// exist yet cannot publish to it at all, and the stream arrives while the report is retrying. The
// report runs on a fake clock, so its wait before the next attempt ends where the row moves it,
// once the stream is there.
func TestAWakeReportIsRetriedUntilTheBusTakesIt(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	requireAWakeReportIsRetriedUntilTheBusTakesIt(t, url, url, nil, func(*bus.Client) {})
}

// TestAWakeReportIsRetriedUntilTheBusTakesItThoughTheStreamAcknowledgesTheRetryLate is the row
// above, with the report's client reaching the server through a proxy that holds the stream's
// acknowledgement of the retried attempt for three times a report's attempt (wakeReportAttempt),
// past the bus's own five-second bound on an acknowledgement. The row moves the report's clock
// once, so a retried attempt that the client's acknowledgement bound ended on the wall clock waits
// for a third attempt that never comes: no verdict of the row turns on how soon an acknowledgement
// comes.
func TestAWakeReportIsRetriedUntilTheBusTakesItThoughTheStreamAcknowledgesTheRetryLate(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	proxy := testnats.StartProxy(t, url)
	requireAWakeReportIsRetriedUntilTheBusTakesIt(t, proxy.URL(), url, proxy.FreezeServerReplies, func(owner *bus.Client) {
		testwait.Until(t, "the stream to hold the retried report, whose acknowledgement the proxy holds", func() (int, bool) {
			stored := storedWakeCount(t, owner)
			return stored, stored >= 1
		})
		testwait.Pause(3 * wakeReportAttempt)
		proxy.Restore()
	})
}

// requireAWakeReportIsRetriedUntilTheBusTakesIt is the retry row over a report client of the
// server at clientURL, on url's stream: beforeRetry, when it is not nil, runs once the stream
// exists and before the report's clock moves to the retry, and afterRetry once it has moved, with
// the stream's owner. The retried attempt's outcome is read off the report's log before the row
// waits for its goroutine, so an attempt that failed fails the row by name. The report client's
// acknowledgement wait and its own timers (bus.WithClock), and the stream owner's own timers, are
// held to the give-up (heldToTheGiveUp), while the first attempt finds no stream and is answered
// at once (no responders) so it still fails and retries. The proxy of the late row holds the
// server's replies and cuts nothing, so no client reconnects.
func requireAWakeReportIsRetriedUntilTheBusTakesIt(t *testing.T, clientURL, url string, beforeRetry func(), afterRetry func(owner *bus.Client)) {
	t.Helper()
	client, err := bus.Connect([]string{clientURL}, answeredRequests(t), bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the bus: %v", err)
	}
	t.Cleanup(client.Close)
	start := time.Unix(0, 0)
	reportClock := clocktest.New(start)
	logs := &lockedBuffer{}
	lifetime, stopListener := context.WithCancel(context.Background())
	t.Cleanup(stopListener)
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		publishWakeReport(lifetime, reportClock, client, logging.NewWithWriter("test", logs),
			wakeReport{Kind: wakeKindAgent, Session: "session-released"})
	}()

	// The first attempt finds no stream and ends: the report says it will try again and waits
	// for its next attempt on its own clock.
	testwait.Next(t, "the report's first attempt to fail and say it is retried", logs.Stream(), func(line string) bool {
		return strings.Contains(line, "retrying until the bus takes it")
	})
	if retrying := wakeLogged(t, logs, "legion wake report not published; retrying until the bus takes it"); retrying["attempts"] != float64(1) {
		t.Fatalf("the report's first failure was logged as attempt %v, want 1: %v", retrying["attempts"], retrying)
	}
	reportClock.AwaitArmedAt(t, "the report's wait before its second attempt", start.Add(wakeReportRetry))

	// The stream arrives only once the first attempt has ended, as a reconnect or a deployment's
	// first reconcile brings it back: a report published once, however long its own bound, is gone
	// by then, and only a retry still has it to send.
	owner, err := bus.ConnectOwningStream([]string{url}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("create the stream: %v", err)
	}
	t.Cleanup(owner.Close)
	if beforeRetry != nil {
		beforeRetry()
	}
	reportClock.Advance(wakeReportRetry)
	afterRetry(owner)
	if retried := testwait.Next(t, "the retried attempt's outcome in the report's log", logs.Stream(), func(line string) bool {
		return strings.Contains(line, "legion wake report") && strings.Contains(line, `"attempts":2`)
	}); !strings.Contains(retried, "legion wake report published") {
		t.Fatalf("the retried attempt was not published: %s", retried)
	}
	testwait.Receive(t, "the retried report to be published and its goroutine to end", reported)

	if published := wakeLogged(t, logs, "legion wake report published"); published["attempts"] != float64(2) {
		t.Fatalf("the report was published at attempt %v, want its second, the retry: %v", published["attempts"], published)
	}

	// What the report is read from is the stream, not the subject: a publish the stream never
	// acknowledged still reaches a core subscriber of that subject, and a wake the stream does
	// not hold reaches no daemon's durable and survives no daemon restart (R3).
	message, err := owner.JS().GetLastMsg(bus.Stream, bus.LegionWakeTopic)
	if err != nil {
		t.Fatalf("the stream never stored the agent_message report: %v", err)
	}
	var item contracts.Envelope
	if err := json.Unmarshal(message.Data, &item); err != nil {
		t.Fatalf("decode the report's envelope: %v", err)
	}
	if err := item.Validate(); err != nil {
		t.Fatalf("the retried report's envelope is not valid: %v", err)
	}
	if !strings.Contains(item.Payload, `"session":"session-released"`) {
		t.Fatalf("the stream holds %q, not the retried report of session-released", item.Payload)
	}
}

// A wake report the server refuses under the listener's grant is given up at its first attempt,
// naming the refusal, rather than published again until its five-minute budget runs out with one
// of the reports in flight held all that time: the grant refuses it again however often it is
// sent.
//
// The report runs on a fake clock the row never moves, and the client's acknowledgement wait is
// held to the give-up (heldToTheGiveUp): its attempt's bound, its budget, its wait before a retry
// and the client's acknowledgement wait end at no moment before the give-up, so the refusal is what
// answers the publish (bus.ErrPublishDenied), and a report that waited for any of them instead
// would not return before the shared wait fails it. The admin's client that creates the stream,
// and the listener's client, hold their own timers to the give-up (bus.WithClock), the admin's
// start's hang guard (startGuardAtGiveUp) among them, so the stream's creation and each client's
// start end when the server answers them.
func TestAWakeReportTheGrantRefusesIsGivenUpAtOnce(t *testing.T) {
	t.Parallel()
	client := deniedGrantClientOwnedWith(t, []bus.ConnectOption{startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t))},
		[]bus.ConnectOption{bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t))}, bus.LegionWakeTopic)
	logs := &lockedBuffer{}
	lifetime, stopListener := context.WithCancel(context.Background())
	t.Cleanup(stopListener)
	started := time.Now()
	testwait.Returns(t, "the refused report to be given up", func() {
		publishWakeReport(lifetime, clocktest.New(time.Unix(0, 0)), client, logging.NewWithWriter("test", logs),
			wakeReport{Kind: wakeKindAgent, Session: "session-denied"})
	})
	elapsed := time.Since(started)
	output := logs.String()
	// A wall-time verdict, kept on the machine's clock on purpose.
	if strings.Contains(output, "retrying until the bus takes it") || elapsed > wakeReportAttempt+3*time.Second {
		t.Fatalf("the refused report was retried, or ended after %s, want one attempt within %s:\n%s",
			elapsed.Round(time.Millisecond), wakeReportAttempt+3*time.Second, output)
	}
	refused := wakeLogged(t, logs, "legion wake report not published")
	if errText, _ := refused["error"].(string); !strings.Contains(errText, `bus: NATS denied the publish to "`+bus.LegionWakeTopic) {
		t.Fatalf("the refused report's log names no refusal:\n%s", output)
	}
	if refused["attempts"] != float64(1) {
		t.Fatalf("the refused report was given up after %v attempts, want 1:\n%s", refused["attempts"], output)
	}
}

// One report retries for up to wakeReportBudget, and during a bus outage one is raised per role
// send with no holder and per message nothing can place. So the reports run under the
// listener's own lifetime, which the shutdown ends, and no more than wakeReportsInFlight run at
// once: without both, an outage piles up a goroutine and a report per such request for minutes,
// and the shutdown leaves every one of them running.
func TestWakeReportsEndWithTheListenerAndAreCappedInFlight(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	// The client's own timers are held to the give-up (bus.WithClock(heldToTheGiveUp(t))), so its
	// start ends when the server answers it. The close that follows is the outage the row needs.
	client, err := bus.ConnectOwningStream([]string{url}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t), bus.WithClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the bus: %v", err)
	}
	// A closed connection is the outage: every publish from here fails and every report retries.
	client.Close()
	lifetime, stopListener := context.WithCancel(context.Background())
	t.Cleanup(stopListener)
	reporter := newWakeReporter(lifetime, client)
	// The reports' clock never moves, so each one, its first attempt failed, waits for a second
	// that never comes: every one is still retrying when the listener stops, however long the
	// raising took.
	start := time.Unix(0, 0)
	reportClock := clocktest.New(start)
	reporter.clock = reportClock
	logs := &lockedBuffer{}
	logger := logging.NewWithWriter("test", logs)

	for i := range wakeReportsInFlight {
		reportAgentWake(reporter, logger, fmt.Sprintf("session-%d", i))
	}
	if got := len(reporter.slots); got != wakeReportsInFlight {
		t.Fatalf("%d reports are in flight after %d were raised, want every slot taken", got, wakeReportsInFlight)
	}
	reportAgentWake(reporter, logger, "one-too-many")
	if got := len(reporter.slots); got != wakeReportsInFlight {
		t.Fatalf("a report past the cap left %d in flight, want it dropped at %d", got, wakeReportsInFlight)
	}
	if dropped := logs.Lines("legion wake report dropped: too many are already retrying"); !strings.Contains(dropped, `"session":"one-too-many"`) {
		t.Fatalf("the report past the cap was not dropped by name; the drops logged:\n%s", dropped)
	}
	reportClock.AwaitArmedCountAt(t, "every report in flight to wait for its second attempt", start.Add(wakeReportRetry), wakeReportsInFlight)

	// The listener stops: every report still retrying ends with it, rather than holding its
	// goroutine for the rest of its budget.
	stopListener()
	awaitNoWakeInFlight(t, reporter)
}

// Security[untrusted-input]: the listener's own wake subject is refused to every caller of the
// publish route. A Legion daemon acts on what it reads there — it wakes the pod a role token or
// a session names, and holds its whole release gate open on a `listener_ready` report — and a
// caller of this route chooses every field of the envelope and the payload, source "envoy"
// included, so a session that could publish here could wake pods at will and keep that gate open
// with a report dated in the future.
func TestThePublishRouteRefusesTheLegionWakeTopic(t *testing.T) {
	t.Parallel()
	recorder, _ := publishThrough(&listenerDeps{}, `{"topic":"`+bus.LegionWakeTopic+`","message":"listener_ready","source":"envoy"}`)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("publishing %s answered %d; want it refused with 400, body %s", bus.LegionWakeTopic, recorder.Code, recorder.Body)
	}
	if !strings.Contains(recorder.Body.String(), "the listener alone reports a Legion pod wake") {
		t.Fatalf("the refusal = %s, want it to say the listener alone reports a wake", recorder.Body)
	}
}
