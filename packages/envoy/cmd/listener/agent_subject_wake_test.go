package main

// Check l1 of dispatch://INFRA-3589: a message on the agent subject of a session is the session's
// own consumer's alone. The listener delivers it never, tries it again never and gives it up
// never. For a session with no record it waits once and then stores one wake report.
//
// The rows name each log line, metric label and state by its text. No row reads a clock. The wait
// a listener takes is read from its own record of it, the delay its NAK asks the server for, read
// off the consumer's ack subject (ackWatch). What a listener did in which order is read from the
// order of its answers to the server, of the reports the stream stores and of the lines it
// writes. That something does not happen is read from the state that would make it happen, or from
// a later action's effect (a marker), never from a quiet span.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/cmdtest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

const (
	// aloneProcessWindow is the agent wait every listener process of these rigs takes
	// (ENVOY_UNPLACEABLE_RETRY_WINDOW), aloneRig's two and check l24's (replayRig): an hour, longer
	// than any run of a test, so the server delivers no message that waits again on its own while
	// the test runs. A row reads the wait from the listener's own record of it, the delay its NAK
	// asks for (processRig.requireWaited), and then asks the server for the next delivery itself
	// (ackWatch.redeliverNow). So the row orders what happens during the wait, which a wait the
	// server timed would leave to the machine's speed: row e registers its session again before it
	// asks. It is also the wait for the stream's acknowledgement of a stored publish that the rigs'
	// binary is built with (publishAckWaitBuild, aloneListenerBinary). An hour is past every guard
	// that runs these rows, today envoy-go-race's 30-minute -timeout for cmd/listener
	// (.github/workflows/ci-job-envoy-go-race.yaml), to which envoy-go's legs leave the package's
	// untagged tests; a guard raised to reach the value moves the value.
	aloneProcessWindow = time.Hour
	// aloneProcessAckWait is the ack wait of the durable every listener process of these rigs
	// creates (consumerAckWaitBuild, aloneListenerBinary): longer than the agent wait
	// (aloneProcessWindow), so no delivery the server makes again after an ack wait ends a wait
	// before the row moves it. Twice aloneProcessWindow, it is past every guard that value is past,
	// today envoy-go-race's 30-minute -timeout for cmd/listener, and moves with it.
	aloneProcessAckWait = 2 * aloneProcessWindow
	// processStoreRequestWait is the JetStream request wait for the spent-proof bucket, session
	// registry, known-session store, interest and role claim registry and Legion agent registry store,
	// and each bound main.go's storeRequestWaitBuild says takes it through storeRequestWaitOr, in the
	// listener binaries these rigs start (storeRequestWaitBuild, aloneListenerBinary and
	// send_state_test.go's secondListenerBinary), so no store call a row needs answered ends at 10 s;
	// it is also the alone rigs' route budget (sendRequestBudgetBuild, aloneListenerBinary). It is
	// past every guard that runs these rows, today envoy-go-race's 30-minute -timeout for cmd/listener
	// (.github/workflows/ci-job-envoy-go-race.yaml); a guard raised to reach the value moves it.
	processStoreRequestWait = 2 * time.Hour
	// aloneWindow is the agent wait of the rows that run the listener's delivery handler in this
	// process (startAloneDelivery's cfg.unplaceableRetryWindow): a NAK delay the server times, short,
	// since no row reads how long a redelivery took, only the delay the handler asked for.
	aloneWindow = 20 * time.Millisecond
	// aloneMachineA and aloneMachineB are the two listeners' machine ids.
	aloneMachineA = "alone-a"
	aloneMachineB = "alone-b"
	// aloneNoListener is a machine id no listener of the rig runs as, for a record written
	// straight into the session bucket that no listener must act on as its own.
	aloneNoListener = "alone-absent"
)

// aloneEventLines are the lines a listener writes for a message on an agent subject: its delivery
// handler's "listener received" for each delivery it takes, and the INFO of the wake it reported.
// A row requires every line that names its message's event to be one of them
// (requireEventLines), so any other line about the message, such as a retry, a give-up or a
// failure, fails the row. Each row shows the wake line present where it expects one.
var aloneEventLines = []string{"listener received", "listener agent wake reported"}

// aloneWakeNotStored is the WARN a listener writes when the stream has stored no wake report of a
// message by the message's last delivery.
const aloneWakeNotStored = "listener agent wake not stored"

// eventLines is the msg name of each JSON line in logs that names the event eventID, in the order
// the lines were written.
func eventLines(logs, eventID string) []string {
	var names []string
	for line := range strings.SplitSeq(logs, "\n") {
		var record map[string]any
		if json.Unmarshal([]byte(line), &record) != nil || record["event_id"] != eventID {
			continue
		}
		if name, ok := record["msg"].(string); ok {
			names = append(names, name)
		}
	}
	return names
}

// eventLineNames is the sorted set of the msg names of the JSON lines in logs that name the event
// eventID.
func eventLineNames(logs, eventID string) []string {
	names := map[string]bool{}
	for _, name := range eventLines(logs, eventID) {
		names[name] = true
	}
	return slices.Sorted(maps.Keys(names))
}

// requireEventLines fails the test when logs, which what wrote, hold a line that names the event
// eventID and whose msg is none of allowed.
func requireEventLines(t *testing.T, what, logs, eventID string, allowed ...string) {
	t.Helper()
	for _, name := range eventLineNames(logs, eventID) {
		if !slices.Contains(allowed, name) {
			t.Errorf("%s logged %q for event %s, want only lines among %q", what, name, eventID, allowed)
		}
	}
}

// requireWakeAfterOneWait fails the test unless listener's lines for item's event, among
// aloneEventLines, are its handler taking the message twice and then the wake it reported: the
// first delivery waited and reported nothing, and the second, the one after the wait, reported the
// wake. No other delivery can come: the listener's durable waits aloneProcessAckWait, past every
// guard that runs the rows, before the server delivers a message again. A listener writes its
// lines down one pipe in the order it wrote them, so their order in its output is the listener's
// own record of the order. The caller reads it once the output holds every line the listener wrote
// for item (aloneRig.awaitOutput).
func requireWakeAfterOneWait(t *testing.T, listener *aloneListener, item contracts.Envelope) {
	t.Helper()
	want := []string{"listener received", "listener received", "listener agent wake reported"}
	var got []string
	for _, line := range eventLines(listener.Output.String(), item.EventID) {
		if slices.Contains(aloneEventLines, line) {
			got = append(got, line)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("listener %s wrote %q for event %s, want %q: the first delivery waits, and the next one reports the wake", listener.name, got, item.EventID, want)
	}
}

// aloneWake is one agent wake report the stream stored: the session it names and its stream
// sequence.
type aloneWake struct {
	session string
	seq     uint64
}

// requireWakes fails the test unless wakes, the reports the stream holds for one session, are
// exactly want reports.
func requireWakes(t *testing.T, wakes []aloneWake, want int) {
	t.Helper()
	if len(wakes) != want {
		t.Errorf("the stream holds %d wake reports for the session (%+v), want %d", len(wakes), wakes, want)
	}
}

// ackRecord is one answer a consumer's subscriber sent the server for one delivery, as the
// delivery's ack subject carried it: the subject's tokens name the consumer, the message's stream
// sequence and its delivery count, and the body is the answer (+ACK, -NAK, +TERM, +WPI). A NAK may
// ask the server to wait before it delivers the message again; delay is that wait as the server
// reads it (natsserver.ConsumerNakOptions, or a duration), and zero for a NAK that names none the
// server can read, which it takes as a NAK with no wait.
type ackRecord struct {
	subject   string
	consumer  string
	seq       uint64
	delivered uint64
	answer    string
	delay     time.Duration
}

func (a ackRecord) String() string {
	return fmt.Sprintf("%s (delay %s) to delivery %d of stream sequence %d on %s", a.answer, a.delay, a.delivered, a.seq, a.consumer)
}

// waited reports whether the answer is a NAK asking the server to wait delay before it delivers
// the message again: the answerer's own record of the wait it takes.
func (a ackRecord) waited(delay time.Duration) bool {
	return a.answer == string(natsserver.AckNak) && a.delay == delay
}

// acknowledged reports whether the answer is an acknowledgement (+ACK), after which the server
// delivers the message to that consumer no more.
func (a ackRecord) acknowledged() bool {
	return a.answer == string(natsserver.AckAck)
}

// readAck reads msg, a publish to a consumer's ack subject, as the answer it is.
func readAck(msg *natsgo.Msg) (ackRecord, bool) {
	// The ack subject is the reply subject of the delivery it answers, which nats.go's Metadata
	// reads in either of the server's forms; it reads a reply only of a message bound to a
	// subscription, which the answer is as this subscription received it.
	meta, err := (&natsgo.Msg{Reply: msg.Subject, Sub: msg.Sub}).Metadata()
	if err != nil {
		return ackRecord{}, false
	}
	record := ackRecord{subject: msg.Subject, consumer: meta.Consumer, seq: meta.Sequence.Stream, delivered: meta.NumDelivered, answer: string(natsserver.AckAck)}
	body := bytes.TrimSpace(msg.Data)
	if len(body) > 0 {
		record.answer, _, _ = strings.Cut(string(body), " ")
	}
	if arg, nak := bytes.CutPrefix(body, natsserver.AckNak); nak {
		record.answer = string(natsserver.AckNak)
		if arg = bytes.TrimSpace(arg); len(arg) > 0 {
			if arg[0] == '{' {
				var options natsserver.ConsumerNakOptions
				if json.Unmarshal(arg, &options) == nil {
					record.delay = options.Delay
				}
			} else if delay, err := time.ParseDuration(string(arg)); err == nil {
				record.delay = delay
			}
		}
	}
	return record, true
}

// ackWatch reads, on a connection of the test's own, every answer the subscribers of a NATS
// server's JetStream consumers send it: an answer is a plain publish to the ack subject its
// delivery named, so a core subscription to $JS.ACK.> receives each one as the server does. It
// reads too the advisory the server publishes as it takes a NAK
// (natsserver.JSAdvisoryConsumerMsgNakPre), which it publishes while it applies that NAK.
type ackWatch struct {
	conn *natsgo.Conn

	mu      sync.Mutex
	answers []ackRecord
	taken   []natsserver.JSConsumerDeliveryNakAdvisory
}

// watchAcks starts an ackWatch on the NATS server at uri.
func watchAcks(t *testing.T, uri string) *ackWatch {
	t.Helper()
	w := &ackWatch{conn: testnats.Connect(t, uri)}
	t.Cleanup(w.conn.Close)
	if _, err := w.conn.Subscribe("$JS.ACK.>", func(msg *natsgo.Msg) {
		if record, ok := readAck(msg); ok {
			w.mu.Lock()
			w.answers = append(w.answers, record)
			w.mu.Unlock()
		}
	}); err != nil {
		t.Fatalf("read the consumers' answers: %v", err)
	}
	if _, err := w.conn.Subscribe(natsserver.JSAdvisoryConsumerMsgNakPre+".>", func(msg *natsgo.Msg) {
		var advisory natsserver.JSConsumerDeliveryNakAdvisory
		if json.Unmarshal(msg.Data, &advisory) == nil {
			w.mu.Lock()
			w.taken = append(w.taken, advisory)
			w.mu.Unlock()
		}
	}); err != nil {
		t.Fatalf("read the server's NAK advisories: %v", err)
	}
	if err := w.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the answer readers: %v", err)
	}
	return w
}

// of is every answer read so far to a delivery of the message at stream sequence seq on consumer,
// in the order they were read.
func (w *ackWatch) of(consumer string, seq uint64) []ackRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	var found []ackRecord
	for _, record := range w.answers {
		if record.consumer == consumer && record.seq == seq {
			found = append(found, record)
		}
	}
	return found
}

// answer waits for the first answer that settles delivery delivered of the message at stream
// sequence seq on consumer (any answer but a +WPI), and returns it.
func (w *ackWatch) answer(t *testing.T, consumer string, seq, delivered uint64) ackRecord {
	t.Helper()
	settles := func(record ackRecord) bool {
		return record.delivered == delivered && record.answer != string(natsserver.AckProgress)
	}
	read := testwait.Until(t, fmt.Sprintf("%s's answer to delivery %d of stream sequence %d", consumer, delivered, seq), func() ([]ackRecord, bool) {
		of := w.of(consumer, seq)
		return of, slices.ContainsFunc(of, settles)
	})
	return read[slices.IndexFunc(read, settles)]
}

// redeliverNow asks the server for the next delivery of the message first answered, at once: a NAK
// with no delay on the ack subject first was sent on, which ends the wait first asked for. It is
// sent once the server has taken first, as its NAK advisory says. The server publishes that
// advisory while it applies first, holding the lock it takes to apply the next answer to the same
// consumer, so this NAK is applied after first, never before it, where first's delay would stand.
func (w *ackWatch) redeliverNow(t *testing.T, first ackRecord) {
	t.Helper()
	testwait.Until(t, "the server to take "+first.String(), func() (int, bool) {
		w.mu.Lock()
		defer w.mu.Unlock()
		taken := 0
		for _, advisory := range w.taken {
			if advisory.Consumer == first.consumer && advisory.StreamSeq == first.seq && advisory.Deliveries == first.delivered {
				taken++
			}
		}
		return taken, taken > 0
	})
	if err := w.conn.Publish(first.subject, natsserver.AckNak); err != nil {
		t.Fatalf("ask for the next delivery of stream sequence %d on %s: %v", first.seq, first.consumer, err)
	}
	if err := w.conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the NAK of stream sequence %d on %s: %v", first.seq, first.consumer, err)
	}
}

// aloneListener is one listener process of a processRig, the name failures call it by, and its
// durable.
type aloneListener struct {
	*listenerProcess
	name    string
	durable string
}

// awaitInterest waits until listener's interest cache, which GET /v1/interests/ lists, holds a row
// for sessionID naming machineID, or holds no row for it when machineID is "". The durable's
// handler reads that cache to tell a session another listener's row names, whose message it
// acknowledges at once, from one it decides itself (agentSubjectNeedsDelivery).
func (l *aloneListener) awaitInterest(t *testing.T, sessionID, machineID string) {
	t.Helper()
	what := fmt.Sprintf("listener %s's interest cache to hold a row of %s naming %q", l.name, sessionID, machineID)
	if machineID == "" {
		what = fmt.Sprintf("listener %s's interest cache to hold no row of %s", l.name, sessionID)
	}
	testwait.Until(t, what, func() (string, bool) {
		status, body := callListener(t, l.port, http.MethodGet, "/v1/interests/", "")
		var rows []struct {
			SessionID string `json:"session_id"`
			MachineID string `json:"machine_id"`
		}
		if status != http.StatusOK || json.Unmarshal([]byte(body), &rows) != nil {
			return fmt.Sprintf("%d %s", status, body), false
		}
		for _, row := range rows {
			if row.SessionID == sessionID {
				return "a row naming " + row.MachineID, row.MachineID == machineID
			}
		}
		return "no row", machineID == ""
	})
}

// aloneException is one exception the rig read on an agent subject's lane: the lane, and the event
// its payload names.
type aloneException struct {
	lane    string
	eventID string
}

// exceptionEventID is the event a delivery exception published as data names (its payload's
// event_id), and "" for data that is none.
func exceptionEventID(data []byte) string {
	var exception contracts.Envelope
	var payload deliveryExceptionPayload
	if json.Unmarshal(data, &exception) != nil || json.Unmarshal([]byte(exception.Payload), &payload) != nil {
		return ""
	}
	return payload.EventID
}

// processRig is what a rig of listener processes built from this tree shares: a NATS server of
// its own (uri), a bus client of the test's own (publisher), a reader of every answer the
// listeners' durables' subscribers send the server (acks), a view of the session consumers the
// listeners relay (consumers), and a JetStream reader of every wake report the stream stores
// (readWakes).
type processRig struct {
	uri       string
	publisher *bus.Client
	acks      *ackWatch
	consumers *bus.SessionConsumers

	wakeMu sync.Mutex
	// wakeSeq is the stream sequence of the last message on bus.LegionWakeTopic the wake reader
	// read, and wakes the agent wake reports among those messages, in stream order.
	wakeSeq uint64
	wakes   []aloneWake
}

// readWakes starts the rig's wake reader: an ordered consumer, on the publisher's connection, of
// every message the stream stores on bus.LegionWakeTopic, from the stream's first.
func (r *processRig) readWakes(t *testing.T) {
	t.Helper()
	wakes, err := r.publisher.JS().Subscribe(bus.LegionWakeTopic, func(msg *natsgo.Msg) {
		meta, err := msg.Metadata()
		if err != nil {
			return
		}
		r.wakeMu.Lock()
		defer r.wakeMu.Unlock()
		r.wakeSeq = meta.Sequence.Stream
		var item contracts.Envelope
		var report wakeReport
		if json.Unmarshal(msg.Data, &item) != nil || json.Unmarshal([]byte(item.Payload), &report) != nil || report.Kind != wakeKindAgent {
			return
		}
		r.wakes = append(r.wakes, aloneWake{session: report.Session, seq: meta.Sequence.Stream})
	}, natsgo.OrderedConsumer(), natsgo.DeliverAll())
	if err != nil {
		t.Fatalf("read the wake reports the stream stores: %v", err)
	}
	t.Cleanup(func() { _ = wakes.Unsubscribe() })
	if err := r.publisher.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the wake reader: %v", err)
	}
}

// aloneListenerBinary is the listener binary of aloneRig and replayRig: this tree's, built with
// -ldflags "-X main.publishAckWaitBuild=<aloneProcessWindow>
// -X main.consumerAckWaitBuild=<aloneProcessAckWait>
// -X main.storeRequestWaitBuild=<processStoreRequestWait>
// -X main.sendRequestBudgetBuild=<processStoreRequestWait>". publishAckWaitBuild bounds a wake
// report attempt, and the main client's wait for the stream's acknowledgement of it, by an hour,
// longer than any run of a test, where a deployment's are bounded by wakeReportAttempt and the
// bus's own bound, and it is the floor of the Legion hand-off's window (legionHandoffWindow). A
// report the stream stored and acknowledged only after that bound would be sent back and stored
// again at the next delivery, so on a loaded machine a row would read two reports, or a NAK where
// it waits for the listener's acknowledgement of the delivery that reported the wake.
// consumerAckWaitBuild makes the ack wait of the listener's durable aloneProcessAckWait, where a
// deployment's is consumerAckWait, 60 s: a listener that held a delivery past 60 s would have the
// server deliver it again, and that delivery would end the agent wait before the row moved it, so
// row e would read a wake report stored before its session registered again. storeRequestWaitBuild
// sets the JetStream request wait of the listener's spent-proof bucket, session registry,
// known-session store, interest and role claim registry and Legion agent registry store, and each
// other bound main.go's storeRequestWaitBuild names, to processStoreRequestWait, so no bucket call
// during start or serving ends at 10 s. sendRequestBudgetBuild sets the routes' budget to the same
// value, and scales each bound the routes wrap with it (sendRequestBound), so no route ends a call
// a row needs answered at 3.5 s. Built so, no row's verdict depends on how soon an acknowledgement
// comes or how long a delivery's work takes. No row reads any of these build values.
func aloneListenerBinary(t *testing.T) string {
	t.Helper()
	return cmdtest.BuildCommand(t, cmdtest.Command{
		Name: "envoy-listener",
		Flags: []string{"-ldflags", "-X main.publishAckWaitBuild=" + aloneProcessWindow.String() +
			" -X main.consumerAckWaitBuild=" + aloneProcessAckWait.String() + " -X main.storeRequestWaitBuild=" + processStoreRequestWait.String() +
			" -X main.sendRequestBudgetBuild=" + processStoreRequestWait.String()},
	})
}

// startAloneListener starts the listener binary of the rigs (aloneListenerBinary) as machineID on
// the NATS server at uri, with the agent wait aloneProcessWindow (ENVOY_UNPLACEABLE_RETRY_WINDOW),
// which processRig.requireWaited reads back off its NAKs, and names it name for failures. The
// caller waits until it is healthy, and logs its output when the test fails.
func startAloneListener(t *testing.T, binary, uri, name, machineID string) *aloneListener {
	t.Helper()
	return &aloneListener{
		listenerProcess: startListenerProcess(t, binary, uri, machineID, "ENVOY_UNPLACEABLE_RETRY_WINDOW="+aloneProcessWindow.String()),
		name:            name,
		durable:         bus.ListenerDurable(machineID),
	}
}

// aloneRig is a processRig of two listener processes, A and B, with an agent wait of
// aloneProcessWindow, and a reader of every exception published on an agent subject's lane.
type aloneRig struct {
	processRig
	a, b *aloneListener

	mu         sync.Mutex
	exceptions []aloneException
}

func startAloneRig(t *testing.T) *aloneRig {
	t.Helper()
	_, uri := testnats.Start(t)
	binary := aloneListenerBinary(t)
	rig := &aloneRig{processRig: processRig{uri: uri, acks: watchAcks(t, uri), consumers: observeConsumers(t, uri)}}
	rig.a, rig.b = startAloneListener(t, binary, uri, "A", aloneMachineA), startAloneListener(t, binary, uri, "B", aloneMachineB)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("listener A's output:\n%s\nlistener B's output:\n%s", rig.a.Output.String(), rig.b.Output.String())
		}
	})
	rig.a.waitHealthy(t)
	rig.b.waitHealthy(t)
	// The rig's own client, as connectPublisher connects it, with its own timers and its bound on an
	// acknowledgement held to the give-up (heldToTheGiveUp): the exception markers it publishes
	// (publishExceptionMarker) are answered when the stream answers them, not at the bus's publish
	// bound on the machine's clock.
	publisher, err := bus.Connect([]string{uri}, bus.WithName("listener-test-publisher"), answeredRequests(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the publisher: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, publisher) })
	rig.publisher = publisher
	rig.readWakes(t)
	exceptions, err := rig.publisher.Conn.Subscribe(bus.ExceptionTopicPrefix+contracts.AgentTopicPrefix+">", func(msg *natsgo.Msg) {
		rig.mu.Lock()
		rig.exceptions = append(rig.exceptions, aloneException{lane: msg.Subject, eventID: exceptionEventID(msg.Data)})
		rig.mu.Unlock()
	})
	if err != nil {
		t.Fatalf("read the exceptions published on the agent subjects' lanes: %v", err)
	}
	t.Cleanup(func() { _ = exceptions.Unsubscribe() })
	if err := rig.publisher.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the exception reader: %v", err)
	}
	// The exception reader's control: an exception published on a session's agent subject lane
	// reaches it, so a row that reads none on its own lane reads the listeners' silence.
	control := listenerTestEnvelope(contracts.LegacyAgentSubject("ses_l1_exception_control"), "l1-exception-control")
	rig.publishExceptionMarker(t, control)
	return rig
}

// listeners is A and B.
func (r *aloneRig) listeners() []*aloneListener { return []*aloneListener{r.a, r.b} }

// store stores a Dispatch envelope on sessionID's agent subject, and returns it with its stream
// sequence.
func (r *processRig) store(t *testing.T, sessionID string) (contracts.Envelope, uint64) {
	t.Helper()
	item := newEnvelope("dispatch", contracts.LegacyAgentSubject(sessionID), "a comment for "+sessionID)
	data, err := json.Marshal(item)
	if err != nil {
		t.Fatalf("encode the message for %s: %v", sessionID, err)
	}
	ack, err := r.publisher.JS().Publish(item.Topic, data)
	if err != nil {
		t.Fatalf("store the message for %s: %v", sessionID, err)
	}
	return item, ack.Sequence
}

// storedWakes is every agent wake report the stream holds for sessionID. It reads the stream
// sequence of the stream's last message on bus.LegionWakeTopic and waits until the rig's wake
// reader, which reads the stream in order, has read through it. A listener stores a wake report
// before it answers the delivery that reported it (reportNoRecordWake), so once the test has read
// a listener's answer, a report that answer's delivery stored is among these.
func (r *processRig) storedWakes(t *testing.T, sessionID string) []aloneWake {
	t.Helper()
	var last uint64
	switch msg, err := r.publisher.JS().GetLastMsg(bus.Stream, bus.LegionWakeTopic); {
	case err == nil:
		last = msg.Sequence
	case !errors.Is(err, natsgo.ErrMsgNotFound):
		t.Fatalf("read the stream's last message on %s: %v", bus.LegionWakeTopic, err)
	}
	testwait.Until(t, fmt.Sprintf("the wake reader to read the stream through sequence %d", last), func() (uint64, bool) {
		r.wakeMu.Lock()
		defer r.wakeMu.Unlock()
		return r.wakeSeq, r.wakeSeq >= last
	})
	r.wakeMu.Lock()
	defer r.wakeMu.Unlock()
	var found []aloneWake
	for _, wake := range r.wakes {
		if wake.session == sessionID {
			found = append(found, wake)
		}
	}
	return found
}

// requireWaited waits for listener's answer to the first delivery of the message at stream
// sequence seq, and fails the test unless the listener sent the message back for its agent wait:
// a NAK whose delay is aloneProcessWindow, the listener's own record of the wait it takes. It
// returns that answer, for ackWatch.redeliverNow.
func (r *processRig) requireWaited(t *testing.T, listener *aloneListener, seq uint64) ackRecord {
	t.Helper()
	first := r.acks.answer(t, listener.durable, seq, 1)
	if !first.waited(aloneProcessWindow) {
		t.Fatalf("listener %s sent %s, want a NAK asking the server to wait the agent wait, %s", listener.name, first, aloneProcessWindow)
	}
	return first
}

// requireAcknowledged waits for listener's answer to delivery delivered of the message at stream
// sequence seq, and fails the test unless the listener acknowledged the message: the server then
// delivers it to the listener's durable no more.
func (r *processRig) requireAcknowledged(t *testing.T, listener *aloneListener, seq, delivered uint64) {
	t.Helper()
	if answer := r.acks.answer(t, listener.durable, seq, delivered); !answer.acknowledged() {
		t.Fatalf("listener %s sent %s, want an acknowledgement", listener.name, answer)
	}
}

// noneThroughMarkerOnceAcked proves that standIn, the stand-in of sessionID's plugin, receives no
// further frame of the messages stored on the session's agent subject through stream sequence
// seq. It first waits until the session's own consumer holds nothing for an acknowledgement, with
// every message through seq acknowledged (awaitAcked), and only then publishes a marker on that
// subject and requires the marker as standIn's next frame (noneThroughPublishedMarker). A copy
// the listener sends late, on a timer, would reach standIn after the marker's frame: the
// consumer's redelivery of a frame its ack wait ended (bus.SessionConsumerAckWait), and the
// relay's send again from the ack floor after its receipt wait, its pause, its retry or a nak's
// delay (relayReceiptWait, relayPauseFirst, relayRetryFirst, relayNakDelay). Neither sends a
// message the consumer holds acknowledged, and a copy the relay sent before then reaches standIn
// ahead of the marker's frame: it sends one session's frames in the order it reads them.
func (r *processRig) noneThroughMarkerOnceAcked(t *testing.T, standIn *sessionStandIn, sessionID string, seq uint64, summary string) relayedFrame {
	t.Helper()
	awaitAcked(t, r.consumers, sessionID, seq)
	return standIn.noneThroughPublishedMarker(t, r.publisher, contracts.LegacyAgentSubject(sessionID), summary)
}

// awaitOutput waits until each listener's output holds every line the listener wrote before this
// call (aloneListener.awaitOutput).
func (r *aloneRig) awaitOutput(t *testing.T) {
	t.Helper()
	for _, listener := range r.listeners() {
		listener.awaitOutput(t)
	}
}

// awaitOutput waits until the listener's output holds every line it wrote before this call. It
// sends the listener a registration naming a serving port, which the route logs ("listener
// subscribe") and then refuses before it stores anything, and waits for that line. A listener
// writes its whole output down one pipe in order, so once that line is in, every line it wrote
// before the request is too. A row calls it once it has read the listener's last answer to the
// row's message, which the listener sends after every line it writes for that message.
func (l *aloneListener) awaitOutput(t *testing.T) {
	t.Helper()
	marker := "ses_output_" + id.New()
	if status, body := callListener(t, l.port, http.MethodPost, "/v1/interests/subscribe", `{"session_id":"`+marker+`","port":1}`); status != http.StatusBadRequest {
		t.Fatalf("listener %s answered a registration naming a serving port %d %s, want its 400", l.name, status, body)
	}
	testwait.Until(t, "listener "+l.name+"'s line for the registration of "+marker, func() (int, bool) {
		lines := countRecords(l.listenerProcess, "listener subscribe", func(record map[string]any) bool {
			return record["session_id"] == marker
		})
		return lines, lines > 0
	})
}

// publishExceptionMarker publishes an exception of marker on marker's agent subject lane through
// the rig's publisher and waits for the rig's exception reader to read it. The reader is a
// subscription of the publisher's own connection, so it reads the marker after every exception the
// server routed to it before the marker's publish.
func (r *aloneRig) publishExceptionMarker(t *testing.T, marker contracts.Envelope) {
	t.Helper()
	if err := publishDeliveryException(r.publisher, marker, "delivery_failed", ""); err != nil {
		t.Fatalf("publish an exception of %s on %s's lane: %v", marker.EventID, marker.Topic, err)
	}
	lane := bus.ExceptionTopicPrefix + marker.Topic
	testwait.Until(t, "the exception reader to read the exception of "+marker.EventID+" published on "+lane, func() (int, bool) {
		r.mu.Lock()
		defer r.mu.Unlock()
		read := len(r.exceptions)
		return read, slices.Contains(r.exceptions, aloneException{lane: lane, eventID: marker.EventID})
	})
}

// requireQuiet fails the test when either listener wrote a line that names item's event and is
// none of aloneEventLines and also, or when an exception was published on item's agent subject
// lane. A row calls it once awaitOutput has returned, so the output holds every line. The lane is
// read through a marker: an exception the test publishes there once it has read each listener's
// last answer to item. A listener publishes an exception about a delivery before it answers that
// delivery, on the one connection it answers on, so the server routes that exception to the
// reader before it takes the answer, and so before the test's marker.
func (r *aloneRig) requireQuiet(t *testing.T, item contracts.Envelope, also ...string) {
	t.Helper()
	allowed := slices.Concat(aloneEventLines, also)
	for _, listener := range r.listeners() {
		requireEventLines(t, "listener "+listener.name, listener.Output.String(), item.EventID, allowed...)
	}
	marker := listenerTestEnvelope(item.Topic, "l1-exception-marker-"+id.New())
	r.publishExceptionMarker(t, marker)
	lane := bus.ExceptionTopicPrefix + item.Topic
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, exception := range r.exceptions {
		if exception.lane == lane && exception.eventID != marker.EventID {
			t.Errorf("an exception of event %q was published on %s, want none", exception.eventID, lane)
		}
	}
}

// aloneLines counts the JSON lines named name that listener wrote for sessionID, and for the event
// eventID unless it is empty.
func aloneLines(listener *listenerProcess, name, sessionID, eventID string) int {
	return countRecords(listener, name, func(record map[string]any) bool {
		return record["session_id"] == sessionID && (eventID == "" || record["event_id"] == eventID)
	})
}

// aloneReceived counts the deliveries of the event eventID that reached listener's delivery
// handler, which writes one "listener received" line for each.
func aloneReceived(listener *listenerProcess, eventID string) int {
	return countRecords(listener, "listener received", func(record map[string]any) bool {
		return record["event_id"] == eventID
	})
}

// requireOneWakeLine fails the test unless listener wrote exactly one INFO line that it reported
// item's wake, naming the event, the session and the topic.
func requireOneWakeLine(t *testing.T, listener *aloneListener, item contracts.Envelope, sessionID string) {
	t.Helper()
	got := countRecords(listener.listenerProcess, "listener agent wake reported", func(record map[string]any) bool {
		return record["level"] == "INFO" && record["session_id"] == sessionID && record["event_id"] == item.EventID && record["topic"] == item.Topic
	})
	if got != 1 {
		t.Errorf("listener %s wrote %d INFO lines that it reported the wake of %s for event %s on %s, want one", listener.name, got, sessionID, item.EventID, item.Topic)
	}
}

// stopCleanly ends sessionID as its plugin does when it stops, DELETE /v1/sessions/<id> through
// listener, and waits until neither listener lists the session.
func (r *aloneRig) stopCleanly(t *testing.T, listener *aloneListener, sessionID string) {
	t.Helper()
	if status, answer := callListener(t, listener.port, http.MethodDelete, "/v1/sessions/"+sessionID, ""); status != http.StatusOK {
		t.Fatalf("stop %s: status %d: %s", sessionID, status, answer)
	}
	r.awaitUnlisted(t, sessionID)
}

// awaitUnlisted waits until neither listener's GET /v1/sessions lists sessionID.
func (r *aloneRig) awaitUnlisted(t *testing.T, sessionID string) {
	t.Helper()
	for _, listener := range r.listeners() {
		testwait.Until(t, fmt.Sprintf("listener %s to list %s no more", listener.name, sessionID), func() (string, bool) {
			status, body := callListener(t, listener.port, http.MethodGet, "/v1/sessions", "")
			return fmt.Sprintf("%d %s", status, body), status == http.StatusOK && !strings.Contains(body, `"`+sessionID+`"`)
		})
	}
}

// putRecord writes entry as sessionID's record straight into the session bucket, as another
// writer's record arrives, so its registration time is the one the test chose.
func putRecord(t *testing.T, client *bus.Client, sessionID string, entry session.SessionEntry) {
	t.Helper()
	value, err := json.Marshal(entry)
	if err != nil {
		t.Fatalf("encode the record of %s: %v", sessionID, err)
	}
	bucket, err := client.JS().KeyValue(bus.SessionBucket)
	if err != nil {
		t.Fatalf("open the session bucket: %v", err)
	}
	if _, err := bucket.Put(sessionID, value); err != nil {
		t.Fatalf("store the record of %s: %v", sessionID, err)
	}
}

// aloneDeliveries is what a delivery rig's handler saw: the delivery count of each delivery it
// took, in order, and the stream sequence of the last.
type aloneDeliveries struct {
	mu    sync.Mutex
	count []uint64
	seq   uint64
}

func (d *aloneDeliveries) add(meta *natsgo.MsgMetadata) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.count = append(d.count, meta.NumDelivered)
	d.seq = meta.Sequence.Stream
}

func (d *aloneDeliveries) seen() ([]uint64, uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.count), d.seq
}

// awaitSeen waits, through the shared test wait, for the handler to have seen n deliveries.
func (d *aloneDeliveries) awaitSeen(t *testing.T, n int) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the handler to see %d deliveries", n), func() ([]uint64, bool) {
		count, _ := d.seen()
		return count, len(count) >= n
	})
}

// heldToTheGiveUp is a clock nothing moves before the shared give-up (testwait.GiveUpAt), for a
// clock of the test's own process whose bounds no verdict of the row reads: none of them ends a
// call the row needs answered, however slowly the machine runs. Once the give-up
// has come, a function on the real clock runs: it reads what is armed on the fake, a reading that
// moves nothing, first fails the test, naming the move and those deadlines, and only then moves
// the fake past every bound armed on it since it was made, on a goroutine of its own
// (clocktest.Fake.StartMove, which nobody joins), so a call that is never answered still ends
// there: a start whose server never answers ends at its hang guard (startGuardAtGiveUp), a route
// held open at its budget. The row has failed before anything moves, so nothing the move makes
// happen can turn into a pass: a row's own waits (testwait) give up at the same moment and read
// their condition once more, and a bound that the move fires must not be read as the answer the
// row waited for. The moment is read once, here, and a cleanup stops the function, so a row that
// ends before it is neither failed nor moved by it: the function runs under a lock it shares with
// the cleanup and does nothing once the cleanup has run, so it never calls t after the row has
// ended, and it fails the test with Errorf, since it runs off the test goroutine. A run that
// reaches no give-up never moves it, and under -timeout 0 there is no give-up to move it.
func heldToTheGiveUp(t testing.TB) *clocktest.Fake {
	fake := clocktest.New(time.Unix(0, 0))
	end, bounded := testwait.GiveUpAt(t)
	if !bounded {
		return fake
	}
	// The fake stands still until the move, so a bound armed on it is due its own length after the
	// fake's start: one no longer than the time left to the give-up falls inside span, and the move
	// goes to the latest deadline still armed when that is further, so a longer bound (an hour's
	// timer, a report's five-minute budget under a short -timeout) ends there too.
	left := end.Sub(testwait.Now())
	span := left + time.Minute
	// mu orders the function against the cleanup, and done is whether the cleanup has run.
	var mu sync.Mutex
	done := false
	move := time.AfterFunc(left, func() {
		mu.Lock()
		defer mu.Unlock()
		if done {
			return
		}
		armed := fake.Armed()
		past := "none is armed on it now"
		if len(armed) > 0 {
			past = fmt.Sprintf("the deadlines armed on it now: %v", armed)
		}
		t.Errorf("the test's give-up passed with a clock held to the give-up still held: heldToTheGiveUp moves that clock past every bound armed on it, so a call that waits on one, such as a start's hang guard, ends with that bound's error and not at the test binary's -timeout, and nothing the move makes happen is an answer this test waited for; %s", past)
		target := fake.Now().Add(span)
		if len(armed) > 0 && armed[len(armed)-1].After(target) {
			target = armed[len(armed)-1]
		}
		fake.StartMove("the move of a clock held to the give-up past every bound armed on it", target)
	})
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		done = true
		move.Stop()
	})
	return fake
}

// endUnansweredReads moves fake past the bound (deliverySessionReadTimeout) of reads of a
// session's record that do not answer, one read at a time, each once the read has armed its bound
// on fake. The handler reads on the subscription's goroutine, so each read is blocked on its bound
// while the test goroutine moves the fake. The fake is moved no further, so the one attempt of a
// wake report the handler makes after the last of those reads (storeAgentWake) never ends on it.
func endUnansweredReads(t *testing.T, fake *clocktest.Fake, reads int) {
	t.Helper()
	for read := 1; read <= reads; read++ {
		fake.AwaitArmedAt(t, fmt.Sprintf("the bound of unanswered record read %d of %d", read, reads), fake.Now().Add(deliverySessionReadTimeout))
		fake.Advance(deliverySessionReadTimeout)
	}
}

// startAloneDelivery runs one envelope for sessionID through the listener's own durable handler,
// built from harness's configuration, its clock among it, with the agent wait set to aloneWindow,
// over a durable of its own. A harness that carries no clock gets one held to the give-up
// (heldToTheGiveUp), so the handler's bounds on its read of the session's record and on its wake
// report's one attempt end at no moment before the give-up: a row reads the report the stream
// stored and the answer the handler sent however late the stream acknowledges the report (row k).
// A row that must cross one of those bounds sets its own clock on the harness first (the fake of
// row j and of unreadHandoffRig, which the row moves past each read that does not answer:
// endUnansweredReads).
// before sees each delivery first and reports whether the handler takes it: one it keeps back, it
// settles itself. after runs once the handler has settled a delivery. Both run on the
// subscription's goroutine, so a delivery before holds holds every later one.
func startAloneDelivery(t *testing.T, harness listenerDeliveryHarness, sessionID string, before func(*natsgo.Msg, *natsgo.MsgMetadata) bool, after func(*natsgo.MsgMetadata)) (unplaceableDeliveryRun, *aloneDeliveries) {
	t.Helper()
	cfg := harness.config
	cfg.unplaceableRetryWindow = aloneWindow
	if cfg.clock == nil {
		cfg.clock = heldToTheGiveUp(t)
	}
	handler := jetStreamDeliveryHandler(cfg)
	seen := &aloneDeliveries{}
	item := listenerTestEnvelope(contracts.LegacyAgentSubject(sessionID), "l1-"+sessionID)
	run := startEnvelopeDeliveryThrough(t, harness, func(msg *natsgo.Msg) {
		meta, err := msg.Metadata()
		if err != nil {
			t.Errorf("read the metadata of a delivery of %s: %v", sessionID, err)
			return
		}
		if before != nil && !before(msg, meta) {
			return
		}
		handler(msg)
		seen.add(meta)
		if after != nil {
			after(meta)
		}
	}, sessionID, item)
	return run, seen
}

// holdUntil is a before for startAloneDelivery that holds delivery delivered until released is
// closed, so the handler takes it only once the test has changed what it changes between two
// deliveries, whatever the NAK delay before it. A row that ended before it closed released lets the
// delivery go untaken.
func holdUntil(t *testing.T, delivered uint64, released <-chan struct{}) func(*natsgo.Msg, *natsgo.MsgMetadata) bool {
	return func(_ *natsgo.Msg, meta *natsgo.MsgMetadata) bool {
		if meta.NumDelivered != delivered {
			return true
		}
		select {
		case <-released:
			return true
		case <-t.Context().Done():
			return false
		}
	}
}

// requireNoException fails the test unless the next exception run's probe reads on its lane is a
// marker the test publishes there over the handler's own client, once the handler has settled its
// last delivery: an exception the handler published before that is read first, since one
// connection's messages arrive in the order it sent them.
func requireNoException(t *testing.T, run unplaceableDeliveryRun) {
	t.Helper()
	marker := listenerTestEnvelope(run.item.Topic, "l1-exception-marker-"+id.New())
	if err := publishDeliveryException(run.harness.client, marker, "delivery_failed", ""); err != nil {
		t.Fatalf("publish the marker exception on %s's lane: %v", marker.Topic, err)
	}
	message, err := run.exceptions.NextMsgWithContext(testwait.Context(t))
	if err != nil {
		t.Fatalf("read the marker exception on %s's lane: %v", marker.Topic, err)
	}
	if exceptionEventID(message.Data) != marker.EventID {
		t.Errorf("a delivery exception was published: %s", message.Data)
	}
}

// storedWakeCount is how many wake reports the stream on client's server holds.
func storedWakeCount(t *testing.T, client *bus.Client) int {
	t.Helper()
	info, err := client.JS().StreamInfo(bus.Stream, &natsgo.StreamInfoRequest{SubjectsFilter: bus.LegionWakeTopic})
	if err != nil {
		t.Fatalf("read the stream's count of %s: %v", bus.LegionWakeTopic, err)
	}
	return int(info.State.Subjects[bus.LegionWakeTopic])
}

// sessionReadDenied is the listener's grant with the session bucket's reads left out: the direct
// get and the message get a KV read of one key makes.
func sessionReadDenied() string {
	bucket := "KV_" + bus.SessionBucket
	return listenerGrant("$JS.API.DIRECT.GET."+bucket, "$JS.API.DIRECT.GET."+bucket+".>", "$JS.API.STREAM.MSG.GET."+bucket)
}

// lateAcknowledgementRig is a delivery harness on a NATS server of the test's own whose handler
// stores what it publishes (cfg.client) through a second client of the listener's user, one that
// reaches the server through a proxy, so the test can hold the stream's acknowledgement of a wake
// report the handler stores (lateAcknowledgement) while the handler's reads, its answers and the
// test's own reads go over the harness's connection. The second client's bus bound runs on a
// clock nothing moves, so the hold measures the handler's own bound on the report's one attempt
// (wakeReportAttempt) and nothing else. Both clients' JetStream requests wait to the shared
// give-up (answeredRequests), and each one's own timers, its start's hang guard
// (startGuardAtGiveUp) among them, are held to the give-up (bus.WithClock(heldToTheGiveUp(t))),
// as is the harness client's bound on an acknowledgement: no bucket call, read or publish the
// rows need answered, the run's control exception among them (startEnvelopeDeliveryThrough), ends
// at a bound of the bus's on the machine's clock. The proxy holds the server's replies and cuts
// nothing, so neither client needs to reconnect. It returns the harness, its client, the proxy and
// a reader of the consumers' answers.
func lateAcknowledgementRig(t *testing.T) (listenerDeliveryHarness, *bus.Client, *testnats.Proxy, *ackWatch) {
	t.Helper()
	_, uri := testnats.StartConfig(t, listenerGrant(), []string{"-js"}, false)
	uri = asListenerUser(t, uri)
	client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
	if err != nil {
		t.Fatalf("connect the listener's user: %v", err)
	}
	t.Cleanup(client.Close)
	proxy := testnats.StartProxy(t, uri)
	publisher, err := bus.ConnectOwningStream([]string{proxy.URL()}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
		bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(clocktest.New(time.Unix(0, 0))))
	if err != nil {
		t.Fatalf("connect the listener's publishing client through the proxy: %v", err)
	}
	t.Cleanup(publisher.Close)
	harness := newListenerDeliveryHarnessOn(t, client)
	harness.config.client = publisher
	return harness, client, proxy, watchAcks(t, uri)
}

// lateAcknowledgement is the stream's acknowledgement of a wake report coming late, as it does on
// a loaded machine: once the proxy holds the server's replies (testnats.Proxy.FreezeServerReplies)
// and the handler has published its report, it waits until the stream holds the report, then holds
// the acknowledgement for half as long again as the report's one attempt (wakeReportAttempt), the
// latency of a stand-in that answers late on purpose (testwait.Pause), and then lets the replies
// through. A row whose handler bounds that attempt on the wall clock ends it before the
// acknowledgement arrives, sends the message back and stores a second report at the next delivery.
func lateAcknowledgement(t *testing.T, client *bus.Client, proxy *testnats.Proxy) {
	t.Helper()
	testwait.Until(t, "the stream to hold the wake report whose acknowledgement the proxy holds", func() (int, bool) {
		stored := storedWakeCount(t, client)
		return stored, stored >= 1
	})
	testwait.Pause(wakeReportAttempt + wakeReportAttempt/2)
	proxy.Restore()
}

// TestAnAgentMessageIsTheSessionConsumersAlone is check l1. Each subtest is one row of it, and
// every row runs in parallel with the others.
//
// Rows a to f and i run on two listener processes A and B, built from this tree, on a NATS server
// of their own (aloneRig), each row on a session of its own. A message that waits is held there
// until the row asks for its next delivery, so the row reads the wait from the delay the listener
// asked for, reads that the first delivery reported no wake, and in row e registers the session
// again during the wait. Rows g and j change what the server lets the listener's user do between
// two deliveries of one message, and row h sends back each delivery but the last, so they run the
// listener's own durable handler in this process, where the test sees each delivery and holds the
// next one until the grant has changed: a process rig cannot say which delivery of a message a
// grant change came between. Row j's handler reads the session record on a clocktest.Fake, which
// the row moves past the read's bound once the read has armed it, and no further. In every
// in-process row the bound on the handler's wake report and the bound on the stream's
// acknowledgement of it run on a clock nothing moves past them before the give-up: heldToTheGiveUp;
// row j's fake, which the row moves only past each unanswered read's bound, before the report's
// attempt is armed; or row k's publisher's clocktest.Fake, which nothing moves at all. The process
// rigs' binary bounds them by an hour (aloneListenerBinary), so no row's count of reports turns on
// how soon an acknowledgement comes (row k). The in-process rows' clients and the process rigs'
// publisher hold their own timers to the give-up too (bus.WithClock(heldToTheGiveUp(t))), and the
// publisher its bound on an acknowledgement, so no bucket call, read or publish of the test's
// process that a row needs answered ends at a bound of the bus's. The routes and the delivery
// bounds of the listener processes run in those processes, where no clock of the test reaches them.
func TestAnAgentMessageIsTheSessionConsumersAlone(t *testing.T) {
	t.Parallel()
	rig := startAloneRig(t)

	// Rows a and b: the session registered through A, so A holds its interest row, and B's
	// cached row names A. A waits once and reports the wake; B acknowledges the message and
	// reports nothing. The session's consumer relays the message when it registers again.
	stopped := func(t *testing.T, sessionID string, stop func(t *testing.T)) {
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
		rig.b.awaitSessionMachine(t, sessionID, aloneMachineA)
		stop(t)
		rig.b.awaitInterest(t, sessionID, aloneMachineA)
		item, seq := rig.store(t, sessionID)

		rig.requireAcknowledged(t, rig.b, seq, 1)
		first := rig.requireWaited(t, rig.a, seq)
		requireWakes(t, rig.storedWakes(t, sessionID), 0)
		rig.acks.redeliverNow(t, first)
		rig.requireAcknowledged(t, rig.a, seq, 2)
		requireWakes(t, rig.storedWakes(t, sessionID), 1)
		rig.awaitOutput(t)
		requireOneWakeLine(t, rig.a, item, sessionID)
		requireWakeAfterOneWait(t, rig.a, item)
		if got := aloneLines(rig.b.listenerProcess, "listener agent wake reported", sessionID, ""); got != 0 {
			t.Errorf("listener B, whose row names A, reported the wake of %s %d times, want never", sessionID, got)
		}
		rig.requireQuiet(t, item)
		if t.Failed() {
			return
		}

		standIn := startSessionStandIn(t, rig.uri, sessionID, answerDone)
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-2"))
		requireFrames(t, standIn.receive(t, 1), item)
		rig.noneThroughMarkerOnceAcked(t, standIn, sessionID, seq, "a marker after "+item.EventID)
	}

	t.Run("a: a session that stopped cleanly wakes once after the wait", func(t *testing.T) {
		t.Parallel()
		sessionID := "ses_l1_a_" + id.New()
		stopped(t, sessionID, func(t *testing.T) { rig.stopCleanly(t, rig.a, sessionID) })
	})

	t.Run("b: a session whose record lapsed wakes once after the wait", func(t *testing.T) {
		t.Parallel()
		sessionID := "ses_l1_b_" + id.New()
		stopped(t, sessionID, func(t *testing.T) {
			bucket, err := rig.publisher.JS().KeyValue(bus.SessionBucket)
			if err != nil {
				t.Fatalf("open the session bucket: %v", err)
			}
			if err := bucket.Delete(sessionID); err != nil {
				t.Fatalf("delete the record of %s: %v", sessionID, err)
			}
			rig.awaitUnlisted(t, sessionID)
		})
	})

	// Rows c and d: no listener holds a row, so each listener waits once and reports one wake.
	unowned := func(t *testing.T, sessionID string) {
		item, seq := rig.store(t, sessionID)
		var firsts []ackRecord
		for _, listener := range rig.listeners() {
			firsts = append(firsts, rig.requireWaited(t, listener, seq))
		}
		requireWakes(t, rig.storedWakes(t, sessionID), 0)
		for _, first := range firsts {
			rig.acks.redeliverNow(t, first)
		}
		for _, listener := range rig.listeners() {
			rig.requireAcknowledged(t, listener, seq, 2)
		}
		requireWakes(t, rig.storedWakes(t, sessionID), 2)
		rig.awaitOutput(t)
		for _, listener := range rig.listeners() {
			requireOneWakeLine(t, listener, item, sessionID)
			requireWakeAfterOneWait(t, listener, item)
		}
		rig.requireQuiet(t, item)
	}

	t.Run("c: a session with no record and no row wakes once through each listener", func(t *testing.T) {
		t.Parallel()
		unowned(t, "ses_l1_c_"+id.New())
	})

	t.Run("d: a session whose record is past the gone horizon wakes as one with no record", func(t *testing.T) {
		t.Parallel()
		sessionID := "ses_l1_d_" + id.New()
		putRecord(t, rig.publisher, sessionID, session.SessionEntry{
			MachineID: aloneNoListener, SelfSubscribed: true, Delivery: session.DeliveryConsumer, Epoch: "e",
			UpdatedAt: time.Now().Add(-(session.GoneHorizon + 10*time.Minute)).UnixMilli(),
		})
		// Both listeners' caches apply the bucket's records in the bucket's order (kvwatch), so a
		// live record put after this one fences it: once both list the fence, both have applied
		// this record before the message, and the row reads the record's state, not its absence.
		fence := "ses_l1_d_fence_" + id.New()
		putRecord(t, rig.publisher, fence, session.SessionEntry{MachineID: aloneNoListener, UpdatedAt: time.Now().UnixMilli()})
		rig.a.awaitSessionMachine(t, fence, aloneNoListener)
		rig.b.awaitSessionMachine(t, fence, aloneNoListener)
		unowned(t, sessionID)
	})

	// Row e: the session stops and deregisters, so neither listener holds its record or a row,
	// and each listener sends the message's first delivery back for the wait. The session
	// registers again during the wait: the row asks for the next deliveries only once both
	// listeners hold the new record, so each reads it and acknowledges the message, and the
	// session's consumer relays the message.
	t.Run("e: a session that registers again during the wait raises no wake", func(t *testing.T) {
		t.Parallel()
		sessionID := "ses_l1_e_" + id.New()
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
		rig.b.awaitSessionMachine(t, sessionID, aloneMachineA)
		rig.stopCleanly(t, rig.a, sessionID)
		postListener(t, rig.a.port, "/v1/interests/unsubscribe", `{"session_id":"`+sessionID+`","topics":[]}`)
		for _, listener := range rig.listeners() {
			listener.awaitInterest(t, sessionID, "")
		}
		item, seq := rig.store(t, sessionID)
		var firsts []ackRecord
		for _, listener := range rig.listeners() {
			firsts = append(firsts, rig.requireWaited(t, listener, seq))
		}

		standIn := startSessionStandIn(t, rig.uri, sessionID, answerDone)
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-2"))
		for _, listener := range rig.listeners() {
			listener.awaitSessionMachine(t, sessionID, aloneMachineA)
		}
		for _, first := range firsts {
			rig.acks.redeliverNow(t, first)
		}
		for _, listener := range rig.listeners() {
			rig.requireAcknowledged(t, listener, seq, 2)
		}
		requireFrames(t, standIn.receive(t, 1), item)
		requireWakes(t, rig.storedWakes(t, sessionID), 0)
		rig.awaitOutput(t)
		rig.requireQuiet(t, item)
		rig.noneThroughMarkerOnceAcked(t, standIn, sessionID, seq, "a marker after "+item.EventID)
	})

	// Row f: each session has a record, so each listener acknowledges each message at its first
	// delivery, with no wait, and reports no wake.
	t.Run("f: a live session, an unresponsive one and one whose consumer starts later raise no wake", func(t *testing.T) {
		t.Parallel()
		live := "ses_l1_f_live_" + id.New()
		unresponsive := "ses_l1_f_unresponsive_" + id.New()
		later := "ses_l1_f_later_" + id.New()
		standIn := startSessionStandIn(t, rig.uri, live, answerDone)
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(live, "epoch-1"))
		rig.b.awaitSessionMachine(t, live, aloneMachineA)
		putRecord(t, rig.publisher, unresponsive, session.SessionEntry{
			MachineID: aloneNoListener, SelfSubscribed: true, Delivery: session.DeliveryConsumer, Epoch: "e",
			UpdatedAt: time.Now().Add(-(session.LiveWindow + 5*time.Minute)).UnixMilli(),
		})
		putRecord(t, rig.publisher, later, session.SessionEntry{
			MachineID: aloneNoListener, SelfSubscribed: true, Delivery: session.DeliveryConsumer, Epoch: "e",
			UpdatedAt: time.Now().UnixMilli(), ConsumerStart: math.MaxUint32,
		})
		// Both listeners' caches apply the bucket's records in the bucket's order (kvwatch), so once
		// both list later, put last, both have applied all three records before the messages.
		rig.a.awaitSessionMachine(t, later, aloneNoListener)
		rig.b.awaitSessionMachine(t, later, aloneNoListener)

		rows := []struct {
			sessionID string
			item      contracts.Envelope
			seq       uint64
		}{{sessionID: live}, {sessionID: unresponsive}, {sessionID: later}}
		for i := range rows {
			rows[i].item, rows[i].seq = rig.store(t, rows[i].sessionID)
		}
		for _, row := range rows {
			for _, listener := range rig.listeners() {
				rig.requireAcknowledged(t, listener, row.seq, 1)
			}
		}
		requireFrames(t, standIn.receive(t, 1), rows[0].item)
		rig.awaitOutput(t)
		for _, row := range rows {
			requireWakes(t, rig.storedWakes(t, row.sessionID), 0)
			rig.requireQuiet(t, row.item)
		}
		rig.noneThroughMarkerOnceAcked(t, standIn, live, rows[0].seq, "a marker after "+rows[0].item.EventID)
	})

	// Row i: the send route reports the wake at once, off its answer, and logs that it published
	// it; A's durable waits once and reports one more, which A logs as its delivery's wake.
	t.Run("i: a send to a stopped session wakes it from the route and once more after the wait", func(t *testing.T) {
		t.Parallel()
		sessionID := "ses_l1_i_" + id.New()
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-1"))
		rig.b.awaitSessionMachine(t, sessionID, aloneMachineA)
		rig.stopCleanly(t, rig.a, sessionID)
		rig.b.awaitInterest(t, sessionID, aloneMachineA)

		status, body := callListener(t, rig.a.port, http.MethodPost, "/v1/messages/send",
			`{"target_session":"`+sessionID+`","message":"a message while the session is stopped"}`)
		var answer struct {
			EventID string `json:"event_id"`
			State   string `json:"state"`
		}
		if status != http.StatusOK || json.Unmarshal([]byte(body), &answer) != nil || answer.State != "stopped" {
			t.Fatalf("the send to the stopped %s answered %d %s, want 200 with state stopped", sessionID, status, body)
		}
		subject := contracts.LegacyAgentSubject(sessionID)
		storedMsg, err := rig.publisher.JS().GetLastMsg(bus.Stream, subject)
		if err != nil {
			t.Fatalf("read the stored copy on %s: %v", subject, err)
		}
		var item contracts.Envelope
		if err := json.Unmarshal(storedMsg.Data, &item); err != nil || item.EventID != answer.EventID {
			t.Fatalf("the stream holds %s on %s, want the sent event %s", storedMsg.Data, subject, answer.EventID)
		}
		seq := storedMsg.Sequence
		routeReports := func() int {
			return countRecords(rig.a.listenerProcess, "legion wake report published", func(record map[string]any) bool {
				return record["kind"] == wakeKindAgent && record["session"] == sessionID
			})
		}
		// The route writes its line once the stream has stored its report.
		testwait.Until(t, "the send route's line that it published the wake report of "+sessionID, func() (int, bool) {
			reports := routeReports()
			return reports, reports > 0
		})

		rig.requireAcknowledged(t, rig.b, seq, 1)
		first := rig.requireWaited(t, rig.a, seq)
		requireWakes(t, rig.storedWakes(t, sessionID), 1)
		rig.acks.redeliverNow(t, first)
		rig.requireAcknowledged(t, rig.a, seq, 2)
		requireWakes(t, rig.storedWakes(t, sessionID), 2)
		rig.awaitOutput(t)
		if got := routeReports(); got != 1 {
			t.Errorf("the send route reported the wake of %s %d times, want once", sessionID, got)
		}
		requireOneWakeLine(t, rig.a, item, sessionID)
		requireWakeAfterOneWait(t, rig.a, item)
		if got := aloneLines(rig.b.listenerProcess, "listener agent wake reported", sessionID, ""); got != 0 {
			t.Errorf("listener B, whose row names A, reported the wake of %s %d times, want never", sessionID, got)
		}
		// The send route's own line names the event it sent.
		rig.requireQuiet(t, item, "listener send")
		if t.Failed() {
			return
		}

		standIn := startSessionStandIn(t, rig.uri, sessionID, answerDone)
		postListener(t, rig.a.port, "/v1/interests/subscribe", consumerRegistration(sessionID, "epoch-2"))
		requireFrames(t, standIn.receive(t, 1), item)
		rig.noneThroughMarkerOnceAcked(t, standIn, sessionID, seq, "a marker after "+item.EventID)
	})

	// Row g: the first report is refused by the server, so the stream does not store it. The
	// message is sent back for the wait, and the delivery after it, which the row holds until the
	// grant takes the wake subject again, stores its report. The handler's bounds
	// (startAloneDelivery), its client's bound on an acknowledgement and the client's own timers
	// (bus.WithClock) are held to the give-up (heldToTheGiveUp): the refused report is answered at
	// the denial (bus.ErrPublishDenied), and the stored one once the stream acknowledges it, however
	// late.
	t.Run("g: a wake report the stream did not store is tried again after the wait", func(t *testing.T) {
		t.Parallel()
		server, uri := testnats.StartConfig(t, listenerGrant(bus.LegionWakeTopic), []string{"-js"}, false)
		uri = asListenerUser(t, uri)
		client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
			bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		if err != nil {
			t.Fatalf("connect the listener's user: %v", err)
		}
		t.Cleanup(client.Close)
		harness := newListenerDeliveryHarnessOn(t, client)
		acks := watchAcks(t, uri)
		sessionID := "ses_l1_g_" + id.New()
		refused, granted := make(chan struct{}), make(chan struct{})
		run, seen := startAloneDelivery(t, harness, sessionID, holdUntil(t, 3, granted), func(meta *natsgo.MsgMetadata) {
			if meta.NumDelivered == 2 {
				close(refused)
			}
		})

		testwait.Receive(t, "the handler to settle a second delivery, whose report the server refuses", refused)
		if got := storedWakeCount(t, client); got != 0 {
			t.Fatalf("the stream holds %d wake reports while the grant leaves the wake subject out, want none", got)
		}
		for delivered := uint64(1); delivered <= 2; delivered++ {
			if answer := acks.answer(t, run.consumer, run.seq, delivered); !answer.waited(aloneWindow) {
				t.Fatalf("the handler sent %s, want a NAK asking the server to wait the agent wait, %s", answer, aloneWindow)
			}
		}
		if err := server.Reload(t, listenerGrant()); err != nil {
			t.Fatalf("give the listener's user the wake subject: %v", err)
		}
		close(granted)
		if answer := acks.answer(t, run.consumer, run.seq, 3); !answer.acknowledged() {
			t.Fatalf("the handler sent %s, want an acknowledgement of the delivery whose report was stored", answer)
		}
		// The durable has acknowledged the message with nothing pending, so the server delivers it
		// no more.
		awaitDurableState(t, client, run.consumer, 0, run.seq)

		// The row's wrapper records a delivery once the handler has returned from it, so once it has
		// recorded the third, the log holds every line the handler wrote for the message.
		seen.awaitSeen(t, 3)
		if got := storedWakeCount(t, client); got != 1 {
			t.Errorf("the stream holds %d wake reports, want the second report's one", got)
		}
		logs := harness.logs.String()
		if reports := deliveryRecords(t, logs, "listener agent wake reported"); len(reports) != 1 || reports[0].SessionID != sessionID || reports[0].EventID != run.item.EventID {
			t.Errorf("want one wake line naming %s and event %s, got %+v", sessionID, run.item.EventID, reports)
		}
		if got := deliveryRecords(t, logs, aloneWakeNotStored); len(got) != 0 {
			t.Errorf("%d lines say a report was not stored, want none below the stream's last delivery", len(got))
		}
		requireNoException(t, run)
	})

	// Row h: the server refuses every report, so the stream stores none by the message's last
	// delivery. The listener then writes one WARN that the report was not stored, and acknowledges
	// the message. It is row g's control: row g requires none of that WARN below the last delivery.
	// Its clocks are row g's: each refused report is answered at the denial.
	t.Run("h: a wake report the stream never stored is logged once at the stream's last delivery", func(t *testing.T) {
		t.Parallel()
		_, uri := testnats.StartConfig(t, listenerGrant(bus.LegionWakeTopic), []string{"-js"}, false)
		uri = asListenerUser(t, uri)
		client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
			bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
		if err != nil {
			t.Fatalf("connect the listener's user: %v", err)
		}
		t.Cleanup(client.Close)
		harness := newListenerDeliveryHarnessOn(t, client)
		acks := watchAcks(t, uri)
		sessionID := "ses_l1_h_" + id.New()
		// Every delivery before the last is sent back at once, so the handler's one sight of the
		// message is the stream's last delivery, which reports the wake at once.
		run, seen := startAloneDelivery(t, harness, sessionID, func(msg *natsgo.Msg, meta *natsgo.MsgMetadata) bool {
			if meta.NumDelivered < consumerMaxDeliver {
				if err := msg.Nak(); err != nil {
					t.Errorf("send back an early delivery of %s: %v", sessionID, err)
				}
				return false
			}
			return true
		}, nil)
		if answer := acks.answer(t, run.consumer, run.seq, consumerMaxDeliver); !answer.acknowledged() {
			t.Fatalf("the handler sent %s, want an acknowledgement of the stream's last delivery, whose report was not stored", answer)
		}
		// The row's wrapper records a delivery once the handler has returned from it, so once it has
		// recorded the last, the log holds every line the handler wrote for the message.
		seen.awaitSeen(t, 1)

		if got := storedWakeCount(t, client); got != 0 {
			t.Errorf("the stream holds %d wake reports while the grant leaves the wake subject out, want none", got)
		}
		lines := deliveryRecords(t, harness.logs.String(), aloneWakeNotStored)
		if len(lines) != 1 || lines[0].Level != "WARN" || lines[0].SessionID != sessionID || lines[0].EventID != run.item.EventID || lines[0].Error == "" {
			t.Errorf("want one WARN %q naming %s, event %s and the publish's error, got %+v", aloneWakeNotStored, sessionID, run.item.EventID, lines)
		}
		awaitDurableState(t, client, run.consumer, 0, run.seq)
	})

	// Row k: row g's rig, its delivery after the wait reporting the wake, with the stream's
	// acknowledgement of that report coming late (lateAcknowledgement). No verdict of a row that
	// counts wake reports turns on how soon an acknowledgement comes: the handler waits for it,
	// acknowledges the message at that delivery and stores one report.
	t.Run("k: a wake report the stream acknowledges late is stored once and its message acknowledged", func(t *testing.T) {
		t.Parallel()
		harness, client, proxy, acks := lateAcknowledgementRig(t)
		sessionID := "ses_l1_k_" + id.New()
		run, _ := startAloneDelivery(t, harness, sessionID, func(_ *natsgo.Msg, meta *natsgo.MsgMetadata) bool {
			if meta.NumDelivered == 2 {
				proxy.FreezeServerReplies()
			}
			return true
		}, nil)
		if first := acks.answer(t, run.consumer, run.seq, 1); !first.waited(aloneWindow) {
			t.Fatalf("the handler sent %s, want a NAK asking the server to wait the agent wait, %s", first, aloneWindow)
		}
		lateAcknowledgement(t, client, proxy)
		if second := acks.answer(t, run.consumer, run.seq, 2); !second.acknowledged() {
			t.Fatalf("the handler sent %s to the delivery after the wait, whose report the stream stored and acknowledged late, want its acknowledgement", second)
		}
		awaitDurableState(t, client, run.consumer, 0, run.seq)
		if got := storedWakeCount(t, client); got != 1 {
			t.Errorf("the stream holds %d wake reports, want the one the delivery after the wait stored", got)
		}
	})

	// Row j: the read of a live session's record fails, so the listener cannot tell a live
	// session from a gone one. It sends the message back, says so once, and decides again. The
	// handler reads the record on a clocktest.Fake: each failing read waits on it for its bound
	// (deliverySessionReadTimeout), and the row moves the fake past that bound once the read has
	// armed it. The fake is moved no further, so the one attempt of a wake report the last delivery
	// makes never ends on it, and the client's bound on the stream's acknowledgement of that report
	// and the client's own timers (bus.WithClock) are held to the give-up (heldToTheGiveUp).
	t.Run("j: an unanswered read of the record sends the message back and decides again", func(t *testing.T) {
		t.Parallel()
		// unreadRig is a delivery harness on a server of its own whose session bucket holds a live
		// record of sessionID that the harness's cache has not seen, with the bucket's reads denied,
		// and whose handlers read the record on fake. It returns too a reader of the answers the
		// harness's consumers send the server, started before any delivery.
		unreadRig := func(t *testing.T, sessionID string, fake *clocktest.Fake) (*testnats.Server, *bus.Client, listenerDeliveryHarness, *ackWatch) {
			t.Helper()
			server, uri := testnats.StartConfig(t, listenerGrant(), []string{"-js"}, false)
			uri = asListenerUser(t, uri)
			client, err := bus.ConnectOwningStream([]string{uri}, bus.WithReplicas(1), answeredRequests(t), startGuardAtGiveUp(t),
				bus.WithClock(heldToTheGiveUp(t)), bus.WithPublishAcknowledgementClock(heldToTheGiveUp(t)))
			if err != nil {
				t.Fatalf("connect the listener's user: %v", err)
			}
			t.Cleanup(client.Close)
			harness := newListenerDeliveryHarnessOn(t, client)
			harness.sessions.StopWatch()
			harness.config.clock = fake
			registrar, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionRequestWait(untilGiveUp(t)))
			if err != nil {
				t.Fatalf("open the registering listener's session registry: %v", err)
			}
			if err := registrar.Put(sessionID, session.SessionEntry{
				SelfSubscribed: true, MachineID: aloneNoListener, Delivery: session.DeliveryConsumer, Epoch: "e",
			}); err != nil {
				t.Fatalf("register %s: %v", sessionID, err)
			}
			if err := server.Reload(t, sessionReadDenied()); err != nil {
				t.Fatalf("leave the session bucket's reads out of the grant: %v", err)
			}
			return server, client, harness, watchAcks(t, uri)
		}
		unreadLines := func(t *testing.T, harness listenerDeliveryHarness, run unplaceableDeliveryRun, sessionID string) {
			t.Helper()
			lines := deliveryRecords(t, harness.logs.String(), "listener agent record unread")
			if len(lines) != 1 || lines[0].Level != "WARN" || lines[0].SessionID != sessionID || lines[0].EventID != run.item.EventID || lines[0].Error == "" {
				t.Errorf("want one WARN that the record of %s was not read, naming event %s and the read's error, got %+v", sessionID, run.item.EventID, lines)
			}
		}

		t.Run("the read answers with the live record", func(t *testing.T) {
			t.Parallel()
			sessionID := "ses_l1_j_answers_" + id.New()
			fake := clocktest.New(time.Unix(0, 0))
			server, client, harness, acks := unreadRig(t, sessionID, fake)
			third, granted := make(chan struct{}), make(chan struct{})
			run, seen := startAloneDelivery(t, harness, sessionID, holdUntil(t, 4, granted), func(meta *natsgo.MsgMetadata) {
				if meta.NumDelivered == 3 {
					close(third)
				}
			})
			endUnansweredReads(t, fake, 3)
			testwait.Receive(t, "the handler to settle a third delivery while the read fails", third)
			// Each delivery whose read does not answer is sent back for the agent wait
			// (unreadAgentDelivery).
			for delivered := uint64(1); delivered <= 3; delivered++ {
				if answer := acks.answer(t, run.consumer, run.seq, delivered); !answer.waited(aloneWindow) {
					t.Fatalf("the handler sent %s while the read failed, want a NAK asking the server to wait the agent wait, %s", answer, aloneWindow)
				}
			}
			if got := storedWakeCount(t, client); got != 0 {
				t.Errorf("the stream holds %d wake reports while the read fails, want none", got)
			}
			if err := server.Reload(t, listenerGrant()); err != nil {
				t.Fatalf("give the session bucket's reads back: %v", err)
			}
			close(granted)
			if answer := acks.answer(t, run.consumer, run.seq, 4); !answer.acknowledged() {
				t.Fatalf("the handler sent %s, want an acknowledgement of the delivery whose read found the live record", answer)
			}
			// The durable has acknowledged the message with nothing pending, so the server delivers
			// it no more.
			awaitDurableState(t, client, run.consumer, 0, run.seq)

			// The row's wrapper records a delivery once the handler has returned from it, so once it
			// has recorded the fourth, the log and the counters hold all the handler wrote for the
			// message.
			seen.awaitSeen(t, 4)
			unreadLines(t, harness, run, sessionID)
			if got := storedWakeCount(t, client); got != 0 {
				t.Errorf("the stream holds %d wake reports for a live session, want none", got)
			}
			body := metricsBody(t, harness)
			if got := counterValue(t, body, deliveredSeries("skipped")); got != 1 {
				t.Errorf("%s = %d, want 1: the read that answered found the live record", deliveredSeries("skipped"), got)
			}
			requireNoException(t, run)
		})

		t.Run("the read still fails at the stream's last delivery", func(t *testing.T) {
			t.Parallel()
			sessionID := "ses_l1_j_fails_" + id.New()
			fake := clocktest.New(time.Unix(0, 0))
			_, client, harness, acks := unreadRig(t, sessionID, fake)
			// Every delivery before the last two is sent back at once, so the handler's first
			// sight of the message is the one before the stream's last.
			run, seen := startAloneDelivery(t, harness, sessionID, func(msg *natsgo.Msg, meta *natsgo.MsgMetadata) bool {
				if meta.NumDelivered < consumerMaxDeliver-1 {
					if err := msg.Nak(); err != nil {
						t.Errorf("send back an early delivery of %s: %v", sessionID, err)
					}
					return false
				}
				return true
			}, nil)
			endUnansweredReads(t, fake, 2)
			// The delivery before the stream's last, whose read does not answer, is sent back for the
			// agent wait (unreadAgentDelivery), and the last one is decided as a session with no
			// record: it reports the wake and is acknowledged.
			if answer := acks.answer(t, run.consumer, run.seq, consumerMaxDeliver-1); !answer.waited(aloneWindow) {
				t.Fatalf("the handler sent %s while the read failed, want a NAK asking the server to wait the agent wait, %s", answer, aloneWindow)
			}
			if answer := acks.answer(t, run.consumer, run.seq, consumerMaxDeliver); !answer.acknowledged() {
				t.Fatalf("the handler sent %s, want an acknowledgement of the stream's last delivery, whose report was stored", answer)
			}
			// The row's wrapper records a delivery once the handler has returned from it, so once it
			// has recorded both, the log holds every line the handler wrote for the message.
			seen.awaitSeen(t, 2)

			unreadLines(t, harness, run, sessionID)
			if got := storedWakeCount(t, client); got != 1 {
				t.Errorf("the stream holds %d wake reports after the last delivery, want one", got)
			}
			if reports := deliveryRecords(t, harness.logs.String(), "listener agent wake reported"); len(reports) != 1 || reports[0].EventID != run.item.EventID {
				t.Errorf("want one wake line for event %s, got %+v", run.item.EventID, reports)
			}
			awaitDurableState(t, client, run.consumer, 0, run.seq)
		})

		// The handler first sees the message at the stream's last delivery: the test sends every
		// earlier delivery back itself, as happens when the earlier deliveries were sent back for
		// reports the stream did not store. So the first unanswered read is at the last delivery.
		// It still logs its one WARN with the read's error, and then the wake is reported.
		t.Run("the first unanswered read is at the stream's last delivery", func(t *testing.T) {
			t.Parallel()
			sessionID := "ses_l1_j_last_" + id.New()
			fake := clocktest.New(time.Unix(0, 0))
			_, client, harness, acks := unreadRig(t, sessionID, fake)
			run, seen := startAloneDelivery(t, harness, sessionID, func(msg *natsgo.Msg, meta *natsgo.MsgMetadata) bool {
				if meta.NumDelivered < consumerMaxDeliver {
					if err := msg.Nak(); err != nil {
						t.Errorf("send back an early delivery of %s: %v", sessionID, err)
					}
					return false
				}
				return true
			}, nil)
			endUnansweredReads(t, fake, 1)
			if answer := acks.answer(t, run.consumer, run.seq, consumerMaxDeliver); !answer.acknowledged() {
				t.Fatalf("the handler sent %s, want an acknowledgement of the stream's last delivery, whose report was stored", answer)
			}
			// The row's wrapper records a delivery once the handler has returned from it, so once it
			// has recorded the last, the log holds every line the handler wrote for the message.
			seen.awaitSeen(t, 1)

			unreadLines(t, harness, run, sessionID)
			if got := storedWakeCount(t, client); got != 1 {
				t.Errorf("the stream holds %d wake reports after the last delivery, want one", got)
			}
			if reports := deliveryRecords(t, harness.logs.String(), "listener agent wake reported"); len(reports) != 1 || reports[0].EventID != run.item.EventID {
				t.Errorf("want one wake line for event %s, got %+v", run.item.EventID, reports)
			}
			awaitDurableState(t, client, run.consumer, 0, run.seq)
		})
	})
}
