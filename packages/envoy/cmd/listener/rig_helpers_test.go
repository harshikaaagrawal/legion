package main

// The rig several of this package's tests share: a bus client of the test's own, the envelopes it
// publishes through it, the wait for a durable to have settled, the wait for a started listener
// to list a session as registered through a machine, and the still clock a listener's routes run
// on. They are here, in a file that tests nothing itself, because the tests that use them are
// spread across this package and no one of those files owns them.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// connectPublisher opens a bus client of the test's own, apart from the listener's: a publish
// through it reaches NATS as one from any session holding its own connection does, core NATS for a
// topic the stream does not store and JetStream for one it does (bus.Client.Publish). Its JetStream
// requests wait to the shared give-up (answeredRequests).
func connectPublisher(t *testing.T, uri string) *bus.Client {
	t.Helper()
	client, err := bus.Connect([]string{uri}, bus.WithName("listener-test-publisher"), answeredRequests(t))
	if err != nil {
		t.Fatalf("connect the publisher: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	return client
}

// newEnvelope is a valid envelope from source on topic carrying message, with ids of its own. Its
// dedupe key keeps the prefix it was written with: role_lane_test.go compares a role forward's
// dedupe key against that prefix, so the two are one choice.
func newEnvelope(source, topic, message string) contracts.Envelope {
	eventID := "evt-" + id.New()
	return contracts.Envelope{
		EventID:        eventID,
		Source:         source,
		SourceEventID:  eventID,
		Topic:          topic,
		DedupeKey:      "live-topics-test." + eventID,
		IssuedAt:       contracts.NowMillis(),
		PayloadSummary: message,
		Payload:        message,
		TraceID:        "trace-" + eventID,
	}
}

// publish publishes item through client and flushes, so the server holds it when publish returns.
func publish(t *testing.T, client *bus.Client, item contracts.Envelope) {
	t.Helper()
	if err := client.Publish(item); err != nil {
		t.Fatalf("publish %s: %v", item.Topic, err)
	}
	if err := client.Conn.FlushWithContext(testnats.Context(t)); err != nil {
		t.Fatalf("flush the publish of %s: %v", item.Topic, err)
	}
}

// awaitDurableState waits for durable to hold pending messages for an ack with every message
// through floor acked. The wait ends on that state, through the shared wait with no bound of its
// own (testwait.Until): the state follows the listener's ack of each message, which a loaded
// machine delays without anything being wrong.
func awaitDurableState(t *testing.T, client *bus.Client, durable string, pending int, floor uint64) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the durable %s to hold %d pending ack with everything through %d acked", durable, pending, floor), func() (string, bool) {
		info, err := client.JS().ConsumerInfo(bus.Stream, durable)
		if err != nil {
			t.Fatalf("read the durable %s: %v", durable, err)
		}
		return fmt.Sprintf("%d pending ack, ack floor %d", info.NumAckPending, info.AckFloor.Stream), info.NumAckPending == pending && info.AckFloor.Stream >= floor
	})
}

// awaitSessionConsumerStored waits for the state file of sessionID's consumer to hold the position
// the server reports for it, read through conn, a connection of the test's on the consumer's
// account (testnats.AwaitConsumerStored, which says why a delete of a one-copy consumer followed by
// a create of its name waits for that). A test calls it right before the step that has the
// listener delete the consumer after it delivered or was acked - a deregistration, a delete and
// its restore, a relay restart at the ack floor - once the server has taken every ack the test's
// session sent: the wait sees only the state the server already holds.
func awaitSessionConsumerStored(t *testing.T, conn *natsgo.Conn, sessionID string) {
	t.Helper()
	name, ok := bus.SessionConsumerName(sessionID)
	if !ok {
		t.Fatalf("%s names no session consumer", sessionID)
	}
	testnats.AwaitConsumerStored(t, conn, bus.Stream, name)
}

// awaitSessionMachine waits for listener's GET /v1/sessions to list sessionID as registered
// through machineID, so a delivery through this listener reads that session entry. The wait ends
// on that listing, through the shared wait with no bound of its own (testwait.Until): the entry
// reaches the listener through its watch of the session bucket, which a loaded machine delays
// without anything being wrong.
func (p *listenerProcess) awaitSessionMachine(t *testing.T, sessionID, machineID string) {
	t.Helper()
	testwait.Until(t, fmt.Sprintf("the listener on port %d to list %s as registered through %s", p.port, sessionID, machineID), func() (string, bool) {
		status, body := callListener(t, p.port, http.MethodGet, "/v1/sessions", "")
		var listed []struct {
			SessionID string `json:"session_id"`
			MachineID string `json:"machine_id"`
		}
		if status == http.StatusOK && json.Unmarshal([]byte(body), &listed) == nil {
			for _, row := range listed {
				if row.SessionID == sessionID && row.MachineID == machineID {
					return "", true
				}
			}
		}
		return fmt.Sprintf("%d %s", status, body), false
	})
}

// onStillClock puts d's routes on still, a fake no row moves while d serves a request
// (listenerDeps.clock), and with them the registration consumer calls of the session-consumer
// connection d holds, if any (sessionDelivery.clock): every budget and read bound timed on either
// clock then stands still, so none of them ends a request because the machine is slow, the send
// route's budget (listenerSendRequestBudget) and the publish route's role delivery window
// (publishDeliveryWindow) among them. A bound a route times on the wall clock (GET /v1/sessions'
// read bound) runs as it does in production. It is called before d serves its first request. A row
// that waits one of the bounds on still out passes a fake of its own and moves it itself. It
// answers d.
func onStillClock(d *listenerDeps, still *clocktest.Fake) *listenerDeps {
	d.clock = still
	if d.consumers != nil {
		d.consumers.clock = still
	}
	return d
}
