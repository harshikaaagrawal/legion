package bus_test

import (
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A recovery that is dialling when Drain stops the client neither installs the connection its dial
// produces nor reports the stop as a failure: the connection would be one nothing drains, and the
// stop is a shutdown. client.Conn.Close() stands in for nats.go closing the connection itself (the
// same authorization error twice, or an unclassified server -ERR), which is what starts that
// recovery in production. The relay holds the recovery's dial until Drain has returned, so the
// dial is in flight at the stop and connects only after it.
func TestARecoveryStoppedMidDialInstallsNothingAndLogsNoError(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	relay := startRelayProxy(t, uri)
	clientLogs := captureBusLogs()
	const name = "recovery-stopped-mid-dial"
	client, err := bus.ConnectOwningStream([]string{relay.url()}, bus.Answered(t, bus.WithName(name), bus.WithLogger(clientLogs.logger))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)

	logs := clientLogs.fromHere()

	relay.hold()
	client.Conn.Close()
	testwait.Receive(t, "the recovery to dial", relay.held)
	_ = client.Drain(5 * time.Second)
	relay.open()

	// The abandoned dial connects once the relay lets it through, and connectTrying closes the
	// connection it made, whose close callback logs a second "connection closed", the first being
	// the close above; a recovery that installed it instead leaves the client connected. The
	// recovery Drain stopped has written all it writes once a "recovery cancelled" is logged:
	// recoveries run one at a time (recover), and each writes that line last.
	waitFor(t, "the connection the abandoned dial made to be closed or installed, and the stopped recovery to end", func() bool {
		if client.Connected() {
			return true
		}
		return logs.count(name, "envoy nats connection closed") >= 2 &&
			logs.count(name, "envoy nats recovery cancelled") > 0
	})

	if client.Connected() {
		t.Fatal("the recovery installed the connection it dialled after Drain stopped the client")
	}
	if line := logs.errorLine(); line != "" {
		t.Fatalf("a recovery stopped by Drain logged an error: %s", line)
	}
}

// A recovery whose dial is in flight when Close stops the client ends at the stop: it logs the
// cancellation, dials no more, and never logs a reconnect failure. Its dial retries a lost server
// for up to ten attempts, connectRetryWait apart, so without that the recovery would outlive the
// client by seconds and then report a shutdown as an ERROR. The relay holds the dial unanswered, as
// a server that is gone leaves it, until nats.go's handshake times out. client.Conn.Close() stands
// in for nats.go closing the connection itself, as in the test above.
func TestARecoveryDiallingALostServerEndsAtTheStop(t *testing.T) {
	t.Parallel()
	_, uri := startNATS(t)
	relay := startRelayProxy(t, uri)
	clientLogs := captureBusLogs()
	const name = "recovery-dialling-a-lost-server"
	client, err := bus.ConnectOwningStream([]string{relay.url()}, bus.Answered(t, bus.WithName(name), bus.WithLogger(clientLogs.logger))...)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(client.Close)

	logs := clientLogs.fromHere()

	relay.hold()
	client.Conn.Close()
	testwait.Receive(t, "the recovery to dial", relay.held)
	client.Close()

	// A recovery that ends at the stop logs its cancellation as it returns, the last line it
	// writes. One that dials on waits out the held dial's handshake and connectRetryWait and then
	// dials again, which the relay reports on held before that recovery can log its end.
	waitFor(t, "the recovery to log its cancellation or an error, or to dial again", func() bool {
		return len(relay.held) > 0 || logs.errorLine() != "" ||
			logs.count(name, "envoy nats recovery cancelled") > 0
	})
	if dials := len(relay.held); dials > 0 {
		t.Fatalf("the recovery dialled %d more times after Close stopped the client", dials)
	}
	if line := logs.errorLine(); line != "" {
		t.Fatalf("a recovery stopped by Close logged an error: %s", line)
	}
}
