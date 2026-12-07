package bus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/bus/bustest"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A stored publish the server denies under the connection's publish permissions is answered
// ErrPublishDenied once the client has recorded the denial, not when the acknowledgement wait runs
// out: the stream acknowledges a denied publish with nothing, so a publish that read the record only
// after its wait spent that whole wait, publishBound or its caller's own bound (the listener's wake
// report, cmd/listener's publishWithinBudget), on a send the server had refused at once.
//
// The acknowledgement bound runs on a fake clock the row never moves, and the publish's own
// context never ends, so a publish that waited for its acknowledgement before it named the denial
// would never answer, and the shared wait fails it by name. The client's JetStream requests and its
// start's hang guard wait to the shared give-up too (bus.Answered), in place of the bus's 10 s and
// 36 s, margins a loaded runner can pass: a start or a request the server never answers ends at the
// give-up and fails by name. The seed is the connect's own (testnats.SeedOnly), so the row sets no
// environment and runs beside the others.
func TestAStoredPublishNATSDeniesIsAnsweredAtTheDenial(t *testing.T) {
	t.Parallel()
	const topic = "notifications.dispatch.issue.ACME-1.message.created"
	seed, public := testnats.User(t)
	uri := testnats.StartNkeyGranted(t, public, "$JS.API.>", "_INBOX.>").URL
	client, err := bus.ConnectOwningStream([]string{uri}, bus.Answered(t, bus.WithEnvironment(testnats.SeedOnly(seed)), bus.WithPublishAcknowledgementClock(clocktest.New(time.Unix(0, 0))))...)
	if err != nil {
		t.Fatalf("connect as the granted user: %v", err)
	}
	t.Cleanup(func() { bustest.Close(t, client) })
	envelope := contracts.Envelope{
		EventID:       "evt-stored-denied",
		Source:        "dispatch",
		SourceEventID: "source-stored-denied",
		Topic:         topic,
		DedupeKey:     "publish.stored.denied",
		IssuedAt:      contracts.NowMillis(),
	}

	testwait.Returns(t, "the denied stored publish to be answered", func() {
		_, err = client.PublishStoredAck(context.Background(), topic, envelope, "")
	})
	if !errors.Is(err, bus.ErrPublishDenied) || !errors.Is(err, natsgo.ErrPermissionViolation) {
		t.Fatalf("denied stored publish returned %v, want ErrPublishDenied wrapping the permissions violation", err)
	}
	if errors.Is(err, bus.ErrUnacknowledged) {
		t.Fatalf("denied stored publish returned %v, which says the stream may hold a message the grant refused", err)
	}
	if !strings.Contains(err.Error(), `Permissions Violation for Publish to "`+topic+`"`) {
		t.Fatalf("denied stored publish error %q does not carry the server's violation for %s", err, topic)
	}
}
