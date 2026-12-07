//go:build unix

package natscallout

import (
	"slices"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/cipher/config"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/natsgrant"
)

func TestOnlyDispatchsUserMayUseTheRoomSubjects(t *testing.T) {
	t.Parallel()
	keys := testnats.NewCalloutKeys(t)
	sharedSeed, sharedKey := testnats.User(t)
	hostSeed, hostKey := testnats.User(t)
	shared, host := natsgrant.SessionPattern(), natsgrant.Host("example-host-a")
	url := testnats.StartWithCallout(t, keys,
		testnats.StaticUser{NKey: sharedKey, Publish: shared.Publish, Subscribe: shared.Subscribe},
		testnats.StaticUser{NKey: hostKey, Publish: host.Publish, Subscribe: host.Subscribe},
	)
	session := newSession(t, "ses_a", 15*time.Minute)
	now := time.Now()
	startService(t, url, keys, Deps{
		Introspect: introspector(session),
		ServiceToken: serviceTokens(map[string]platformToken{
			"dispatch-token":         {account: "system:serviceaccount:dispatch:dispatch", issued: now, expiry: now.Add(time.Hour)},
			"listener-token":         {account: listenerAccount, issued: now, expiry: now.Add(time.Hour)},
			"webhook-listener-token": {account: webhookListenerAccount, issued: now, expiry: now.Add(time.Hour)},
		}),
	}, Decide)

	collectErrors := func(errs chan<- error) nats.ErrHandler {
		return func(_ *nats.Conn, _ *nats.Subscription, err error) { errs <- err }
	}
	connectService := func(t *testing.T, token string, errs chan<- error) *nats.Conn {
		t.Helper()
		nc, err := connectWithServiceToken(t, url, token)
		require.NoError(t, err)
		nc.SetErrorHandler(collectErrors(errs))
		return nc
	}
	connectStatic := func(t *testing.T, seed string, errs chan<- error) *nats.Conn {
		t.Helper()
		nc, err := testnats.ConnectSeed(t, url, seed, nats.ErrorHandler(collectErrors(errs)))
		require.NoError(t, err)
		t.Cleanup(nc.Close)
		return nc
	}
	flush := func(t *testing.T, nc *nats.Conn) {
		t.Helper()
		require.NoError(t, nc.FlushWithContext(testwait.Context(t)))
	}
	flushDispatch := func(t *testing.T, nc *nats.Conn, errs <-chan error) {
		t.Helper()
		flush(t, nc)
		// The client reads a permission error before the flush's PONG, but runs its handler asynchronously.
		if nc.LastError() != nil {
			t.Fatalf("Dispatch received an asynchronous error: %v", testwait.Receive(t, "Dispatch's connection error", errs))
		}
	}
	next := func(t *testing.T, sub *nats.Subscription) *nats.Msg {
		t.Helper()
		msg, err := sub.NextMsgWithContext(testwait.Context(t))
		require.NoError(t, err, "receive on %q", sub.Subject)
		return msg
	}

	aErrs, bErrs := make(chan error, 16), make(chan error, 16)
	a := connectService(t, "dispatch-token", aErrs)
	b := connectService(t, "dispatch-token", bErrs)
	if !t.Run("Dispatch", func(t *testing.T) {
		rooms, err := a.SubscribeSync("dispatch.rooms.>")
		require.NoError(t, err)
		flushDispatch(t, a, aErrs)

		relay := []byte{0, 1, 2, 255}
		require.NoError(t, b.Publish("dispatch.rooms.doc-1.relay", relay))
		flushDispatch(t, b, bErrs)
		msg := next(t, rooms)
		require.Equal(t, "dispatch.rooms.doc-1.relay", msg.Subject)
		require.Equal(t, relay, msg.Data)

		replies, err := b.SubscribeSync("dispatch.rooms.doc-1.query.r1")
		require.NoError(t, err)
		require.NoError(t, b.PublishRequest("dispatch.rooms.doc-1.query", "dispatch.rooms.doc-1.query.r1", []byte("query")))
		flushDispatch(t, b, bErrs)
		request := next(t, rooms)
		require.Equal(t, "dispatch.rooms.doc-1.query", request.Subject)
		require.Equal(t, "dispatch.rooms.doc-1.query.r1", request.Reply)
		require.Equal(t, []byte("query"), request.Data)
		require.NoError(t, a.Publish(request.Reply, []byte("answer")))
		flushDispatch(t, a, aErrs)
		answer := next(t, replies)
		require.Equal(t, "dispatch.rooms.doc-1.query.r1", answer.Subject)
		require.Equal(t, []byte("answer"), answer.Data)
	}) {
		return
	}

	t.Run("other users", func(t *testing.T) {
		rooms, err := b.SubscribeSync("dispatch.rooms.>")
		require.NoError(t, err)
		flushDispatch(t, b, bErrs)
		for _, row := range []struct {
			name    string
			connect func(*testing.T, chan<- error) *nats.Conn
		}{
			{"admitted session", func(t *testing.T, errs chan<- error) *nats.Conn {
				nc, err := connectSession(t, url, session, errs)
				require.NoError(t, err)
				return nc
			}},
			{"shared session", func(t *testing.T, errs chan<- error) *nats.Conn {
				return connectStatic(t, sharedSeed, errs)
			}},
			{"listener", func(t *testing.T, errs chan<- error) *nats.Conn {
				return connectService(t, "listener-token", errs)
			}},
			{"webhook listener", func(t *testing.T, errs chan<- error) *nats.Conn {
				return connectService(t, "webhook-listener-token", errs)
			}},
			{"host", func(t *testing.T, errs chan<- error) *nats.Conn {
				return connectStatic(t, hostSeed, errs)
			}},
		} {
			t.Run(row.name, func(t *testing.T) {
				errs := make(chan error, 16)
				nc := row.connect(t, errs)
				requireViolation := func(want string) {
					t.Helper()
					flush(t, nc)
					// Fail promptly if the PONG arrived without the expected refusal, then read the callback.
					require.ErrorContains(t, nc.LastError(), want)
					require.ErrorContains(t, testwait.Receive(t, want, errs), want)
				}
				require.NoError(t, nc.Publish("dispatch.rooms.doc-1.relay", []byte(row.name)))
				requireViolation(`Permissions Violation for Publish to "dispatch.rooms.doc-1.relay"`)
				_, err := nc.SubscribeSync("dispatch.rooms.>")
				require.NoError(t, err)
				requireViolation(`Permissions Violation for Subscription to "dispatch.rooms.>"`)

				// The server processed the refused publish before the flush returned. If it
				// delivered the message anyway, the Dispatch subscriber sees it before this marker.
				require.NoError(t, a.Publish("dispatch.rooms.doc-1.relay", []byte("marker")))
				flushDispatch(t, a, aErrs)
				msg := next(t, rooms)
				require.Equal(t, "dispatch.rooms.doc-1.relay", msg.Subject)
				require.Equal(t, []byte("marker"), msg.Data, "%s's refused publish reached Dispatch", row.name)
			})
		}
	})
}

func TestOnlyTheDispatchServiceGetsTheRoomSubjects(t *testing.T) {
	t.Parallel()
	kinds := declaredValues[config.NATSServiceKind](t, kindConversion)
	phases := declaredValues[natsgrant.OperatorPhase](t, noConversion)
	want := map[config.NATSServiceKind]bool{
		config.NATSDispatch:          true,
		config.NATSListener:          false,
		config.NATSWebhookListener:   false,
		config.NATSDaemon:            false,
		config.NATSMeasure:           false,
		config.NATSJSRead:            false,
		config.NATSStepDown:          false,
		config.NATSOSSVFind:          false,
		config.NATSOSSVFindConsumers: false,
		config.NATSOperator:          false,
		config.NATSProbe:             false,
		config.NATSEdgeListener:      false,
	}
	reaches := func(entry string) bool {
		fields := strings.Fields(entry)
		return len(fields) > 0 && natsserver.SubjectsCollide(fields[0], "dispatch.rooms.>")
	}
	check := func(t *testing.T, grant natsgrant.Permissions, allowed bool) {
		t.Helper()
		require.Equal(t, allowed, slices.ContainsFunc(grant.Publish, reaches), "publish reach of dispatch.rooms.>")
		require.Equal(t, allowed, slices.ContainsFunc(grant.Subscribe, reaches), "subscribe reach of dispatch.rooms.>")
	}
	for _, kind := range kinds {
		t.Run(string(kind), func(t *testing.T) {
			allowed, known := want[kind]
			require.True(t, known, "no room-subject expectation for kind %q", kind)
			grants := admittedServiceGrants(kind, phases)
			if allowed {
				require.NotEmpty(t, grants, "%s has no admitted grant", kind)
			}
			for _, grant := range grants {
				check(t, grant, allowed)
			}
		})
	}
	t.Run("session", func(t *testing.T) {
		grant, err := natsgrant.Session("ses_a")
		require.NoError(t, err)
		check(t, grant, false)
	})
}
