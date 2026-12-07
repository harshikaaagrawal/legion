package bus_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/testnatscallout"
)

const roomRelay = "dispatch.rooms.doc-1.relay"

type roomConnectionTest struct {
	admin  *nats.Conn
	client *bus.Client
	proxy  *testnats.Proxy
	rooms  *bus.Rooms
}

func roomConnection(t *testing.T, hook func(context.Context, *nats.Conn) error) roomConnectionTest {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)

	const account = "system:serviceaccount:dispatch:dispatch"
	type tokenClaims struct {
		Sub string `json:"sub"`
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
	}
	encode := base64.RawURLEncoding.EncodeToString
	now := time.Now().Truncate(time.Second)
	expires := now.Add(50 * time.Minute)
	payload, err := json.Marshal(tokenClaims{account, now.Unix(), expires.Unix()})
	require.NoError(t, err)
	token := encode([]byte(`{"alg":"none"}`)) + "." + encode(payload) + ".unsigned"
	tokenFile := filepath.Join(t.TempDir(), "token")
	require.NoError(t, os.WriteFile(tokenFile, []byte(token), 0o600))
	hub := testnatscallout.Start(t, "dispatch/example-dispatch/*="+account,
		func(_ context.Context, raw string) (string, bool, time.Time, time.Time, error) {
			if raw != token {
				return "", false, time.Time{}, time.Time{}, errors.New("unknown test service token")
			}
			return account, false, now, expires, nil
		})
	admin := hub.Admin(t)
	testnats.CreateStreamOn(t, admin, nats.StreamConfig{Name: bus.Stream, Subjects: []string{"notifications.>"}})
	env := map[string]string{bus.ServiceTokenFileEnvVar: tokenFile, bus.AllowRemoteEnvVar: "1"}
	proxy := testnats.StartProxy(t, hub.URL())
	client, err := bus.Connect([]string{proxy.URL()}, bus.Answered(t, bus.WithLogger(logger), bus.WithEnvironment(func(name string) (string, bool) {
		value, ok := env[name]
		return value, ok
	}))...)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	client.AddReconnectHook(hook)
	rooms, err := bus.NewRooms(client, [][]byte{make([]byte, 32)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = rooms.Close() })
	return roomConnectionTest{admin, client, proxy, rooms}
}

func flushRoomConnection(t *testing.T, conn *nats.Conn) {
	t.Helper()
	require.NoError(t, conn.FlushWithContext(testwait.Context(t)))
}

func (rig roomConnectionTest) publish(t *testing.T, subject, data string) {
	t.Helper()
	require.NoError(t, rig.admin.Publish(subject, bus.SealRoomForTest(rig.rooms, subject, []byte(data))))
}

func (rig roomConnectionTest) subscribe(t *testing.T, subject string, messages int, handler, dropped func(bus.RoomMessage)) *bus.RoomSubscription {
	t.Helper()
	sub, err := rig.rooms.Subscribe(subject, bus.RoomQueueBound{Messages: messages, Bytes: 1 << 20}, handler, dropped)
	require.NoError(t, err)
	flushRoomConnection(t, rig.client.Connection())
	return sub
}

func (rig roomConnectionTest) cut(t *testing.T) {
	t.Helper()
	changed := rig.rooms.ConnectionChanged()
	rig.proxy.Cut()
	testwait.Receive(t, "the proxy cut's connection event", changed)
	require.False(t, rig.rooms.Connected())
}

func (rig roomConnectionTest) replace(t *testing.T, old *nats.Conn) {
	t.Helper()
	changed := rig.rooms.ConnectionChanged()
	old.Close()
	testwait.Receive(t, "the close's connection event", changed)
	testwait.Eventually(t, "a replacement connection", func() bool { return rig.client.Connection() != old })
}

func settledRoomEvents(t *testing.T, client *bus.Client) uint64 {
	t.Helper()
	var last uint64
	var since time.Time
	return testwait.Until(t, "the event and coverage counts to agree for 100 ms", func() (uint64, bool) {
		events, covered := bus.HookCoverage(client)
		now := time.Now()
		if events != covered {
			since = time.Time{}
		} else if since.IsZero() || last != events {
			last, since = events, now
		}
		return events, !since.IsZero() && now.Sub(since) >= 100*time.Millisecond
	})
}

func waitRoomCoverage(t *testing.T, client *bus.Client, before uint64) uint64 {
	t.Helper()
	event := testwait.Until(t, "the connection event to be counted", func() (uint64, bool) {
		events, _ := bus.HookCoverage(client)
		return events, events > before
	})
	return testwait.Until(t, "the reconnect hooks to cover the event", func() (uint64, bool) {
		_, covered := bus.HookCoverage(client)
		return covered, covered >= event
	})
}

func expectRoomLoss(t *testing.T, sub *bus.RoomSubscription) {
	t.Helper()
	select {
	case <-sub.Lost():
	default:
		t.Fatal("no Lost signal after the probe reached the subscription")
	}
}

func expectNoRoomLoss(t *testing.T, sub *bus.RoomSubscription) {
	t.Helper()
	select {
	case <-sub.Lost():
		t.Fatal("unexpected Lost signal")
	default:
	}
}

func TestARoomLossIsSignalledAtEachConnectionEvent(t *testing.T) {
	t.Parallel()
	t.Run("C1", func(t *testing.T) {
		rig := roomConnection(t, nil)
		got := make(chan string, 8)
		dropped := make(chan string, 4)
		handlerRelease, dropRelease := make(chan struct{}), make(chan struct{})
		var handled atomic.Uint64
		sub := rig.subscribe(t, roomRelay, 1, func(msg bus.RoomMessage) {
			data := string(msg.Data)
			handled.Add(1)
			got <- data
			if data == "1" {
				select {
				case <-handlerRelease:
				case <-t.Context().Done():
				}
			}
		}, func(msg bus.RoomMessage) {
			data := string(msg.Data)
			dropped <- data
			if data == "3" {
				select {
				case <-dropRelease:
				case <-t.Context().Done():
				}
			}
		})
		rig.publish(t, roomRelay, "P0")
		require.Equal(t, "P0", testwait.Receive(t, "probe P0", got))
		const marker = "dispatch.rooms.marker.done"
		seen := make(chan struct{}, 1)
		rig.subscribe(t, marker, 1, func(bus.RoomMessage) { seen <- struct{}{} }, nil)
		mark := func() {
			rig.publish(t, marker, "marker")
			testwait.Receive(t, "the marker on the receiver's connection", seen)
		}
		rig.publish(t, roomRelay, "1")
		require.Equal(t, "1", testwait.Receive(t, "the held handler call", got))
		rig.publish(t, roomRelay, "2")
		mark()
		testwait.Eventually(t, "message 2 in the room queue", func() bool { return sub.Retained().QueueMessages == 1 })
		rig.publish(t, roomRelay, "3")
		require.Equal(t, "3", testwait.Receive(t, "the held drop function", dropped))
		for _, body := range []string{"4", "5", "6"} {
			rig.publish(t, roomRelay, body)
		}
		mark()
		require.Equal(t, 1, sub.Retained().ChannelMessages)
		require.Zero(t, sub.Dropped().Channel)
		select {
		case <-sub.Lost():
		default:
		}
		old := rig.client.Connection()
		before := settledRoomEvents(t, rig.client)
		rig.replace(t, old)
		waitRoomCoverage(t, rig.client, before)
		flushRoomConnection(t, rig.client.Connection())
		mark()
		close(dropRelease)
		close(handlerRelease)
		testwait.Eventually(t, "each held message to be handled or queue-dropped", func() bool {
			return handled.Load()+sub.Dropped().Queue == 5 // P0 and messages 1 through 4.
		})
		rig.publish(t, roomRelay, "P1")
		for value := testwait.Receive(t, "probe P1", got); value != "P1"; value = testwait.Receive(t, "probe P1", got) {
			require.Contains(t, []string{"2", "4"}, value)
		}
		mark()
		expectRoomLoss(t, sub)
		require.Zero(t, sub.Dropped().Channel, "the old connection closed before either channel drop could be read")
	})

	t.Run("C2", func(t *testing.T) {
		rig := roomConnection(t, nil)
		got := make(chan string, 12)
		sub := rig.subscribe(t, roomRelay, 8, func(msg bus.RoomMessage) { got <- string(msg.Data) }, nil)
		rig.publish(t, roomRelay, "P0")
		require.Equal(t, "P0", testwait.Receive(t, "probe P0", got))
		select {
		case <-sub.Lost():
		default:
		}
		old := rig.client.Connection()
		before := settledRoomEvents(t, rig.client)
		rig.cut(t)
		for n := range 10 {
			wire := bus.SealRoomForTest(rig.rooms, roomRelay, []byte{byte(n)})
			require.NoError(t, rig.admin.Publish(roomRelay, wire))
		}
		flushRoomConnection(t, rig.admin)
		rig.proxy.Restore()
		waitRoomCoverage(t, rig.client, before)
		require.Same(t, old, rig.client.Connection())
		flushRoomConnection(t, old)
		rig.publish(t, roomRelay, "P1")
		require.Equal(t, "P1", testwait.Receive(t, "probe P1, with no delivery during the outage", got))
		expectRoomLoss(t, sub)
		require.Zero(t, sub.Dropped().Channel)
	})

	t.Run("C3", func(t *testing.T) {
		entered := make(chan struct{}, 3)
		release := make(chan struct{})
		rig := roomConnection(t, func(ctx context.Context, _ *nats.Conn) error {
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		})
		got := make(chan string, 1)
		sub := rig.subscribe(t, roomRelay, 8, func(msg bus.RoomMessage) { got <- string(msg.Data) }, nil)
		before := settledRoomEvents(t, rig.client)
		for range 3 {
			rig.cut(t)
			rig.proxy.Restore()
			testwait.Receive(t, "the reconnect run to enter the held hook", entered)
			expectNoRoomLoss(t, sub)
			_, covered := bus.HookCoverage(rig.client)
			require.Equal(t, before, covered)
		}
		close(release)
		require.Equal(t, before+3, waitRoomCoverage(t, rig.client, before))
		flushRoomConnection(t, rig.client.Connection())
		rig.publish(t, roomRelay, "P1")
		require.Equal(t, "P1", testwait.Receive(t, "probe P1", got))
		expectRoomLoss(t, sub)
		expectNoRoomLoss(t, sub)
		stall, err := rig.client.HookStall()
		require.NoError(t, err)
		require.Zero(t, stall)
	})

	t.Run("C4", func(t *testing.T) {
		var calls atomic.Int32
		entered, release := make(chan struct{}), make(chan struct{})
		rig := roomConnection(t, func(ctx context.Context, _ *nats.Conn) error {
			switch calls.Add(1) {
			case 1:
				return errors.New("fail the first reconnect hook run")
			case 2:
				close(entered)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-release:
				}
			}
			return nil
		})
		got := make(chan string, 1)
		sub := rig.subscribe(t, roomRelay, 8, func(msg bus.RoomMessage) { got <- string(msg.Data) }, nil)
		before := settledRoomEvents(t, rig.client)
		rig.cut(t)
		rig.proxy.Restore()
		testwait.Receive(t, "the retry to enter the held hook", entered)
		events, covered := bus.HookCoverage(rig.client)
		require.Equal(t, before+1, events)
		require.Equal(t, before, covered)
		expectNoRoomLoss(t, sub)
		close(release)
		require.Equal(t, before+1, waitRoomCoverage(t, rig.client, before))
		stall, err := rig.client.HookStall()
		require.NoError(t, err)
		require.Zero(t, stall)
		flushRoomConnection(t, rig.client.Connection())
		rig.publish(t, roomRelay, "P1")
		require.Equal(t, "P1", testwait.Receive(t, "probe P1", got))
		expectRoomLoss(t, sub)
	})

	t.Run("C5", func(t *testing.T) {
		entered := make(chan struct{}, 2)
		release := make(chan struct{})
		rig := roomConnection(t, func(ctx context.Context, _ *nats.Conn) error {
			entered <- struct{}{}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			}
		})
		oldGot, newGot := make(chan string, 1), make(chan string, 1)
		old := rig.subscribe(t, roomRelay, 8, func(msg bus.RoomMessage) { oldGot <- string(msg.Data) }, nil)
		before := settledRoomEvents(t, rig.client)
		rig.cut(t)
		rig.proxy.Restore()
		// The run that covers the reconnect is held at the test's hook, before the room hook, and
		// the connection reads connected: a subscription made now is made after the event.
		testwait.Receive(t, "the reconnect run to enter the held hook", entered)
		require.True(t, rig.rooms.Connected())
		made := rig.subscribe(t, "dispatch.rooms.doc-1.*", 8, func(msg bus.RoomMessage) { newGot <- string(msg.Data) }, nil)
		close(release)
		require.Equal(t, before+1, waitRoomCoverage(t, rig.client, before))
		flushRoomConnection(t, rig.client.Connection())
		rig.publish(t, roomRelay, "P1")
		require.Equal(t, "P1", testwait.Receive(t, "probe P1 on the subscription that lived through the event", oldGot))
		require.Equal(t, "P1", testwait.Receive(t, "probe P1 on the subscription made after it", newGot))
		expectRoomLoss(t, old)
		expectNoRoomLoss(t, made)
	})
}

func TestARoomRequestAcrossAConnectionEvent(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name    string
		replace bool
	}{{"R10", false}, {"R11", true}} {
		t.Run(row.name, func(t *testing.T) {
			rig := roomConnection(t, nil)
			const subject, named = "dispatch.rooms.doc-1.query", "named reply"
			queries := make(chan *nats.Msg, 1)
			_, err := rig.admin.ChanSubscribe(subject, queries)
			require.NoError(t, err)
			flushRoomConnection(t, rig.admin)

			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type result struct {
				replies bus.RoomReplies
				err     error
			}
			end := make(chan result, 1)
			answers := make(chan string, 1)
			go func() {
				replies, err := rig.rooms.Request(ctx, subject, []byte("query"), bus.RoomQueueBound{Messages: 8, Bytes: 1 << 20}, func(msg bus.RoomMessage) bool {
					answers <- string(msg.Data)
					return string(msg.Data) == named
				})
				end <- result{replies, err}
			}()
			query := testwait.Receive(t, "the responder to receive the query", queries)
			body, verified := bus.OpenRoomForTest(rig.rooms, query.Subject, query.Data)
			require.True(t, verified)
			require.Equal(t, "query", string(body))
			old := rig.client.Connection()
			before := settledRoomEvents(t, rig.client)
			if row.replace {
				rig.replace(t, old)
			} else {
				rig.cut(t)
				rig.proxy.Restore()
			}
			waitRoomCoverage(t, rig.client, before)
			next := rig.client.Connection()
			if row.replace {
				require.NotSame(t, old, next)
			} else {
				require.Same(t, old, next)
			}
			flushRoomConnection(t, next)
			require.NoError(t, query.Respond(bus.SealRoomForTest(rig.rooms, query.Reply, []byte(named))))
			flushRoomConnection(t, rig.admin)
			var got result
			if row.replace {
				got = testwait.Receive(t, "the request deadline after replacement", end)
				require.ErrorIs(t, got.err, context.DeadlineExceeded)
				require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
				require.Zero(t, got.replies.Read)
				require.Empty(t, answers)
			} else {
				timer := time.NewTimer(2 * time.Second)
				defer timer.Stop()
				select {
				case got = <-end:
				case <-timer.C:
					t.Fatal("no reply within 2s of reconnecting in place")
				}
				require.NoError(t, got.err)
				require.Equal(t, 1, got.replies.Read)
				require.Equal(t, named, testwait.Receive(t, "the named reply", answers))
			}
			require.NotErrorIs(t, got.err, bus.ErrNoResponders)
		})
	}
}
