package bus

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"

	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// Run go test -count=1 -run '^TestRoomReplyShapes$' ./internal/bus/ -args -capture-room-replies
// from packages/envoy to capture the messages the server delivers to the reply subscription.
var captureRoomReplies = flag.Bool("capture-room-replies", false, "write live NATS room reply fixtures")

type roomReplyFixture struct {
	Subject string      `json:"subject"`
	Header  nats.Header `json:"header"`
	Data    []byte      `json:"data"`
}

func TestRoomReplyShapes(t *testing.T) {
	t.Parallel()
	_, url := testnats.Start(t)
	requester, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(requester.Close)
	responder, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(responder.Close)

	const subject = "dispatch.rooms.doc-1.query"
	const reply = subject + ".CrTrSCWZi3mOIiR4gTSzNz"
	seal, err := newRoomSeal([][]byte{make([]byte, chacha20poly1305.KeySize)})
	require.NoError(t, err)
	replySub := RoomSubscription{rooms: &Rooms{seal: seal}, pattern: reply, requestSubject: subject}
	for _, row := range []struct {
		name string
		body []byte // nil means no subscription; []byte{} means an empty reply.
	}{
		{"reply", []byte("ok")},
		{"empty-reply", []byte{}},
		{"no-responders", nil},
	} {
		t.Run(row.name, func(t *testing.T) {
			answers := make(chan *nats.Msg, 1)
			sub, err := requester.ChanSubscribe(reply, answers)
			require.NoError(t, err)
			defer func() { require.NoError(t, sub.Unsubscribe()) }()
			if row.body != nil {
				queries, err := responder.SubscribeSync(subject)
				require.NoError(t, err)
				t.Cleanup(func() {
					require.NoError(t, queries.Unsubscribe())
					require.NoError(t, responder.Flush())
				})
				require.NoError(t, responder.Flush())
				require.NoError(t, requester.PublishRequest(subject, reply, []byte("query")))
				query, err := queries.NextMsg(2 * time.Second)
				require.NoError(t, err)
				require.NoError(t, query.Respond(row.body))
			} else {
				require.NoError(t, requester.PublishRequest(subject, reply, []byte("query")))
			}
			// NextMsg would translate status 503 to an error; the channel gives us the frame.
			answer := testwait.Receive(t, "the raw room reply", answers)
			got := roomReplyFixture{answer.Subject, answer.Header, append([]byte{}, answer.Data...)}
			if *captureRoomReplies {
				dir := filepath.Join("testdata", "room-replies")
				require.NoError(t, os.MkdirAll(dir, 0o755))
				raw, err := json.MarshalIndent(got, "", "  ")
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(dir, row.name+".json"), append(raw, '\n'), 0o644))
				return
			}
			raw, err := os.ReadFile(filepath.Join("testdata", "room-replies", row.name+".json"))
			require.NoError(t, err)
			var want roomReplyFixture
			require.NoError(t, json.Unmarshal(raw, &want))
			require.Equal(t, want, got)

			now := time.Now()
			msg := nats.Msg{Subject: want.Subject, Header: want.Header, Data: want.Data}
			if row.body != nil {
				msg.Data = seal.seal(want.Subject, want.Data, now)
			}
			delivery, ok := replySub.verify(&msg, now)
			require.True(t, ok)
			require.Equal(t, row.body == nil, delivery.noResponders)
			if row.body != nil {
				require.Equal(t, want.Subject, delivery.message.Subject)
				require.Equal(t, row.body, delivery.message.Data)
			}
		})
	}
	t.Run("no-responders-v2.11", func(t *testing.T) {
		raw, err := os.ReadFile(filepath.Join("testdata", "room-replies", "no-responders-v2.11.json"))
		require.NoError(t, err)
		var fixture struct {
			Subject     string `json:"subject"`
			HeaderBlock string `json:"header_block"`
		}
		require.NoError(t, json.Unmarshal(raw, &fixture))
		require.Len(t, fixture.HeaderBlock, 16)
		header, err := nats.DecodeHeadersMsg([]byte(fixture.HeaderBlock))
		require.NoError(t, err)
		require.Equal(t, nats.Header{"Status": {"503"}}, header)

		msg := nats.Msg{Subject: fixture.Subject, Header: header}
		delivery, ok := replySub.verify(&msg, time.Now())
		require.True(t, ok, "the NATS 2.11 no-responders frame must be accepted")
		require.True(t, delivery.noResponders)
	})
}

func TestRoomSubjectGrammar(t *testing.T) {
	t.Parallel()
	const subject = "dispatch.rooms.a.b"
	for _, row := range []struct {
		input                   string
		subject, pattern, reply bool
	}{
		{subject, true, true, false},
		{"dispatch.rooms.doc-1.q%é", true, true, false},
		{"dispatch.rooms.a.*", false, true, false},
		{"dispatch.rooms.*.b", false, true, false},
		{"dispatch.rooms.*.*", false, true, false},
		{subject + ".CrTrSCWZi3mOIiR4gTSzNz", false, false, true},
		{"dispatch.rooms..b", false, false, false},
		{"dispatch.rooms.a.", false, false, false},
		{"dispatch.rooms.a..b", false, false, false},
		{"dispatch.rooms.a.b ", false, false, false},
		{"dispatch.rooms.a\u00a0.b", false, false, false},
		{"dispatch.rooms.a.\x00", false, false, false},
		{"dispatch.rooms.a.\u0085", false, false, false},
		{"dispatch.rooms.a\xff.b", false, false, false},
		{"dispatch.rooms.a.b\xff", false, false, false},
		{"dispatch.rooms.a.>", false, false, false},
		{"dispatch.rooms.a>.b", false, false, false},
		{"dispatch.rooms.a*.b", false, false, false},
		{"dispatch.rooms.a", false, false, false},
		{subject + ".c.d", false, false, false},
		{subject + ".*", false, false, false},
		{subject + ".>", false, false, false},
		{subject + ".", false, false, false},
		{subject + ".x ", false, false, false},
		{subject + ".\x7f", false, false, false},
		{subject + ".r\xff", false, false, false},
		{"dispatch.roomsx.a.b", false, false, false},
		{"dispatch.room.a.b", false, false, false},
		{"notifications.a.b", false, false, false},
		{"", false, false, false},
	} {
		t.Run(row.input, func(t *testing.T) {
			require.Equal(t, row.subject, validRoomSubject(row.input, false), "subject")
			require.Equal(t, row.pattern, validRoomSubject(row.input, true), "pattern")
			require.Equal(t, row.reply, validRoomReply(subject, row.input), "reply")
		})
	}
	require.False(t, validRoomReply(subject, "dispatch.rooms.a.c.r1"))
	built, err := RoomSubject("doc-1", "q%é")
	require.NoError(t, err)
	require.Equal(t, "dispatch.rooms.doc-1.q%é", built)
	built, err = RoomPattern("*", "*")
	require.NoError(t, err)
	require.Equal(t, "dispatch.rooms.*.*", built)
	_, err = RoomSubject("*", "query")
	require.ErrorIs(t, err, ErrNotRoomSubject)
	_, err = RoomSubject("doc\xff", "query")
	require.ErrorIs(t, err, ErrNotRoomSubject)
	_, err = RoomPattern("doc-1", ">")
	require.ErrorIs(t, err, ErrNotRoomSubject)
}

func TestARoomSubscriptionIsBoundAgainOnAReplacedConnection(t *testing.T) {
	t.Parallel()
	url := testnats.URL(t)
	publisher := testnats.Connect(t, url)
	t.Cleanup(publisher.Close)
	closed, replace := make(chan struct{}), make(chan struct{})
	client, err := ConnectOwningStream([]string{url}, answered(t, WithClosedHook(func() {
		select {
		case <-closed: // Later closes, including cleanup, need no hold.
		default:
			close(closed)
			select {
			case <-replace:
			case <-t.Context().Done():
			}
		}
	}))...)
	require.NoError(t, err)
	t.Cleanup(client.Close)
	rooms, err := NewRooms(client, [][]byte{make([]byte, chacha20poly1305.KeySize)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = rooms.Close() })

	const subject, stoppedSubject = "dispatch.rooms.doc-1.relay", "dispatch.rooms.doc-2.relay"
	var published, last atomic.Uint64
	started, publisherDone := make(chan error, 1), make(chan error, 1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		data := make([]byte, 1024)
		for number := uint64(1); ; number++ {
			binary.BigEndian.PutUint64(data, number)
			if err := publisher.Publish(subject, SealRoomForTest(rooms, subject, data)); err != nil {
				if number == 1 {
					started <- err
				}
				publisherDone <- err
				return
			}
			published.Store(number)
			if number == 1 {
				started <- publisher.Flush()
			}
			select {
			case <-ctx.Done():
				publisherDone <- nil
				return
			case <-ticker.C:
			}
		}
	}()
	require.NoError(t, testwait.Receive(t, "a message published before the bind", started))

	bound := RoomQueueBound{Messages: 8, Bytes: 1 << 20}
	sub, err := rooms.Subscribe(subject, bound, func(message RoomMessage) {
		number := binary.BigEndian.Uint64(message.Data)
		if previous := last.Swap(number); previous >= number {
			t.Errorf("message %d followed %d; want strictly increasing numbers", number, previous)
		}
		time.Sleep(5 * time.Millisecond) // Work on each delivery long enough to fill the queue.
	}, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, sub.Close())
		testwait.Receive(t, "the room handler to stop", sub.Done())
	})
	stopped, err := rooms.Subscribe(stoppedSubject, bound, func(RoomMessage) {}, nil)
	require.NoError(t, err)
	checkBound := func() {
		t.Helper()
		require.LessOrEqual(t, sub.PeakRetained().QueueMessages, bound.Messages)
		require.LessOrEqual(t, sub.PeakRetained().QueueBytes, bound.Bytes)
		require.LessOrEqual(t, sub.Retained().ChannelMessages, bound.Messages)
	}
	testwait.Eventually(t, "room deliveries on the original connection", func() bool {
		checkBound()
		return last.Load() >= 20
	})
	old := client.Connection()
	old.Close()
	testwait.Receive(t, "the closed connection before recovery", closed)
	require.NoError(t, stopped.Close())
	checkBound()
	close(replace)
	next := testwait.Until(t, "a replacement room connection", func() (*nats.Conn, bool) {
		checkBound()
		conn := client.Connection()
		return conn, conn != nil && conn != old
	})
	require.NoError(t, next.Flush())
	after := published.Load()
	testwait.Eventually(t, "room deliveries published after replacement", func() bool {
		checkBound()
		return last.Load() > after
	})
	cancel()
	require.NoError(t, testwait.Receive(t, "the publisher to stop", publisherDone))
	_, err = publisher.Request(stoppedSubject, nil, 2*time.Second)
	require.ErrorIs(t, err, nats.ErrNoResponders)
}

func TestASupersededRebindLeavesTheLostSignalOwed(t *testing.T) {
	t.Parallel()
	_, url := testnats.Start(t)
	old, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(old.Close)
	replacement, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(replacement.Close)
	seal, err := newRoomSeal([][]byte{make([]byte, chacha20poly1305.KeySize)})
	require.NoError(t, err)

	for _, row := range []struct {
		name      string
		conn      *nats.Conn
		supersede bool
		wantLoss  bool
	}{
		{"superseded-then-completed", old, true, true},
		{"completed-alone", old, false, true},
		{"bound-to-replacement", replacement, false, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			rooms := &Rooms{seal: seal, subs: map[*RoomSubscription]struct{}{}}
			rooms.mu.Lock()
			sub, err := rooms.subscribe("dispatch.rooms.doc-1.relay", RoomQueueBound{Messages: 1, Bytes: 1024}, row.conn, "", nil)
			rooms.mu.Unlock()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sub.Close()) })

			if row.supersede {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, rooms.rebind(ctx, replacement), errRunSuperseded)
				require.Empty(t, sub.Lost(), "a superseded rebind must not signal Lost")
			}

			require.NoError(t, rooms.rebind(t.Context(), replacement))
			if row.wantLoss {
				select {
				case <-sub.Lost():
				default:
					t.Fatal("no Lost signal after a completed rebind to the replacement")
				}
			} else {
				require.Empty(t, sub.Lost(), "a subscription made on the replacement must not signal Lost")
			}

			if row.supersede {
				require.NoError(t, rooms.rebind(t.Context(), replacement))
				require.Empty(t, sub.Lost(), "another run on the same connection must not signal Lost again")
			}
		})
	}
}

func TestRoomSeal(t *testing.T) {
	t.Parallel()
	const subject = "dispatch.rooms.doc-1.relay"
	now := time.UnixMilli(1_800_000_000_123)
	key := bytes.Repeat([]byte{1}, chacha20poly1305.KeySize)
	otherKey := bytes.Repeat([]byte{2}, chacha20poly1305.KeySize)
	makeSeal := func(keys ...[]byte) roomSeal {
		t.Helper()
		s, err := newRoomSeal(keys)
		require.NoError(t, err)
		return s
	}
	one := makeSeal(key)
	other := makeSeal(otherKey)
	rotated := makeSeal(otherKey, key)
	data := []byte("room fixture")
	wire := one.seal(subject, data, now)
	require.Len(t, wire, 49+len(data))
	require.Equal(t, byte(1), wire[0])
	require.EqualValues(t, now.UnixMilli(), binary.BigEndian.Uint64(wire[1:9]))
	require.NotEqual(t, wire, one.seal(subject, data, now), "each seal uses a fresh nonce")

	changedTime := bytes.Clone(wire)
	binary.BigEndian.PutUint64(changedTime[1:9], uint64(now.Add(time.Second).UnixMilli()))
	changedBody := bytes.Clone(wire)
	changedBody[len(changedBody)-1] ^= 1
	badVersion := bytes.Clone(wire)
	badVersion[0] = 0
	for _, row := range []struct {
		name    string
		seal    roomSeal
		subject string
		wire    []byte
		ok      bool
	}{
		{"round-trip", one, subject, wire, true},
		{"wrong-key", other, subject, wire, false},
		{"changed-subject", one, subject + "x", wire, false},
		{"changed-time", one, subject, changedTime, false},
		{"changed-ciphertext", one, subject, changedBody, false},
		{"short", one, subject, wire[:48], false},
		{"unversioned", one, subject, badVersion, false},
		{"opens-with-second-key", rotated, subject, wire, true},
		{"seals-with-first-key", other, subject, rotated.seal(subject, data, now), true},
		{"oldest", one, subject, one.seal(subject, data, now.Add(-time.Minute)), true},
		{"stale", one, subject, one.seal(subject, data, now.Add(-time.Minute-time.Millisecond)), false},
		{"newest", one, subject, one.seal(subject, data, now.Add(time.Minute)), true},
		{"future", one, subject, one.seal(subject, data, now.Add(time.Minute+time.Millisecond)), false},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, ok := row.seal.open(row.subject, row.wire, now)
			require.Equal(t, row.ok, ok)
			if row.ok {
				require.Equal(t, data, got)
			}
		})
	}
	t.Run("keys-copied", func(t *testing.T) {
		clear(key)
		clear(otherKey)
		got, ok := rotated.open(subject, wire, now)
		require.True(t, ok)
		require.Equal(t, data, got)
	})
}

func TestNewRoomsValidatesRoomKeys(t *testing.T) {
	t.Parallel()
	_, err := NewRooms(nil, nil)
	require.ErrorContains(t, err, "at least one")
	for _, size := range []int{31, 33} {
		_, err := NewRooms(nil, [][]byte{make([]byte, 32), make([]byte, size)})
		require.ErrorContains(t, err, "key 1")
	}
}

func TestRoomDeliveryVerification(t *testing.T) {
	t.Parallel()
	const request = "dispatch.rooms.doc-1.query"
	const reply = request + ".r1"
	now := time.Now()
	seal, err := newRoomSeal([][]byte{make([]byte, 32)})
	require.NoError(t, err)
	rooms := &Rooms{seal: seal}
	requestSub := RoomSubscription{rooms: rooms, pattern: reply, requestSubject: request}
	statusOnly := func() nats.Header {
		return nats.Header{"Status": {"503"}}
	}
	noResponders := func() nats.Header {
		return nats.Header{"Status": {"503"}, "Nats-Subject": {request}}
	}
	t.Run("status-only", func(t *testing.T) {
		msg := nats.Msg{Subject: reply, Header: statusOnly()}
		delivery, ok := requestSub.verify(&msg, now)
		require.True(t, ok)
		require.True(t, delivery.noResponders)
	})

	type refusal struct {
		name   string
		mutate func(*nats.Msg)
	}
	reject := func(t *testing.T, header nats.Header, mutate func(*nats.Msg)) {
		t.Helper()
		msg := nats.Msg{Subject: reply, Header: header}
		mutate(&msg)
		_, ok := requestSub.verify(&msg, now)
		require.False(t, ok)
	}
	for _, row := range []refusal{
		{"wrong-delivery-subject", func(m *nats.Msg) { m.Subject = reply + "x" }},
		{"data", func(m *nats.Msg) { m.Data = []byte("body") }},
		{"reply-address", func(m *nats.Msg) { m.Reply = reply }},
		{"extra-header", func(m *nats.Msg) { m.Header.Set("Extra", "value") }},
		{"extra-status", func(m *nats.Msg) { m.Header.Add("Status", "503") }},
		{"wrong-status", func(m *nats.Msg) { m.Header.Set("Status", "502") }},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Run("v2.11", func(t *testing.T) { reject(t, statusOnly(), row.mutate) })
			t.Run("v2.12", func(t *testing.T) { reject(t, noResponders(), row.mutate) })
		})
	}
	for _, row := range []refusal{
		{"extra-original-subject", func(m *nats.Msg) { m.Header.Add("Nats-Subject", request) }},
		{"wrong-original-subject", func(m *nats.Msg) { m.Header.Set("Nats-Subject", request+"x") }},
	} {
		t.Run(row.name, func(t *testing.T) { reject(t, noResponders(), row.mutate) })
	}

	sealed := nats.Msg{Subject: reply, Header: noResponders(), Data: seal.seal(reply, nil, now)}
	delivery, ok := requestSub.verify(&sealed, now)
	require.True(t, ok, "an authenticated empty reply is still a reply")
	require.False(t, delivery.noResponders)
	require.Empty(t, delivery.message.Data)

	sub := RoomSubscription{rooms: rooms, pattern: "dispatch.rooms.doc-1.*"}
	for _, subject := range []string{"dispatch.rooms.doc-2.query", "dispatch.rooms.doc-1.*", reply} {
		msg := nats.Msg{Subject: subject, Data: seal.seal(subject, nil, now)}
		_, ok := sub.verify(&msg, now)
		require.False(t, ok, "off-pattern subject %q", subject)
	}
	msg := nats.Msg{Subject: request, Header: noResponders()}
	_, ok = sub.verify(&msg, now)
	require.False(t, ok, "normal subscriptions do not accept the status exception")
}

// SealRoomForTest prepares a room fixture for the external connection tests.
func SealRoomForTest(rooms *Rooms, subject string, data []byte) []byte {
	return rooms.seal.seal(subject, data, time.Now())
}

// OpenRoomForTest reads a room fixture from the external connection tests' raw tap.
func OpenRoomForTest(rooms *Rooms, subject string, data []byte) ([]byte, bool) {
	return rooms.seal.open(subject, data, time.Now())
}
