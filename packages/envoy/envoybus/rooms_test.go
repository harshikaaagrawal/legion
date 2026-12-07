//go:build unix

package envoybus_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/chacha20poly1305"

	"github.com/sjawhar/envoy/envoybus"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/natscred"
	"github.com/sjawhar/envoy/testnatscallout"
)

const (
	relaySubject = "dispatch.rooms.doc-1.relay"
	querySubject = "dispatch.rooms.doc-1.query"
	ownerSubject = "dispatch.rooms.doc-1.owner"
	loadMarker   = "dispatch.rooms.marker.done"
	atOnce       = 2 * time.Second
	longRequest  = 10 * time.Second
)

var normalBound = envoybus.QueueBound{Messages: 128, Bytes: 1 << 20}

const roomStampSize = 1 + 8
const roomHeaderSize = roomStampSize + chacha20poly1305.NonceSizeX
const roomOverhead = roomHeaderSize + chacha20poly1305.Overhead

var roomKeys = [][]byte{bytes.Repeat([]byte{1}, chacha20poly1305.KeySize)}
var nextRoomKey = bytes.Repeat([]byte{2}, chacha20poly1305.KeySize)

func TestTheRoomOperationsOnDispatchsUser(t *testing.T) {
	rig := startRoomHub(t)
	t.Run("O1", rig.patterns)
	t.Run("O2", rig.echoAndOrder)
	t.Run("O3", rig.messageBound)
	t.Run("O3b", rig.heldBurst)
	// O3c measures the process heap; no other row may allocate beside it.
	t.Run("O3c", rig.memoryBound)
	t.Run("O3d", rig.twoLossSignals)
	t.Run("O3e", rig.closeCountsLoss)
	t.Run("O3f", rig.publishBeforeBind)
	t.Run("O3g", rig.publishAcrossClose)
	t.Run("O3h", rig.fullChannel)
	t.Run("O4", rig.byteBound)
	t.Run("O5", rig.overQueueBound)
	t.Run("O6", serverPayload)
	t.Run("O7", downAtStart)
	t.Run("O8", reconnectInPlace)
	t.Run("O9", rig.closeDuringHandler)
	t.Run("O10a", rig.malformedSubjects)
	t.Run("O10b", rig.outsideSubjects)
	t.Run("O10c", rig.replyTargetsAndWireControls)
	t.Run("O11", rig.isolatedRoomConnection)
	t.Run("O12", rig.closedRooms)
	t.Run("O13", closeRoomsDuringOutage)
	t.Run("R1", rig.namedReply)
	t.Run("R2", rig.deadline)
	t.Run("R3", rig.deadlineWithDrops)
	t.Run("R4", func(t *testing.T) { rig.ownerProbe(t, relaySubject, true) })
	t.Run("R5", func(t *testing.T) { rig.ownerProbe(t, "dispatch.rooms.doc-1.*", false) })
	t.Run("R6", func(t *testing.T) { rig.ownerProbe(t, ownerSubject, false) })
	t.Run("R7", rig.noDeadline)
	t.Run("R8", rig.refusedByGrant)
	t.Run("R9", rig.explicitRefusal)
	t.Run("S1", rig.jetStreamAnswersOnARoomSubject)
	t.Run("S1-Request", rig.jetStreamAnswerOnAReplySubject)
	t.Run("S2", rig.pushConsumerOnARoomSubject)
	t.Run("S2-Request", rig.unverifiedReply)
	t.Run("S3", rig.wrongKey)
	t.Run("S4", rig.staleDelivery)
	t.Run("S5", rig.rotateKeys)
	t.Run("S6", rig.streamReadHoldsNoPlaintext)
	t.Run("S7", rig.ciphertextOnWire)
	t.Run("S8", rig.invalidKeys)
	t.Run("S9", rig.verificationBeforeQueueBound)
}

type roomHub struct {
	*testnatscallout.Hub
	admin                        *nats.Conn
	dispatchToken, listenerToken string
}

func startRoomHub(t *testing.T) roomHub {
	t.Helper()
	const dispatch = "system:serviceaccount:dispatch:dispatch"
	const listener = "system:serviceaccount:example-ns:example-listener"
	now := time.Now().Truncate(time.Second)
	expires := now.Add(50 * time.Minute)
	token := func(account, file string) (string, string) {
		dir := t.TempDir()
		payload, err := json.Marshal(map[string]any{"sub": account, "iat": now.Unix(), "exp": expires.Unix()})
		require.NoError(t, err)
		encode := base64.RawURLEncoding.EncodeToString
		raw := encode([]byte(`{"alg":"none"}`)) + "." + encode(payload) + ".unsigned"
		path := filepath.Join(dir, file)
		require.NoError(t, os.WriteFile(path, []byte(raw), 0o600))
		return raw, path
	}
	dispatchRaw, dispatchFile := token(dispatch, "dispatch.token")
	listenerRaw, listenerFile := token(listener, "listener.token")
	hub := testnatscallout.Start(t, "dispatch/example-dispatch/*="+dispatch+" listener/example-hub/*="+listener,
		func(_ context.Context, raw string) (string, bool, time.Time, time.Time, error) {
			switch raw {
			case dispatchRaw:
				return dispatch, false, now, expires, nil
			case listenerRaw:
				return listener, false, now, expires, nil
			default:
				return "", false, time.Time{}, time.Time{}, fmt.Errorf("unknown test service token")
			}
		})
	admin := hub.Admin(t)
	createNotificationStream(t, admin)
	return roomHub{hub, admin, dispatchFile, listenerFile}
}

func createNotificationStream(t *testing.T, nc *nats.Conn) {
	t.Helper()
	testnats.CreateStreamOn(t, nc, nats.StreamConfig{Name: bus.Stream, Subjects: []string{"notifications.>"}})
}

func roomEnvironment(tokenFile string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		if name == bus.ServiceTokenFileEnvVar && tokenFile != "" {
			return tokenFile, true
		}
		return "", false
	}
}

func dialRooms(t *testing.T, name, url, tokenFile string) *envoybus.Rooms {
	t.Helper()
	return dialRoomsWithKeys(t, name, url, tokenFile, roomKeys)
}

func dialRoomsWithKeys(t *testing.T, name, url, tokenFile string, keys [][]byte) *envoybus.Rooms {
	t.Helper()
	r, err := envoybus.ConnectRooms(t.Name()+"/"+name, []string{url}, roomEnvironment(tokenFile), keys)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, r.Close()) })
	return r
}

func waitRoomConnection(t *testing.T, r *envoybus.Rooms) {
	t.Helper()
	testwait.Eventually(t, "the rooms connection to come up", r.Connected)
}

func (h roomHub) dispatch(t *testing.T, name string) *envoybus.Rooms {
	t.Helper()
	r := dialRooms(t, name, h.URL(), h.dispatchToken)
	waitRoomConnection(t, r)
	return r
}

func (h roomHub) listener(t *testing.T) *envoybus.Rooms {
	t.Helper()
	r := dialRooms(t, "listener", h.URL(), h.listenerToken)
	waitRoomConnection(t, r)
	return r
}

func roomTap(t *testing.T, nc *nats.Conn, subject string) *nats.Subscription {
	t.Helper()
	sub, err := nc.SubscribeSync(subject)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	require.NoError(t, nc.FlushWithContext(testwait.Context(t)))
	return sub
}

func tapMessage(t *testing.T, tap *nats.Subscription) *nats.Msg {
	t.Helper()
	msg, err := tap.NextMsgWithContext(testwait.Context(t))
	require.NoError(t, err)
	return msg
}

func noTapMessage(t *testing.T, tap *nats.Subscription, period time.Duration) {
	t.Helper()
	msg, err := tap.NextMsg(period)
	require.ErrorIs(t, err, nats.ErrTimeout, "unexpected wire delivery: %v", msg)
}

func subscribe(t *testing.T, r *envoybus.Rooms, pattern string, bound envoybus.QueueBound, handle, dropped func(envoybus.RoomMessage)) *envoybus.RoomSubscription {
	t.Helper()
	sub, err := r.Subscribe(pattern, bound, handle, dropped)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sub.Close()) })
	return sub
}

// A marker sent on the subscriber's connection reaches the admin after the server reads SUB.
func publishedAfterSubs(t *testing.T, admin *nats.Conn, r *envoybus.Rooms) {
	t.Helper()
	const marker = "dispatch.rooms.readiness.done"
	tap := roomTap(t, admin, marker)
	require.NoError(t, r.Publish(marker, []byte(t.Name())))
	require.Equal(t, t.Name(), string(tapPlaintext(t, tapMessage(t, tap))))
	require.NoError(t, tap.Unsubscribe())
}

func roomInbox(t *testing.T, r *envoybus.Rooms, subject string) (*envoybus.RoomSubscription, <-chan envoybus.RoomMessage) {
	t.Helper()
	inbox := make(chan envoybus.RoomMessage, normalBound.Messages)
	sub := subscribe(t, r, subject, normalBound, func(m envoybus.RoomMessage) { inbox <- m }, nil)
	return sub, inbox
}

func noRoomMessage(t *testing.T, inbox <-chan envoybus.RoomMessage, period time.Duration) {
	t.Helper()
	testwait.Quiet(t, "the room inbox", inbox, period,
		"room deliveries use real NATS sockets, and a marker on another subscription does not order calls on this subscription's worker")
}

func (h roomHub) patterns(t *testing.T) {
	d1, d2 := h.dispatch(t, "D1"), h.dispatch(t, "D2")
	document, err := envoybus.RoomPattern("doc-1", "*")
	require.NoError(t, err)
	kind, err := envoybus.RoomPattern("*", "relay")
	require.NoError(t, err)
	subject, err := envoybus.RoomSubject("doc-1", "relay")
	require.NoError(t, err)
	require.Equal(t, relaySubject, subject)
	_, byDocument := roomInbox(t, d1, document)
	_, byKind := roomInbox(t, d1, kind)
	_, other := roomInbox(t, d1, "dispatch.rooms.doc-2.*")
	publishedAfterSubs(t, h.admin, d1)
	data := bytes.Repeat([]byte{0, 1, 127, 255}, 256)
	require.NoError(t, d2.Publish(subject, data))
	for _, inbox := range []<-chan envoybus.RoomMessage{byDocument, byKind} {
		m := testwait.Receive(t, "the matching room publish", inbox)
		require.Equal(t, subject, m.Subject)
		require.Equal(t, data, m.Data)
		noRoomMessage(t, inbox, 100*time.Millisecond)
	}
	noRoomMessage(t, other, 100*time.Millisecond)
}

func (h roomHub) echoAndOrder(t *testing.T) {
	d1, d2 := h.dispatch(t, "D1"), h.dispatch(t, "D2")
	_, remote := roomInbox(t, d1, relaySubject)
	_, echo := roomInbox(t, d2, relaySubject)
	publishedAfterSubs(t, h.admin, d1)
	publishedAfterSubs(t, h.admin, d2)
	sendNumbers(t, d2, make([]byte, 8), 1, 50)
	for _, inbox := range []<-chan envoybus.RoomMessage{echo, remote} {
		for n := 1; n <= 50; n++ {
			m := testwait.Receive(t, fmt.Sprintf("numbered publish %d", n), inbox)
			require.Equal(t, n, number(m))
		}
	}
}

func number(m envoybus.RoomMessage) int { return int(binary.LittleEndian.Uint64(m.Data)) }

func sendNumbers(t *testing.T, r *envoybus.Rooms, data []byte, first, last int) {
	t.Helper()
	for n := first; n <= last; n++ {
		binary.LittleEndian.PutUint64(data, uint64(n))
		require.NoError(t, r.Publish(relaySubject, data))
	}
}

func roomGate(t *testing.T) (<-chan struct{}, func()) {
	t.Helper()
	gate := make(chan struct{})
	open := sync.OnceFunc(func() { close(gate) })
	// Release intentional holds before subscription cleanup, even on failure.
	context.AfterFunc(t.Context(), open)
	t.Cleanup(open)
	return gate, open
}

type roomLoad struct {
	receiver, pub *envoybus.Rooms
	sub           *envoybus.RoomSubscription
	processed     chan int
	handled       *atomic.Int32
	release       func()
	marker        <-chan envoybus.RoomMessage
}

func (h roomHub) heldHandler(t *testing.T, bound envoybus.QueueBound, dropped func(envoybus.RoomMessage)) roomLoad {
	t.Helper()
	receiver, pub := h.dispatch(t, "D1"), h.dispatch(t, "D2")
	_, marker := roomInbox(t, receiver, loadMarker)
	gate, release := roomGate(t)
	processed, handled := make(chan int, 512), new(atomic.Int32)
	sub := subscribe(t, receiver, relaySubject, bound, func(m envoybus.RoomMessage) {
		handled.Add(1)
		n := number(m)
		processed <- n
		if n == 1 {
			<-gate
		}
	}, dropped)
	publishedAfterSubs(t, h.admin, receiver)
	return roomLoad{receiver, pub, sub, processed, handled, release, marker}
}

func (l roomLoad) holdFirst(t *testing.T, data []byte) {
	t.Helper()
	sendNumbers(t, l.pub, data, 1, 1)
	require.Equal(t, 1, testwait.Receive(t, "first message to hold the handler", l.processed))
}

func (l roomLoad) passMarker(t *testing.T, pub *envoybus.Rooms) {
	t.Helper()
	require.NoError(t, pub.Publish(loadMarker, []byte("done")))
	require.Equal(t, "done", string(testwait.Receive(t, "publisher's marker on the receiving connection", l.marker).Data))
}

func (l roomLoad) pace(t *testing.T, data []byte, last int) {
	t.Helper()
	for n := 2; n <= last; n++ {
		sendNumbers(t, l.pub, data, n, n)
		testwait.WithinPolling(t, 5*time.Second, time.Millisecond, fmt.Sprintf("message %d to be handled, queued or queue-dropped", n), func() bool {
			return int(l.handled.Load())+l.sub.Retained().QueueMessages+int(l.sub.Dropped().Queue) == n
		})
	}
}

func (l roomLoad) settled(t *testing.T, sent int) (envoybus.RoomRetained, envoybus.RoomDrops) {
	t.Helper()
	read := func() (envoybus.RoomRetained, envoybus.RoomDrops, bool) {
		retained, drops := l.sub.Retained(), l.sub.Dropped()
		seen := int(l.handled.Load()) + retained.QueueMessages + int(drops.Channel+drops.Queue)
		return retained, drops, retained.ChannelMessages == 0 && seen == sent
	}
	testwait.Eventually(t, fmt.Sprintf("all %d messages to be handled, queued or dropped and the channel empty", sent), func() bool {
		_, _, ok := read()
		return ok
	})
	// The channel must stay empty and every sent message must stay accounted for.
	testwait.Span(t, 100*time.Millisecond,
		"the channel length and counts are separate reads; a NATS marker orders network delivery, not the forwarder's updates to those counts")
	retained, drops, ok := read()
	require.True(t, ok, "second reading: retained %+v, dropped %+v, handled %d, sent %d", retained, drops, l.handled.Load(), sent)
	return retained, drops
}

func requireLoss(t *testing.T, sub *envoybus.RoomSubscription, want bool) {
	t.Helper()
	select {
	case <-sub.Lost():
		require.True(t, want, "unexpected Lost signal")
	default:
		require.False(t, want, "no Lost signal")
	}
}

type numberedDrop struct {
	n       int
	subject string
}

func dropLog() (chan numberedDrop, func(envoybus.RoomMessage)) {
	log := make(chan numberedDrop, 512)
	return log, func(m envoybus.RoomMessage) { log <- numberedDrop{number(m), m.Subject} }
}

func expectDrops(t *testing.T, log <-chan numberedDrop, nums ...int) {
	t.Helper()
	for _, n := range nums {
		require.Equal(t, numberedDrop{n, relaySubject}, testwait.Receive(t, "drop callback", log))
	}
	require.Empty(t, log, "unexpected drop callback")
}

func (h roomHub) messageBound(t *testing.T) {
	log, dropped := dropLog()
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 8, Bytes: 1 << 20}, dropped)
	data := make([]byte, 1024)
	load.holdFirst(t, data)
	load.pace(t, data, 200)
	retained, drops := load.settled(t, 200)
	// Report both measurements even when the removed-bound control breaks both.
	if want := (envoybus.RoomRetained{QueueMessages: 8, QueueBytes: 8 << 10}); retained != want {
		t.Errorf("Retained() = %+v, want %+v", retained, want)
	}
	if peak := load.sub.PeakRetained(); peak.QueueMessages > 8 {
		t.Errorf("PeakRetained() = %+v, want at most 8 queued messages", peak)
	}
	require.Equal(t, envoybus.RoomDrops{Queue: 191}, drops)
	var want []int
	for n := 10; n <= 200; n++ {
		want = append(want, n)
	}
	expectDrops(t, log, want...)
	requireLoss(t, load.sub, false)
	load.release()
	for n := 2; n <= 9; n++ {
		require.Equal(t, n, testwait.Receive(t, "the next queued message", load.processed))
	}
	require.EqualValues(t, 9, load.handled.Load())
}

func heapInUse() uint64 {
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.HeapInuse
}

func (h roomHub) memoryBound(t *testing.T) {
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 8, Bytes: 1 << 20}, nil)
	data := make([]byte, 64<<10)
	load.holdFirst(t, data)
	before := heapInUse()
	load.pace(t, data, 200)
	_, drops := load.settled(t, 200)
	require.Zero(t, drops.Channel)
	after := heapInUse()
	require.Less(t, after, before+4<<20, "HeapInuse before %d B, after %d B", before, after)
}

func heldDrops(t *testing.T, numbers ...int) (chan numberedDrop, func(envoybus.RoomMessage), map[int]func()) {
	t.Helper()
	log, record := dropLog()
	gates, release := make(map[int]<-chan struct{}, len(numbers)), make(map[int]func(), len(numbers))
	for _, n := range numbers {
		gates[n], release[n] = roomGate(t)
	}
	return log, func(m envoybus.RoomMessage) {
		record(m)
		if gate := gates[number(m)]; gate != nil {
			<-gate
		}
	}, release
}

func (h roomHub) prepareHeldDrop(t *testing.T, bound int, next ...int) (roomLoad, []byte, chan numberedDrop, map[int]func()) {
	t.Helper()
	blocked := bound + 2
	log, dropped, release := heldDrops(t, append([]int{blocked}, next...)...)
	load := h.heldHandler(t, envoybus.QueueBound{Messages: bound, Bytes: 1 << 20}, dropped)
	data := make([]byte, 1024)
	load.holdFirst(t, data)
	load.pace(t, data, blocked)
	require.Equal(t, numberedDrop{blocked, relaySubject}, testwait.Receive(t, "the first queued drop to hold forwarding", log))
	return load, data, log, release
}

func (h roomHub) heldBurst(t *testing.T) {
	load, data, log, release := h.prepareHeldDrop(t, 8)
	sendNumbers(t, load.pub, data, 11, 60)
	load.passMarker(t, load.pub)
	release[10]()
	_, drops := load.settled(t, 60)
	require.Equal(t, envoybus.RoomDrops{Queue: 9, Channel: 42}, drops)
	requireLoss(t, load.sub, true)
	expectDrops(t, log, 11, 12, 13, 14, 15, 16, 17, 18)
	require.LessOrEqual(t, load.sub.PeakRetained().QueueMessages, 8)
}

func (h roomHub) twoLossSignals(t *testing.T) {
	load, data, log, release := h.prepareHeldDrop(t, 1, 4)
	sendNumbers(t, load.pub, data, 4, 6)
	load.passMarker(t, load.pub)
	release[3]()
	require.Equal(t, numberedDrop{4, relaySubject}, testwait.Receive(t, "drop of message 4 to hold forwarding again", log))
	require.EqualValues(t, 2, load.sub.Dropped().Channel)
	requireLoss(t, load.sub, true)
	sendNumbers(t, load.pub, data, 7, 8)
	load.passMarker(t, load.pub)
	release[4]()
	_, drops := load.settled(t, 8)
	require.Equal(t, envoybus.RoomDrops{Channel: 3, Queue: 3}, drops)
	requireLoss(t, load.sub, true)
	expectDrops(t, log, 7)
}

func (h roomHub) closeCountsLoss(t *testing.T) {
	load, data, _, release := h.prepareHeldDrop(t, 1)
	sendNumbers(t, load.pub, data, 4, 6)
	load.passMarker(t, load.pub)
	require.NoError(t, load.sub.Close())
	require.EqualValues(t, 2, load.sub.Dropped().Channel)
	requireLoss(t, load.sub, true)
	release[3]()
}

func (h roomHub) publishBeforeBind(t *testing.T) {
	receiver, pub := h.dispatch(t, "D1"), h.dispatch(t, "D2")
	tap := roomTap(t, h.admin, relaySubject)
	started, sent := make(chan error, 1), make(chan error, 1)
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		data := make([]byte, 1024)
		for n := 1; n <= 500; n++ {
			if n > 1 {
				select {
				case <-t.Context().Done():
					return
				case <-ticker.C:
				}
			}
			binary.LittleEndian.PutUint64(data, uint64(n))
			err := pub.Publish(relaySubject, data)
			if n == 1 {
				started <- err
			}
			if err != nil {
				sent <- err
				return
			}
		}
		sent <- nil
	}()
	require.NoError(t, testwait.Receive(t, "publisher to begin before subscribing", started))
	first := tapMessage(t, tap)
	require.EqualValues(t, 1, binary.LittleEndian.Uint64(tapPlaintext(t, first)))
	require.NoError(t, tap.Unsubscribe())
	got := make(chan int, 500)
	sub := subscribe(t, receiver, relaySubject, envoybus.QueueBound{Messages: 8, Bytes: 1 << 20}, func(m envoybus.RoomMessage) {
		got <- number(m)
		<-time.After(5 * time.Millisecond) // The handler is intentionally slower than the publisher.
	}, nil)
	publishedAfterSubs(t, h.admin, receiver)
	last := 0
	check := func(n int) {
		t.Helper()
		require.Greater(t, n, last, "handler numbers increase without duplicates")
		last = n
		require.LessOrEqual(t, sub.PeakRetained().QueueMessages, 8)
		require.LessOrEqual(t, sub.Retained().ChannelMessages, 8)
	}
	testwait.Eventually(t, "the publisher to finish and the handler to see room traffic", func() bool {
		for len(got) != 0 {
			check(<-got)
		}
		select {
		case err := <-sent:
			require.NoError(t, err)
			return true
		default:
			return false
		}
	})
	require.Positive(t, last)
	require.NoError(t, sub.Close())
	testwait.Receive(t, "the handler to finish", sub.Done())
	for len(got) != 0 {
		check(<-got)
	}
}

func (h roomHub) publishAcrossClose(t *testing.T) {
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 8, Bytes: 1 << 20}, nil)
	data := make([]byte, 1024)
	load.holdFirst(t, data)
	sendNumbers(t, load.pub, data, 2, 100)
	load.passMarker(t, load.pub)
	retained, drops := load.settled(t, 100)
	require.Equal(t, 8, retained.QueueMessages)
	require.EqualValues(t, 91, drops.Channel+drops.Queue)
	pub := h.dispatch(t, "close-racer")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	first, finished := make(chan error, 1), make(chan error, 1)
	go func() {
		for n := 101; ctx.Err() == nil; n++ {
			binary.LittleEndian.PutUint64(data, uint64(n))
			err := pub.Publish(relaySubject, data)
			if n == 101 {
				first <- err
			}
			if err != nil {
				finished <- err
				return
			}
		}
		finished <- nil
	}()
	require.NoError(t, testwait.Receive(t, "second publisher to start", first))
	require.NoError(t, load.sub.Close())
	cutoff := load.sub.Dropped()
	stop()
	require.NoError(t, testwait.Receive(t, "second publisher to finish", finished))
	load.release()
	testwait.Receive(t, "the held handler to finish", load.sub.Done())
	testwait.Span(t, 200*time.Millisecond,
		"Done waits for the handler, not the forwarder; the subscription exposes no forwarder completion signal, and no later publish reaches the unsubscribed worker")
	require.Equal(t, cutoff, load.sub.Dropped())
	require.GreaterOrEqual(t, cutoff.Channel+cutoff.Queue, uint64(91))
	require.EqualValues(t, 1, load.handled.Load(), "no handler call starts after Close")
}

func (h roomHub) fullChannel(t *testing.T) {
	load, data, _, release := h.prepareHeldDrop(t, 8)
	sendNumbers(t, load.pub, data, 11, 18)
	load.passMarker(t, load.pub)
	require.Equal(t, 8, load.sub.Retained().ChannelMessages)
	testwait.Span(t, 100*time.Millisecond,
		"the channel length is a snapshot, and the NATS marker confirms delivery but cannot show that the held forwarder stays stopped between reads")
	require.Equal(t, 8, load.sub.Retained().ChannelMessages)
	sendNumbers(t, load.pub, data, 19, 20)
	load.passMarker(t, load.pub)
	release[10]()
	_, drops := load.settled(t, 20)
	require.EqualValues(t, 2, drops.Channel)
	requireLoss(t, load.sub, true)
}

func (h roomHub) byteBound(t *testing.T) {
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 100, Bytes: 4 << 10}, nil)
	data := make([]byte, 1024)
	load.holdFirst(t, data)
	sendNumbers(t, load.pub, data, 2, 50)
	retained, drops := load.settled(t, 50)
	require.Equal(t, 4<<10, retained.QueueBytes)
	require.Equal(t, 4<<10, load.sub.PeakRetained().QueueBytes)
	require.Equal(t, envoybus.RoomDrops{Queue: 45}, drops)
}

func (h roomHub) overQueueBound(t *testing.T) {
	log, dropped := dropLog()
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 8, Bytes: 512}, dropped)
	sendNumbers(t, load.pub, make([]byte, 1024), 1, 1)
	load.passMarker(t, load.pub)
	expectDrops(t, log, 1)
	require.Equal(t, envoybus.RoomDrops{Queue: 1}, load.sub.Dropped())
	require.Zero(t, load.handled.Load())
	require.Zero(t, load.sub.PeakRetained().QueueMessages)
}

func serverPayload(t *testing.T) {
	_, url := testnats.StartConfig(t, "max_payload: 4096", nil, true)
	admin, err := testnats.ConnectSeed(t, url, "")
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	tap := roomTap(t, admin, relaySubject)
	r := dialRooms(t, "payload", url, "")
	waitRoomConnection(t, r)
	require.EqualValues(t, 4096-roomOverhead, r.MaxPayload())
	oversize := r.Publish(relaySubject, make([]byte, r.MaxPayload()+1))
	require.ErrorIs(t, oversize, bus.ErrTooLarge)
	require.ErrorIs(t, oversize, envoybus.ErrTooLarge)
	data := bytes.Repeat([]byte{42}, int(r.MaxPayload()))
	require.NoError(t, r.Publish(relaySubject, data))
	wire := tapMessage(t, tap)
	require.Len(t, wire.Data, 4096)
	require.Equal(t, data, tapPlaintext(t, wire), "oversized body was not sent")
	publishedAfterSubs(t, admin, r)
	pending, _, err := tap.Pending()
	require.NoError(t, err)
	require.Zero(t, pending)
}

func downAtStart(t *testing.T) {
	h := startRoomHub(t)
	h.StopServer(t)
	start := time.Now()
	r := dialRooms(t, "offline", h.URL(), h.dispatchToken)
	require.WithinDuration(t, start, time.Now(), atOnce)
	require.False(t, r.Connected())
	require.Zero(t, r.MaxPayload())
	require.ErrorIs(t, r.Publish(relaySubject, nil), envoybus.ErrReconnecting)
	result := requestRoom(t, r, relaySubject, nil, normalBound, longRequest, finishReply)
	require.ErrorIs(t, result.err, bus.ErrReconnecting)
	require.ErrorIs(t, result.err, envoybus.ErrReconnecting)
	require.NotErrorIs(t, result.err, envoybus.ErrNoResponders)
	require.Less(t, result.elapsed, atOnce)
	sub, inbox := roomInbox(t, r, relaySubject)
	changed := r.ConnectionChanged()
	h.StartServer(t)
	testwait.Receive(t, "ConnectionChanged after the first connection", changed)
	waitRoomConnection(t, r)
	testwait.Receive(t, "the pre-connect subscription to be bound", sub.Lost())
	testwait.Eventually(t, "the hub's admin to reconnect", h.admin.IsConnected)
	publishedAfterSubs(t, h.admin, r)
	require.NoError(t, h.dispatch(t, "publisher").Publish(relaySubject, []byte("after first connection")))
	require.Equal(t, "after first connection", string(testwait.Receive(t, "publish on the subscription made while down", inbox).Data))
}

func reconnectInPlace(t *testing.T) {
	h := startRoomHub(t)
	r := h.dispatch(t, "receiver")
	sub, inbox := roomInbox(t, r, relaySubject)
	publishedAfterSubs(t, h.admin, r)
	require.NoError(t, r.Publish(relaySubject, []byte("before")))
	require.Equal(t, "before", string(testwait.Receive(t, "publish before the outage", inbox).Data))
	changed := r.ConnectionChanged()
	h.StopServer(t)
	testwait.Receive(t, "ConnectionChanged on disconnect", changed)
	require.False(t, r.Connected())
	changed = r.ConnectionChanged()
	h.StartServer(t)
	testwait.Receive(t, "ConnectionChanged on reconnect", changed)
	waitRoomConnection(t, r)
	testwait.Receive(t, "the reconnected subscription to signal possible loss", sub.Lost())
	testwait.Eventually(t, "the hub's admin to reconnect", h.admin.IsConnected)
	publishedAfterSubs(t, h.admin, r)
	require.NoError(t, h.dispatch(t, "publisher").Publish(relaySubject, []byte("after")))
	require.Equal(t, "after", string(testwait.Receive(t, "publish after the reconnect", inbox).Data))
	noRoomMessage(t, inbox, 100*time.Millisecond)
}

func (h roomHub) closeDuringHandler(t *testing.T) {
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 8, Bytes: 1 << 20}, nil)
	data := make([]byte, 1024)
	load.holdFirst(t, data)
	load.pace(t, data, 2)
	closed := make(chan error, 1)
	go func() { closed <- load.sub.Close() }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(atOnce):
		t.Fatal("Close did not return while the handler was held")
	}
	select {
	case <-load.sub.Done():
		t.Fatal("Done closed while the handler was held")
	default:
	}
	load.release()
	testwait.Receive(t, "the last room handler to return", load.sub.Done())
	require.EqualValues(t, 1, load.handled.Load())
	// The server reads the unsubscribe before the marker and the independent request.
	publishedAfterSubs(t, h.admin, load.receiver)
	result := requestRoom(t, load.pub, relaySubject, nil, normalBound, longRequest, finishReply)
	require.ErrorIs(t, result.err, envoybus.ErrNoResponders)
	require.Less(t, result.elapsed, atOnce)
}

type roomOperation struct {
	name string
	call func(*envoybus.Rooms, string) error
}

func subjectOperations(t *testing.T) []roomOperation {
	t.Helper()
	return []roomOperation{
		{"Publish", func(r *envoybus.Rooms, subject string) error { return r.Publish(subject, []byte("bad")) }},
		{"Subscribe", func(r *envoybus.Rooms, subject string) error {
			sub, err := r.Subscribe(subject, normalBound, func(envoybus.RoomMessage) {}, nil)
			if sub != nil {
				t.Cleanup(func() { _ = sub.Close() })
			}
			return err
		}},
		{"Request", func(r *envoybus.Rooms, subject string) error {
			return requestRoom(t, r, subject, []byte("bad"), normalBound, longRequest, finishReply).err
		}},
		{"Reply", func(r *envoybus.Rooms, subject string) error {
			return r.Reply(envoybus.RoomMessage{Subject: subject}, []byte("bad"))
		}},
	}
}

func (h roomHub) recordedRooms(t *testing.T) (*envoybus.Rooms, *roomWire) {
	t.Helper()
	recorder := recordRoomWire(t, h.URL())
	r := dialRooms(t, "recorded", recorder.url, h.dispatchToken)
	waitRoomConnection(t, r)
	return r, recorder
}

func writeWireMarker(t *testing.T, r *envoybus.Rooms, marker string) {
	t.Helper()
	require.NoError(t, r.Publish(wireMarker, []byte(marker)))
}

func noCommandsFor(t *testing.T, frames []roomFrame, targets ...string) {
	t.Helper()
	for _, frame := range frames {
		for _, subject := range targets {
			require.False(t, frame.subject == subject || strings.HasPrefix(frame.subject, subject+"."),
				"%s %q on the wire for refused subject %q", frame.command, frame.subject, subject)
		}
	}
}

func (h roomHub) malformedSubjects(t *testing.T) {
	r, recorder := h.recordedRooms(t)
	malformed := []string{
		"dispatch.rooms..b", "dispatch.rooms.a.", "dispatch.rooms.a..b", "dispatch.rooms.a.b ",
		"dispatch.rooms.a\u00a0.b", "dispatch.rooms.a.\x00", "dispatch.rooms.a.\u0085", "",
		"dispatch.rooms.a.>", "dispatch.rooms.a>.b", "dispatch.rooms.a*.b",
		"dispatch.rooms.a.b.*", "dispatch.rooms.a.b.>", "dispatch.rooms.a.b.",
		"dispatch.rooms.a.b.x ", "dispatch.rooms.a.b.\x7f",
		"dispatch.rooms.a\xff.b", "dispatch.rooms.a.b\xff", "dispatch.rooms.a.b.r\xff",
	}
	wildcards := []string{"dispatch.rooms.a.*", "dispatch.rooms.*.b", "dispatch.rooms.*.*"}
	writeWireMarker(t, r, "start")
	for _, op := range subjectOperations(t) {
		for _, subject := range malformed {
			require.ErrorIs(t, op.call(r, subject), envoybus.ErrNotRoomSubject, "%s(%q)", op.name, subject)
		}
		if op.name != "Subscribe" {
			for _, subject := range wildcards {
				require.ErrorIs(t, op.call(r, subject), envoybus.ErrNotRoomSubject, "%s(%q)", op.name, subject)
			}
		}
	}
	writeWireMarker(t, r, "end")
	frames := recorder.betweenMarkers(t, 1)
	// In particular, a subject with a space may have been split into several
	// protocol tokens; reject its on-wire tokens as well as the input spelling.
	noCommandsFor(t, frames, malformed...)
	noCommandsFor(t, frames, wildcards...)
	noCommandsFor(t, frames, "dispatch.rooms.a.b", "dispatch.rooms.a.b.x")
}

func (h roomHub) watchSubjects(t *testing.T, subjects ...string) <-chan *nats.Msg {
	t.Helper()
	inbox := make(chan *nats.Msg, 32)
	for _, subject := range subjects {
		sub, err := h.admin.ChanSubscribe(subject, inbox)
		require.NoError(t, err)
		t.Cleanup(func() { _ = sub.Unsubscribe() })
	}
	require.NoError(t, h.admin.FlushWithContext(testwait.Context(t)))
	return inbox
}

func noAdminMessage(t *testing.T, inbox <-chan *nats.Msg) {
	t.Helper()
	testwait.Quiet(t, "the admin's subject taps", inbox, time.Second,
		"admin delivery uses real NATS sockets; the recorder's end marker neither waits for those deliveries nor rules out a delayed send")
}

func (h roomHub) outsideSubjects(t *testing.T) {
	r, recorder := h.recordedRooms(t)
	outside := []string{"notifications.team.x", "dispatch.roomsx.a.b", "dispatch.room.a.b", "dispatch.rooms.a"}
	publishOnly := []string{"dispatch.rooms.a.b.c", "dispatch.rooms.a.b.c.d"}
	inbox := h.watchSubjects(t, append(slices.Clone(outside), publishOnly...)...)
	writeWireMarker(t, r, "start")
	for _, op := range subjectOperations(t) {
		for _, subject := range outside {
			require.ErrorIs(t, op.call(r, subject), envoybus.ErrNotRoomSubject, "%s(%q)", op.name, subject)
		}
		if op.name == "Publish" {
			for _, subject := range publishOnly {
				require.ErrorIs(t, op.call(r, subject), envoybus.ErrNotRoomSubject, "%s(%q)", op.name, subject)
			}
		}
	}
	writeWireMarker(t, r, "end")
	frames := recorder.betweenMarkers(t, 1)
	noCommandsFor(t, frames, outside...)
	noCommandsFor(t, frames, publishOnly...)
	noAdminMessage(t, inbox)
}

func (h roomHub) replyTargetsAndWireControls(t *testing.T) {
	// Make a new subject-taking method fail this test until it has a row.
	var covered, methods []string
	for _, op := range subjectOperations(t) {
		covered = append(covered, op.name)
	}
	typ := reflect.TypeFor[*envoybus.Rooms]()
	for i := range typ.NumMethod() {
		m := typ.Method(i)
		for j := 1; j < m.Type.NumIn(); j++ {
			a := m.Type.In(j)
			if a == reflect.TypeFor[string]() || a == reflect.TypeFor[envoybus.RoomMessage]() {
				methods = append(methods, m.Name)
				break
			}
		}
	}
	require.ElementsMatch(t, covered, methods)
	r, recorder := h.recordedRooms(t)
	sub, requests := roomInbox(t, r, querySubject)
	publishedAfterSubs(t, h.admin, r)
	targets := []string{"notifications.team.x", relaySubject}
	inbox := h.watchSubjects(t, targets...)
	writeWireMarker(t, r, "start")
	for _, target := range targets {
		wire := sealRoomFixture(t, querySubject, []byte(target), time.Now())
		require.NoError(t, h.admin.PublishRequest(querySubject, target, wire))
		msg := testwait.Receive(t, "the fixture request with an invalid reply target", requests)
		require.Equal(t, target, string(msg.Data))
		require.ErrorIs(t, r.Reply(msg, []byte("bad")), envoybus.ErrNotRoomSubject, "reply target %q", target)
	}
	writeWireMarker(t, r, "end")
	noCommandsFor(t, recorder.betweenMarkers(t, 1), targets...)
	noAdminMessage(t, inbox)
	require.NoError(t, sub.Close())

	responder := h.dispatch(t, "wire-control-responder")
	answers := make(chan error, 1)
	subscribe(t, responder, querySubject, normalBound, func(m envoybus.RoomMessage) {
		answers <- responder.Reply(m, []byte("control"))
	}, nil)
	publishedAfterSubs(t, h.admin, responder)
	writeWireMarker(t, r, "start")
	roomInbox(t, r, "dispatch.rooms.doc-1.*")
	result := requestRoom(t, r, querySubject, nil, normalBound, longRequest, finishReply)
	require.NoError(t, result.err)
	require.Equal(t, []string{"control"}, result.bodies)
	require.NoError(t, testwait.Receive(t, "the wire control responder to publish", answers))
	writeWireMarker(t, r, "end")
	frames := recorder.betweenMarkers(t, 2)
	require.Contains(t, frames, roomFrame{command: "SUB", subject: "dispatch.rooms.doc-1.*"})
	replySub := slices.ContainsFunc(frames, func(f roomFrame) bool {
		token, ok := strings.CutPrefix(f.subject, querySubject+".")
		return f.command == "SUB" && ok && token != "" && !strings.Contains(token, ".")
	})
	require.True(t, replySub, "request reply SUB missing from %v", frames)
	require.Contains(t, frames, roomFrame{command: "PUB", subject: querySubject})

	raw, err := os.ReadFile(h.dispatchToken)
	require.NoError(t, err)
	nc, err := nats.Connect(recorder.url, nats.UserInfo(natscred.ServiceUser, string(raw)))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	_, err = nc.SubscribeSync("notifications.team.x")
	require.NoError(t, err)
	require.NoError(t, nc.Publish("notifications.team.y", []byte("raw control")))
	require.NoError(t, nc.FlushWithContext(testwait.Context(t)))
	require.True(t, slices.ContainsFunc(recorder.read(), func(frames []roomFrame) bool {
		return slices.Contains(frames, roomFrame{command: "SUB", subject: "notifications.team.x"}) &&
			slices.Contains(frames, roomFrame{command: "PUB", subject: "notifications.team.y"})
	}), "raw wire control did not record both commands on one connection")
}

func (h roomHub) isolatedRoomConnection(t *testing.T) {
	load, data, _, release := h.prepareHeldDrop(t, 8)
	listener := h.listener(t)
	const core = "notifications.team.x"
	tap := roomTap(t, h.admin, relaySubject)
	// Use another file for the token of the non-room client, too.
	raw, err := os.ReadFile(h.dispatchToken)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "core.token")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	client, err := bus.Connect([]string{h.URL()}, bus.WithName(t.Name()+"/core"), bus.WithEnvironment(roomEnvironment(path)))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	start := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		<-start
		ctx := testwait.Context(t)
		for n := range 100 {
			err := client.PublishCoreContext(ctx, core, contracts.Envelope{EventID: fmt.Sprint(n), Topic: core})
			if err != nil {
				done <- fmt.Errorf("core publication %d: %w", n+1, err)
				return
			}
		}
		done <- nil
	}()
	close(start)
	sendNumbers(t, load.pub, data, 11, 60)
	load.passMarker(t, load.pub)
	// Core NATS reports permission errors asynchronously. A listener publish
	// looks accepted locally, but must not reach the admin.
	require.NoError(t, listener.Publish(relaySubject, []byte("denied listener")))
	h.waitForPublishRefusal(t, relaySubject)
	release[10]()
	_, drops := load.settled(t, 60)
	require.Equal(t, envoybus.RoomDrops{Queue: 9, Channel: 42}, drops)
	require.NoError(t, testwait.Receive(t, "all 100 core publishes to confirm", done))
	for n := 11; n <= 60; n++ {
		require.Len(t, tapMessage(t, tap).Data, 1024+roomOverhead)
	}
	noTapMessage(t, tap, 100*time.Millisecond)
}

func (h roomHub) closedRooms(t *testing.T) {
	r := h.dispatch(t, "closed")
	_, inbox := roomInbox(t, r, relaySubject)
	publishedAfterSubs(t, h.admin, r)
	wire := sealRoomFixture(t, relaySubject, []byte("reply after close"), time.Now())
	require.NoError(t, h.admin.PublishRequest(relaySubject, relaySubject+".r1", wire))
	request := testwait.Receive(t, "the admin's request on the rooms subscription", inbox)

	silent := roomTap(t, h.admin, querySubject)
	ctx := testwait.Context(t)
	result := make(chan error, 1)
	go func() {
		_, err := r.Request(ctx, querySubject, []byte("wait for close"), normalBound, readMore)
		result <- err
	}()
	require.Equal(t, "wait for close", string(tapPlaintext(t, tapMessage(t, silent))))

	require.NoError(t, r.Close())
	assertRoomsClosed(t, testwait.Receive(t, "the in-flight Request to return after Close", result), "in-flight Request")
	for _, op := range subjectOperations(t) {
		assertRoomsClosed(t, op.call(r, querySubject), op.name)
	}
	assertRoomsClosed(t, r.Reply(request, nil), "Reply with a received request")
	require.NoError(t, r.Close())
}

func closeRoomsDuringOutage(t *testing.T) {
	h := startRoomHub(t)
	r := h.dispatch(t, "closed-during-outage")
	h.StopServer(t)
	testwait.Eventually(t, "the rooms connection to go down", func() bool { return !r.Connected() })

	assert.NoError(t, r.Close(), "first Close during the outage")
	assert.NoError(t, r.Close(), "second Close")
	assertRoomsClosed(t, r.Publish(relaySubject, nil), "Publish after closing during the outage")
}

func assertRoomsClosed(t *testing.T, err error, operation string) {
	t.Helper()
	assert.ErrorIs(t, err, envoybus.ErrClosed, operation)
	assert.NotErrorIs(t, err, envoybus.ErrReconnecting, operation)
}

type roomResult struct {
	replies envoybus.Replies
	err     error
	bodies  []string
	elapsed time.Duration
}

func finishReply(envoybus.RoomMessage) bool { return true }
func readMore(envoybus.RoomMessage) bool    { return false }

func requestRoom(t *testing.T, r *envoybus.Rooms, subject string, body []byte, bound envoybus.QueueBound, timeout time.Duration, each func(envoybus.RoomMessage) bool) roomResult {
	t.Helper()
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	var bodies []string
	replies, err := r.Request(ctx, subject, body, bound, func(m envoybus.RoomMessage) bool {
		bodies = append(bodies, string(m.Data))
		return each(m)
	})
	return roomResult{replies, err, bodies, time.Since(start)}
}

func requireDeadline(t *testing.T, result roomResult, timeout time.Duration) {
	t.Helper()
	require.ErrorIs(t, result.err, context.DeadlineExceeded)
	require.NotErrorIs(t, result.err, envoybus.ErrNoResponders)
	require.GreaterOrEqual(t, result.elapsed, timeout)
	require.Less(t, result.elapsed, timeout+time.Second)
}

func (h roomHub) replyWhen(t *testing.T, answer string, gate <-chan struct{}) (<-chan envoybus.RoomMessage, <-chan error) {
	t.Helper()
	r := h.dispatch(t, "responder-"+answer)
	seen, replied := make(chan envoybus.RoomMessage, 1), make(chan error, 1)
	subscribe(t, r, querySubject, normalBound, func(m envoybus.RoomMessage) {
		seen <- m
		if gate != nil {
			<-gate
		}
		replied <- r.Reply(m, []byte(answer))
	}, nil)
	publishedAfterSubs(t, h.admin, r)
	return seen, replied
}

func (h roomHub) namedReply(t *testing.T) {
	requester := h.dispatch(t, "requester")
	b, releaseB := roomGate(t)
	c, releaseC := roomGate(t)
	aBody, aReply := h.replyWhen(t, "A", nil)
	bBody, bReply := h.replyWhen(t, "B", b)
	cBody, cReply := h.replyWhen(t, "C", c)
	tap := roomTap(t, h.admin, querySubject+".*")
	body := bytes.Repeat([]byte{0, 127, 255}, 1024)
	seen := make(chan string, 3)
	result := make(chan roomResult, 1)
	go func() {
		result <- requestRoom(t, requester, querySubject, body, normalBound, longRequest, func(m envoybus.RoomMessage) bool {
			answer := string(m.Data)
			seen <- answer
			return answer == "B"
		})
	}()
	require.Equal(t, "A", testwait.Receive(t, "each to receive A before B answers", seen))
	first := tapMessage(t, tap)
	require.Equal(t, "A", string(tapPlaintext(t, first)))
	token, ok := strings.CutPrefix(first.Subject, querySubject+".")
	require.True(t, ok && token != "" && !strings.Contains(token, "."), "reply subject %s", first.Subject)
	releaseB()
	got := testwait.Receive(t, "Request to return on B", result)
	require.NoError(t, got.err)
	require.Less(t, got.elapsed, atOnce)
	require.Equal(t, []string{"A", "B"}, got.bodies)
	require.Equal(t, envoybus.Replies{Read: 2}, got.replies)
	for _, received := range []<-chan envoybus.RoomMessage{aBody, bBody, cBody} {
		m := testwait.Receive(t, "each responder to receive the query body", received)
		require.Equal(t, querySubject, m.Subject)
		require.Equal(t, body, m.Data)
	}
	releaseC()
	for _, replied := range []<-chan error{aReply, bReply, cReply} {
		require.NoError(t, testwait.Receive(t, "each responder to send its reply", replied))
	}
	var late []string
	for range 2 {
		late = append(late, string(tapPlaintext(t, tapMessage(t, tap))))
	}
	require.Equal(t, []string{"B", "C"}, late)
	require.NoError(t, tap.Unsubscribe())
	require.NoError(t, h.admin.FlushWithContext(testwait.Context(t)))

	// The requester's publish after Request returns reaches the admin only
	// after the server has read the reply subscription's UNSUB.
	publishedAfterSubs(t, h.admin, requester)
	_, err := h.admin.RequestWithContext(testwait.Context(t), first.Subject, []byte("probe"))
	require.ErrorIs(t, err, nats.ErrNoResponders)
}

func (h roomHub) deadline(t *testing.T) {
	r := h.dispatch(t, "requester")
	var sends []<-chan error
	for _, name := range []string{"A", "B", "C"} {
		_, sent := h.replyWhen(t, name, nil)
		sends = append(sends, sent)
	}
	const timeout = time.Second
	result := requestRoom(t, r, querySubject, nil, normalBound, timeout, readMore)
	requireDeadline(t, result, timeout)
	require.Equal(t, envoybus.Replies{Read: 3}, result.replies)
	require.ElementsMatch(t, []string{"A", "B", "C"}, result.bodies)
	for _, sent := range sends {
		require.NoError(t, testwait.Receive(t, "the responder to publish", sent))
	}
}

func (h roomHub) deadlineWithDrops(t *testing.T) {
	r := h.dispatch(t, "requester")
	_, marker := roomInbox(t, r, loadMarker)
	publishedAfterSubs(t, h.admin, r)
	_, aReply := h.replyWhen(t, "A", nil)
	b := h.dispatch(t, "responder-B")
	_, requests := roomInbox(t, b, querySubject)
	publishedAfterSubs(t, h.admin, b)
	gate, release := roomGate(t)
	held := make(chan struct{}, 1)
	result := make(chan roomResult, 1)
	const timeout = 2 * time.Second
	go func() {
		result <- requestRoom(t, r, querySubject, nil, envoybus.QueueBound{Messages: 1, Bytes: 1 << 20}, timeout,
			func(m envoybus.RoomMessage) bool {
				if string(m.Data) == "A" {
					held <- struct{}{}
					<-gate
				}
				return false
			})
	}()
	testwait.Receive(t, "each to hold A's reply", held)
	require.NoError(t, testwait.Receive(t, "A to send its reply", aReply))
	request := testwait.Receive(t, "B to receive the request", requests)
	for range 4 {
		require.NoError(t, b.Reply(request, []byte("B")))
	}
	require.NoError(t, b.Publish(loadMarker, []byte("done")))
	require.Equal(t, "done", string(testwait.Receive(t, "B's marker on the requester", marker).Data))
	release()
	got := testwait.Receive(t, "Request's deadline after dropping replies", result)
	requireDeadline(t, got, timeout)
	require.ErrorIs(t, got.err, envoybus.ErrRepliesDropped)
	dropCount := got.replies.Dropped.Queue + got.replies.Dropped.Channel
	require.Positive(t, dropCount)
	require.EqualValues(t, 5, uint64(got.replies.Read)+dropCount)
	require.Equal(t, "A", got.bodies[0])
}

func (h roomHub) ownerProbe(t *testing.T, pattern string, noResponders bool) {
	member := h.dispatch(t, "member")
	_, inbox := roomInbox(t, member, pattern)
	publishedAfterSubs(t, h.admin, member)
	requester := h.dispatch(t, "requester")
	timeout := time.Second
	if noResponders {
		timeout = longRequest
	}
	result := requestRoom(t, requester, ownerSubject, []byte("probe"), normalBound, timeout, readMore)
	require.Zero(t, result.replies.Read)
	if noResponders {
		require.ErrorIs(t, result.err, envoybus.ErrNoResponders)
		require.Less(t, result.elapsed, atOnce)
		require.Empty(t, inbox)
		return
	}
	requireDeadline(t, result, timeout)
	require.Equal(t, "probe", string(testwait.Receive(t, "the silent subscriber to receive the owner probe", inbox).Data))
}

func (h roomHub) noDeadline(t *testing.T) {
	r := h.dispatch(t, "requester")
	tap := roomTap(t, h.admin, querySubject)
	_, err := r.Request(context.Background(), querySubject, []byte("not sent"), normalBound, finishReply)
	require.ErrorIs(t, err, envoybus.ErrNoDeadline)
	publishedAfterSubs(t, h.admin, r)
	noTapMessage(t, tap, time.Second)

	t.Run("nil callback", func(t *testing.T) {
		h.replyWhen(t, "unexpected", nil) // Force a real reply if Request sends.
		ctx, cancel := context.WithTimeout(t.Context(), longRequest)
		defer cancel()
		_, err := r.Request(ctx, querySubject, []byte("not sent"), normalBound, nil)
		require.EqualError(t, err, "bus: room request requires a callback")
		publishedAfterSubs(t, h.admin, r)
		noTapMessage(t, tap, time.Second)
	})
}

func (h roomHub) refusedByGrant(t *testing.T) {
	r := h.listener(t)
	const timeout = time.Second
	result := requestRoom(t, r, querySubject, nil, normalBound, timeout, readMore)
	h.waitForPublishRefusal(t, querySubject)
	requireDeadline(t, result, timeout)
	require.Zero(t, result.replies.Read)
}

func (h roomHub) explicitRefusal(t *testing.T) {
	responder := h.dispatch(t, "responder")
	requesters := []*envoybus.Rooms{h.dispatch(t, "first"), h.dispatch(t, "second"), h.dispatch(t, "third")}
	gate, release := roomGate(t)
	held, denied := make(chan envoybus.RoomMessage, 3), make(chan error, 3)
	sub := subscribe(t, responder, querySubject, envoybus.QueueBound{Messages: 1, Bytes: 1 << 20},
		func(m envoybus.RoomMessage) { held <- m; <-gate },
		func(m envoybus.RoomMessage) { denied <- responder.Reply(m, []byte("refused")) })
	publishedAfterSubs(t, h.admin, responder)
	ctx, cancel := context.WithTimeout(t.Context(), longRequest)
	defer cancel()
	waiting := make(chan error, 2)
	for i, requester := range requesters[:2] {
		go func() {
			_, err := requester.Request(ctx, querySubject, []byte(fmt.Sprint(i+1)), normalBound, readMore)
			waiting <- err
		}()
		if i == 0 {
			require.Equal(t, "1", string(testwait.Receive(t, "the first request to hold the handler", held).Data))
		}
	}
	testwait.Eventually(t, "the second request to fill the queue", func() bool { return sub.Retained().QueueMessages == 1 })
	result := requestRoom(t, requesters[2], querySubject, []byte("3"), normalBound, longRequest, finishReply)
	require.NoError(t, result.err)
	require.Less(t, result.elapsed, atOnce)
	require.Equal(t, []string{"refused"}, result.bodies)
	require.NoError(t, testwait.Receive(t, "drop callback to reply to the third request", denied))
	require.Equal(t, envoybus.RoomDrops{Queue: 1}, sub.Dropped())
	cancel()
	for range 2 {
		require.ErrorIs(t, testwait.Receive(t, "cancel the held and queued requests", waiting), context.Canceled)
	}
	release()
}

func (h roomHub) waitForPublishRefusal(t *testing.T, subject string) {
	t.Helper()
	testwait.Eventually(t, "the server to log a refused publish on "+subject, func() bool {
		for line := range strings.SplitSeq(h.ServerLog(), "\n") {
			if strings.Contains(line, "Publish Violation") && strings.Contains(line, subject) {
				return true
			}
		}
		return false
	})
}

// sealRoomFixture constructs a wire frame independently of Rooms, so the stale
// timestamp and the private reply address in fixtures are under the test's control.
func sealRoomFixture(t *testing.T, subject string, data []byte, sent time.Time) []byte {
	t.Helper()
	aead, err := chacha20poly1305.NewX(roomKeys[0])
	require.NoError(t, err)
	wire := make([]byte, roomHeaderSize, roomOverhead+len(data))
	wire[0] = 1
	binary.BigEndian.PutUint64(wire[1:roomStampSize], uint64(sent.UnixMilli()))
	nonce := wire[roomStampSize:roomHeaderSize]
	rand.Read(nonce)
	aad := append(bytes.Clone(wire[:roomStampSize]), subject...)
	return aead.Seal(wire, nonce, data, aad)
}

func (h roomHub) unverifiedReply(t *testing.T) {
	requester := h.dispatch(t, "requester")
	queries := roomTap(t, h.admin, querySubject)
	result := make(chan roomResult, 1)
	go func() {
		result <- requestRoom(t, requester, querySubject, nil, normalBound, atOnce, readMore)
	}()
	query := tapMessage(t, queries)
	require.NoError(t, query.Respond([]byte("unsealed fixture")))
	require.NoError(t, h.admin.FlushWithContext(testwait.Context(t)))
	got := testwait.Receive(t, "the request deadline", result)
	requireDeadline(t, got, atOnce)
	require.Empty(t, got.bodies)
	require.Zero(t, got.replies.Read)
	require.Equal(t, envoybus.RoomDrops{Unverified: 1}, got.replies.Dropped)
	require.NotErrorIs(t, got.err, envoybus.ErrRepliesDropped)
}

func (h roomHub) staleDelivery(t *testing.T) {
	receiver := h.dispatch(t, "receiver")
	sub, inbox := roomInbox(t, receiver, relaySubject)
	publishedAfterSubs(t, h.admin, receiver)
	require.NoError(t, h.admin.Publish(relaySubject,
		sealRoomFixture(t, relaySubject, []byte("stale fixture"), time.Now().Add(-time.Minute-time.Second))))
	require.NoError(t, h.admin.Publish(relaySubject,
		sealRoomFixture(t, relaySubject, []byte("current fixture"), time.Now())))
	got := testwait.Receive(t, "the current delivery after the stale one", inbox)
	require.Equal(t, "current fixture", string(got.Data))
	require.Equal(t, envoybus.RoomDrops{Unverified: 1}, sub.Dropped())
	require.Equal(t, 1, sub.PeakRetained().QueueMessages)
	require.Empty(t, sub.Lost())
}

func (h roomHub) ciphertextOnWire(t *testing.T) {
	pub := h.dispatch(t, "publisher")
	tap := roomTap(t, h.admin, relaySubject)
	data := []byte("room wire fixture: plaintext must not appear")
	require.NoError(t, pub.Publish(relaySubject, data))
	wire := tapMessage(t, tap)
	require.False(t, bytes.Contains(wire.Data, data), "the wire body holds the plaintext")
	require.Len(t, wire.Data, len(data)+roomOverhead)
	require.Equal(t, data, tapPlaintext(t, wire))
}

func (h roomHub) wrongKey(t *testing.T) {
	receiver := h.dispatch(t, "receiver")
	wrong := dialRoomsWithKeys(t, "wrong-key", h.URL(), h.dispatchToken, [][]byte{nextRoomKey})
	waitRoomConnection(t, wrong)
	inbox, dropped := make(chan envoybus.RoomMessage, 1), make(chan envoybus.RoomMessage, 1)
	sub := subscribe(t, receiver, relaySubject, normalBound,
		func(m envoybus.RoomMessage) { inbox <- m }, func(m envoybus.RoomMessage) { dropped <- m })
	publishedAfterSubs(t, h.admin, receiver)
	require.NoError(t, wrong.Publish(relaySubject, []byte("wrong key")))
	requireUnverified(t, sub)
	require.Empty(t, inbox)
	require.Empty(t, dropped)
}

// S9: only a verified delivery reaches the drop function when the handler queue is full.
func (h roomHub) verificationBeforeQueueBound(t *testing.T) {
	log := make(chan envoybus.RoomMessage, 2)
	load := h.heldHandler(t, envoybus.QueueBound{Messages: 1, Bytes: 1 << 20},
		func(m envoybus.RoomMessage) { log <- m })
	data := make([]byte, 8)
	load.holdFirst(t, data)
	load.pace(t, data, 2)
	require.Equal(t, 1, load.sub.Retained().QueueMessages)

	waitDrops := func(want uint64) {
		testwait.Eventually(t, fmt.Sprintf("%d deliveries to be rejected or dropped", want), func() bool {
			drops := load.sub.Dropped()
			return drops.Unverified+drops.Queue >= want
		})
	}

	wrong := dialRoomsWithKeys(t, "wrong-key", h.URL(), h.dispatchToken, [][]byte{nextRoomKey})
	waitRoomConnection(t, wrong)
	require.NoError(t, wrong.Publish(relaySubject, []byte("bad key")))
	waitDrops(1)
	require.Equal(t, envoybus.RoomDrops{Unverified: 1}, load.sub.Dropped())
	require.Empty(t, log, "an unverified delivery must not reach the drop function")
	require.Equal(t, 1, load.sub.Retained().QueueMessages)

	sendNumbers(t, load.pub, data, 3, 3)
	waitDrops(2)
	require.Equal(t, envoybus.RoomDrops{Unverified: 1, Queue: 1}, load.sub.Dropped())
	m := testwait.Receive(t, "the verified delivery passed to the drop function", log)
	require.Equal(t, relaySubject, m.Subject)
	require.Equal(t, 3, number(m))
	require.Empty(t, log, "only the verified delivery reaches the drop function")
	requireLoss(t, load.sub, false)
}

func (h roomHub) rotateKeys(t *testing.T) {
	old := h.dispatch(t, "old")
	rotated := dialRoomsWithKeys(t, "rotated", h.URL(), h.dispatchToken, [][]byte{nextRoomKey, roomKeys[0]})
	waitRoomConnection(t, rotated)
	_, rotatedInbox := roomInbox(t, rotated, relaySubject)
	oldSub, oldInbox := roomInbox(t, old, ownerSubject)
	publishedAfterSubs(t, h.admin, rotated)
	publishedAfterSubs(t, h.admin, old)
	require.NoError(t, old.Publish(relaySubject, []byte("old key")))
	require.Equal(t, "old key", string(testwait.Receive(t, "the delivery with the second key", rotatedInbox).Data))
	require.NoError(t, rotated.Publish(ownerSubject, []byte("new key")))
	requireUnverified(t, oldSub)
	require.Empty(t, oldInbox)
}

func requireUnverified(t *testing.T, sub *envoybus.RoomSubscription) {
	t.Helper()
	testwait.Eventually(t, "the unverified drop to be counted", func() bool {
		return sub.Dropped().Unverified == 1
	})
	require.Equal(t, envoybus.RoomDrops{Unverified: 1}, sub.Dropped())
	require.Zero(t, sub.PeakRetained().QueueMessages)
	require.Empty(t, sub.Lost())
}

func (h roomHub) invalidKeys(t *testing.T) {
	var lookedUp atomic.Bool
	environment := func(string) (string, bool) {
		lookedUp.Store(true)
		return "", false
	}
	for _, row := range []struct {
		keys [][]byte
		want string
	}{
		{nil, "at least one"},
		{[][]byte{roomKeys[0], make([]byte, 31)}, "key 1"},
		{[][]byte{make([]byte, 33)}, "key 0"},
	} {
		rooms, err := envoybus.ConnectRooms(t.Name(), []string{h.URL()}, environment, row.keys)
		if rooms != nil {
			t.Cleanup(func() { _ = rooms.Close() })
		}
		require.ErrorContains(t, err, row.want)
		require.Nil(t, rooms)
	}
	require.False(t, lookedUp.Load(), "key validation must precede reading connection settings")
}

func openRoomFixture(subject string, wire []byte) ([]byte, bool) {
	if len(wire) < roomOverhead || wire[0] != 1 {
		return nil, false
	}
	nonce := wire[roomStampSize:roomHeaderSize]
	aad := append(bytes.Clone(wire[:roomStampSize]), subject...)
	for _, key := range [][]byte{roomKeys[0], nextRoomKey} {
		aead, err := chacha20poly1305.NewX(key)
		if err != nil {
			panic("invalid room fixture key length")
		}
		if data, err := aead.Open(nil, nonce, wire[roomHeaderSize:], aad); err == nil {
			return data, true
		}
	}
	return nil, false
}

func tapPlaintext(t *testing.T, msg *nats.Msg) []byte {
	t.Helper()
	data, ok := openRoomFixture(msg.Subject, msg.Data)
	require.True(t, ok, "the raw tap must carry an authenticated room frame")
	return data
}

// listenerConn is a raw connection as the listener's service user: a user whose grant holds no
// room subject but may call the JetStream API, whose answers the server sends on any reply subject
// the request names, room subjects included.
func (h roomHub) listenerConn(t *testing.T) *nats.Conn {
	t.Helper()
	nc, err := bus.Dial(t.Name()+"/listener-raw", []string{h.URL()}, roomEnvironment(h.listenerToken))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	return nc
}

// flushRefused flushes nc and fails when the server refused anything nc sent, so a row's
// delivery is the server's answer and not a refusal read as silence.
func flushRefused(t *testing.T, nc *nats.Conn) {
	t.Helper()
	require.NoError(t, nc.FlushWithContext(testwait.Context(t)))
	require.NoError(t, nc.LastError())
}

// requireNoRoomDelivery holds that neither the handler nor the drop function was given anything
// and that the subscription signalled no loss.
func requireNoRoomDelivery(t *testing.T, sub *envoybus.RoomSubscription, inbox, dropped <-chan envoybus.RoomMessage) {
	t.Helper()
	require.Empty(t, inbox, "the handler was given a delivery")
	require.Empty(t, dropped, "the drop function was given a delivery")
	require.Empty(t, sub.Lost())
}

// S1: as the listener's user, the server's answer to two JetStream API requests whose reply
// subject is a room subject lands on the subscription: the account info, and a direct get of a
// key that user wrote in a bucket its grant writes, whose answer is that user's own bytes. Each
// is counted as unverified and never reaches the handler. S9 checks the drop function with a
// full queue.
func (h roomHub) jetStreamAnswersOnARoomSubject(t *testing.T) {
	receiver := h.dispatch(t, "receiver")
	inbox, dropped := make(chan envoybus.RoomMessage, 4), make(chan envoybus.RoomMessage, 4)
	sub := subscribe(t, receiver, relaySubject, normalBound,
		func(m envoybus.RoomMessage) { inbox <- m }, func(m envoybus.RoomMessage) { dropped <- m })
	publishedAfterSubs(t, h.admin, receiver)

	kv := testnats.CreateKeyValueOn(t, h.admin, &nats.KeyValueConfig{Bucket: bus.InterestBucket})
	t.Cleanup(func() {
		js, err := h.admin.JetStream()
		require.NoError(t, err)
		require.NoError(t, js.DeleteKeyValue(bus.InterestBucket))
	})
	listener := h.listenerConn(t)
	forged := []byte("FORGED ROOM BYTES")
	require.NoError(t, listener.Publish("$KV."+bus.InterestBucket+".forged", forged))
	flushRefused(t, listener)
	testwait.Eventually(t, "the listener's key to be stored", func() bool {
		entry, err := kv.Get("forged")
		return err == nil && bytes.Equal(entry.Value(), forged)
	})

	require.NoError(t, listener.PublishRequest("$JS.API.INFO", relaySubject, nil))
	require.NoError(t, listener.PublishRequest(
		"$JS.API.DIRECT.GET.KV_"+bus.InterestBucket+".$KV."+bus.InterestBucket+".forged", relaySubject, nil))
	flushRefused(t, listener)
	// Both answers arrive, each either counted as unverified or handed on: a delivery handed to the
	// handler is named, so a seal that lets one through shows what the listener put in the room.
	testwait.Eventually(t, "both answers to be counted as unverified or handed on", func() bool {
		return sub.Dropped().Unverified+uint64(len(inbox)) == 2
	})
	for len(inbox) > 0 {
		m := <-inbox
		t.Errorf("the handler was given a delivery on %s: %q", m.Subject, m.Data)
	}
	require.Equal(t, envoybus.RoomDrops{Unverified: 2}, sub.Dropped())
	require.Zero(t, sub.PeakRetained().QueueMessages)
	requireNoRoomDelivery(t, sub, inbox, dropped)
}

// S1-Request: the same answer sent on a request's reply subject is counted as unverified, never
// handed to the callback, and the request ends at its deadline with no ErrRepliesDropped. The
// reply subject is read from the admin's tap, the test's own vantage.
func (h roomHub) jetStreamAnswerOnAReplySubject(t *testing.T) {
	requester := h.dispatch(t, "requester")
	queries := roomTap(t, h.admin, querySubject)
	listener := h.listenerConn(t)
	result := make(chan roomResult, 1)
	go func() {
		result <- requestRoom(t, requester, querySubject, nil, normalBound, atOnce, readMore)
	}()
	query := tapMessage(t, queries)
	require.NoError(t, listener.PublishRequest("$JS.API.INFO", query.Reply, nil))
	flushRefused(t, listener)
	got := testwait.Receive(t, "the request deadline", result)
	requireDeadline(t, got, atOnce)
	require.Empty(t, got.bodies)
	require.Zero(t, got.replies.Read)
	require.Equal(t, envoybus.RoomDrops{Unverified: 1}, got.replies.Dropped)
	require.NotErrorIs(t, got.err, envoybus.ErrRepliesDropped)
}

// S2: as the listener's user, a push consumer on its own durable whose deliver subject is a room
// subject, a subject NATS does not check, delivers a message that user stored onto the room
// subscription, which counts it as unverified.
func (h roomHub) pushConsumerOnARoomSubject(t *testing.T) {
	receiver := h.dispatch(t, "receiver")
	inbox, dropped := make(chan envoybus.RoomMessage, 4), make(chan envoybus.RoomMessage, 4)
	sub := subscribe(t, receiver, relaySubject, normalBound,
		func(m envoybus.RoomMessage) { inbox <- m }, func(m envoybus.RoomMessage) { dropped <- m })
	publishedAfterSubs(t, h.admin, receiver)

	listener := h.listenerConn(t)
	durable := bus.ListenerDurable("example-hub")
	const forgedSubject = "notifications.team.forged"
	body, err := json.Marshal(map[string]any{"stream_name": bus.Stream, "config": map[string]any{
		"durable_name": durable, "deliver_subject": relaySubject, "filter_subject": forgedSubject,
		"ack_policy": "none", "deliver_policy": "all",
	}})
	require.NoError(t, err)
	answer, err := listener.RequestWithContext(testwait.Context(t), "$JS.API.CONSUMER.CREATE."+bus.Stream+"."+durable, body)
	require.NoError(t, err)
	require.NotContains(t, string(answer.Data), `"error"`, "consumer create: %s", answer.Data)
	t.Cleanup(func() {
		js, err := h.admin.JetStream()
		require.NoError(t, err)
		require.NoError(t, js.DeleteConsumer(bus.Stream, durable))
	})
	require.NoError(t, listener.Publish(forgedSubject, []byte("FORGED ROOM BYTES")))
	flushRefused(t, listener)
	requireUnverified(t, sub)
	requireNoRoomDelivery(t, sub, inbox, dropped)
}

// S6: as the listener's user, which may update the notification stream, add the room subjects to
// it and read back a room message Dispatch published: the stored body is sealed, holds no 8-byte
// run of the plaintext, and opens under the room key to that plaintext.
func (h roomHub) streamReadHoldsNoPlaintext(t *testing.T) {
	publisher := h.dispatch(t, "publisher")
	listener := h.listenerConn(t)
	js, err := h.admin.JetStream()
	require.NoError(t, err)
	info, err := js.StreamInfo(bus.Stream)
	require.NoError(t, err)
	original := info.Config
	t.Cleanup(func() {
		_, err := js.UpdateStream(&original)
		require.NoError(t, err)
	})
	widened := original
	widened.Subjects = append(slices.Clone(original.Subjects), bus.RoomSubjectPrefix+">")
	body, err := json.Marshal(widened)
	require.NoError(t, err)
	answer, err := listener.RequestWithContext(testwait.Context(t), "$JS.API.STREAM.UPDATE."+bus.Stream, body)
	require.NoError(t, err)
	require.NotContains(t, string(answer.Data), `"error"`, "stream update: %s", answer.Data)

	secret := []byte("DISPATCH ROOM SECRET: a plaintext that the stream must not hold")
	require.NoError(t, publisher.Publish(relaySubject, secret))
	request, err := json.Marshal(map[string]string{"last_by_subj": relaySubject})
	require.NoError(t, err)
	stored := testwait.Until(t, "the listener's read of the stored room message", func() ([]byte, bool) {
		answer, err := listener.RequestWithContext(testwait.Context(t), "$JS.API.STREAM.MSG.GET."+bus.Stream, request)
		if err != nil {
			return nil, false
		}
		var read struct {
			Message struct {
				Subject string `json:"subject"`
				Data    []byte `json:"data"`
			} `json:"message"`
		}
		if json.Unmarshal(answer.Data, &read) != nil || read.Message.Subject != relaySubject {
			return nil, false
		}
		return read.Message.Data, true
	})
	require.NotEmpty(t, stored)
	for i := 0; i+8 <= len(secret); i++ {
		require.False(t, bytes.Contains(stored, secret[i:i+8]), "the stored body holds the plaintext's bytes %q", secret[i:i+8])
	}
	require.Equal(t, secret, tapPlaintext(t, &nats.Msg{Subject: relaySubject, Data: stored}))
}
