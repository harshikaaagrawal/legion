package bus

import (
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// RoomSubscription is an ordered stream of core room messages with a bounded receive
// channel and a bounded handler queue. Messages held by a running callback are not queued.
type RoomSubscription struct {
	rooms          *Rooms
	pattern        string
	requestSubject string // Nonempty only for a request's reply subscription.
	byteLimit      int
	incoming       chan *nats.Msg
	ready          chan struct{}
	lost           chan struct{}
	stop           chan struct{}
	done           chan struct{}

	mu          sync.Mutex // Acquired after Rooms.mu when both are needed.
	conn        *nats.Conn
	active      *nats.Subscription
	closed      bool
	lastDropped int
	// reconnects and up are conn's reconnect count and whether it was connected when the
	// subscription was bound to it, or when the reconnect hook last signalled it: a connection
	// event after them is one the subscription lived through (livedThrough). A bind of the hook
	// to a replacement connection sets up false, so the signal it owes stays owed until a run of
	// the hook completes and signals it (Rooms.rebind).
	reconnects uint64
	up         bool
	drops      RoomDrops
	queue      []roomDelivery // Ring, with the head at first and length count.
	first      int
	count      int
	bytes      int
	peak       RoomRetained
}

// Dropped returns the cumulative queue, channel and verification drops. A
// connection loss may discard messages that none of the counts include.
func (s *RoomSubscription) Dropped() RoomDrops {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.drops
}

// Lost signals possible loss on a channel drop, or once the reconnect hook covers a
// connection event the subscription lived through. A subscription made after an event takes no
// signal for it. A signal can cover multiple losses, or none (for example, if no message was
// sent during an outage).
func (s *RoomSubscription) Lost() <-chan struct{} { return s.lost }

// Retained reports the messages in the receive channel and the messages and
// payload bytes in the handler queue at the time of the read.
func (s *RoomSubscription) Retained() RoomRetained {
	s.mu.Lock()
	defer s.mu.Unlock()
	return RoomRetained{ChannelMessages: len(s.incoming), QueueMessages: s.count, QueueBytes: s.bytes}
}

// PeakRetained reports the queue's high-water marks. ChannelMessages is zero:
// the channel's capacity, set before binding, is the limit on its length.
func (s *RoomSubscription) PeakRetained() RoomRetained {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.peak
}

// Done closes when the handler worker stops, after any in-progress handler returns.
func (s *RoomSubscription) Done() <-chan struct{} { return s.done }

// Close ends the subscription without waiting for callbacks, so the handler may
// call it. It starts no further handler calls. The final channel drop-count
// read is the cutoff: messages still held or received after it are discarded
// without adding to any count.
func (s *RoomSubscription) Close() error {
	s.rooms.mu.Lock()
	defer s.rooms.mu.Unlock()
	delete(s.rooms.subs, s)
	return s.close()
}

// close leaves the channels owned by nats.go open and releases their contents
// after unsubscribe. The caller holds Rooms.mu, excluding a replacement bind.
func (s *RoomSubscription) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.readChannelDrops()
	s.closed = true
	close(s.stop)
	s.queue, s.count, s.bytes = nil, 0, 0
	var err error
	if s.active != nil {
		err = s.active.Unsubscribe()
		s.active, s.conn = nil, nil
		if errors.Is(err, nats.ErrConnectionClosed) || errors.Is(err, nats.ErrBadSubscription) {
			err = nil // The connection already ended the subscription.
		}
	}
	for range len(s.incoming) {
		select {
		case <-s.incoming:
		default:
			return err
		}
	}
	return err
}

// bind keeps one channel across replacements, so any retained deliveries on
// the old connection stay ahead of deliveries on the new one. Only the new
// NATS subscription's count starts again at zero. nats.go resends the existing
// subscription on the same connection (v1.55.0, nats.go:6177-6213).
func (s *RoomSubscription) bind(conn *nats.Conn) error {
	if s.conn == conn {
		return nil
	}
	// The count is read before the subscribe, so a reconnect after it raises the count past it;
	// nats.go raises it under the connection's lock before the connection reads connected
	// (v1.55.0, doReconnect), so one read as connected after it has already counted that reconnect.
	reconnects := conn.Stats().Reconnects
	active, err := conn.ChanSubscribe(s.pattern, s.incoming)
	if err != nil {
		return err
	}
	s.conn, s.active, s.lastDropped = conn, active, 0
	s.reconnects, s.up = reconnects, conn.IsConnected()
	return nil
}

// livedThrough reports whether the subscription is owed a Lost signal on conn, the connection it
// is bound to: up is false (conn was not connected when it was bound or last signalled, or the
// reconnect hook moved it to conn and has not signalled it yet), or conn has reconnected since.
// It also returns conn's reconnect count now. The caller holds s.mu.
func (s *RoomSubscription) livedThrough(conn *nats.Conn) (bool, uint64) {
	now := conn.Stats().Reconnects
	return !s.up || now != s.reconnects, now
}

func (s *RoomSubscription) forward(dropped func(RoomMessage)) {
	for {
		select {
		case <-s.stop:
			return
		case msg := <-s.incoming:
			delivery, verified := s.verify(msg, time.Now())
			if s.enqueue(delivery, verified) && dropped != nil {
				dropped(delivery.message)
			}
		}
	}
}

type roomDelivery struct {
	message      RoomMessage
	bytes        int
	noResponders bool
}

func (s *RoomSubscription) verify(msg *nats.Msg, now time.Time) (roomDelivery, bool) {
	noResponders := false
	if s.requestSubject != "" {
		if msg.Subject != s.pattern {
			return roomDelivery{}, false
		}
		noResponders = roomNoResponders(msg, s.requestSubject)
	} else if !roomPatternMatches(s.pattern, msg.Subject) {
		return roomDelivery{}, false
	}

	data := msg.Data
	if !noResponders {
		var ok bool
		data, ok = s.rooms.seal.open(msg.Subject, msg.Data, now)
		if !ok {
			return roomDelivery{}, false
		}
	}
	// Size is the original wire size, including addresses and headers. Count
	// only the plaintext and the headers against the handler queue's bound.
	size := msg.Size() - len(msg.Subject) - len(msg.Reply) - len(msg.Data) + len(data)
	return roomDelivery{
		message:      RoomMessage{Subject: msg.Subject, Data: data, reply: msg.Reply},
		bytes:        size,
		noResponders: noResponders,
	}, true
}

func roomPatternMatches(pattern, subject string) bool {
	if !validRoomSubject(subject, false) {
		return false
	}
	if pattern == subject {
		return true
	}
	pdoc, pkind, _ := strings.Cut(pattern[len(RoomSubjectPrefix):], ".")
	doc, kind, _ := strings.Cut(subject[len(RoomSubjectPrefix):], ".")
	return (pdoc == "*" || pdoc == doc) && (pkind == "*" || pkind == kind)
}

// The server's no-responders frame is the only unsealed reply we accept.
// NATS server v2.11.12 sends only Status (testdata/room-replies/no-responders-v2.11.json).
// Starting with v2.12.0 it also sends Nats-Subject (testdata/room-replies/no-responders.json).
func roomNoResponders(msg *nats.Msg, requestSubject string) bool {
	headers := len(msg.Header)
	if len(msg.Data) != 0 || msg.Reply != "" || (headers != 1 && headers != 2) {
		return false
	}
	status := msg.Header["Status"]
	if len(status) != 1 || status[0] != "503" {
		return false
	}
	if headers == 1 {
		return true
	}
	original := msg.Header["Nats-Subject"]
	return len(original) == 1 && original[0] == requestSubject
}

// enqueue reports whether the queue dropped a verified delivery before the close cutoff.
func (s *RoomSubscription) enqueue(delivery roomDelivery, verified bool) (dropped bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.readChannelDrops()
	if !verified {
		s.drops.Unverified++
		return false
	}
	if s.count == len(s.queue) || delivery.bytes > s.byteLimit-s.bytes {
		s.drops.Queue++
		return true
	}
	s.queue[(s.first+s.count)%len(s.queue)] = delivery
	s.count++
	s.bytes += delivery.bytes
	s.peak.QueueMessages = max(s.peak.QueueMessages, s.count)
	s.peak.QueueBytes = max(s.peak.QueueBytes, s.bytes)
	if s.count == 1 {
		signalRoom(s.ready)
	}
	return false
}

// readChannelDrops reads under the NATS subscription lock, which processMsg
// holds from a failed channel send through dropped++ (nats.go v1.55.0,
// nats.go:3975-4048, :4121-4149, :6008-6018). A full channel always leaves a
// message to wake the forward goroutine for this read. After a terminal close,
// the old subscription's counter can no longer be read (:6283-6334).
func (s *RoomSubscription) readChannelDrops() {
	if s.active == nil {
		return
	}
	if n, err := s.active.Dropped(); err == nil && n > s.lastDropped {
		s.drops.Channel += uint64(n - s.lastDropped)
		s.lastDropped = n
		signalRoom(s.lost)
	}
}

func signalRoom(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (s *RoomSubscription) work(handler func(RoomMessage)) {
	defer close(s.done)
	for {
		if delivery, ok := s.next(); ok {
			handler(delivery.message)
			continue
		}
		select {
		case <-s.stop:
			return
		case <-s.ready:
		}
	}
}

// next starts a delivery by removing it from the queue under the same lock as
// Close. Its callback runs outside the lock and can itself call Close.
func (s *RoomSubscription) next() (roomDelivery, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count == 0 {
		return roomDelivery{}, false
	}
	delivery := s.queue[s.first]
	s.queue[s.first] = roomDelivery{}
	s.first = (s.first + 1) % len(s.queue)
	s.count--
	s.bytes -= delivery.bytes
	return delivery, true
}
