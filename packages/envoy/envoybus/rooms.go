package envoybus

import (
	"context"

	"github.com/sjawhar/envoy/internal/bus"
)

// RoomSubjectPrefix is the prefix of every room subject and reply address.
const RoomSubjectPrefix string = bus.RoomSubjectPrefix

var (
	// ErrNotRoomSubject means an operation refused a subject outside the room grammar.
	ErrNotRoomSubject error = bus.ErrNotRoomSubject
	// ErrClosed is returned by Publish, Request, Subscribe and Reply once Close
	// begins. It also ends an in-flight Request.
	ErrClosed error = bus.ErrRoomsClosed
	// ErrNoResponders means no subscription matched a room request.
	ErrNoResponders error = bus.ErrNoResponders
	// ErrNoDeadline means the request's context did not have a deadline.
	ErrNoDeadline error = bus.ErrNoDeadline
	// ErrRepliesDropped accompanies the context error when the receive channel or queue dropped replies.
	ErrRepliesDropped error = bus.ErrRepliesDropped
	// ErrTooLarge means a payload or subject exceeded its send limit.
	ErrTooLarge error = bus.ErrTooLarge
	// ErrReconnecting means the send met a connection that was down.
	ErrReconnecting error = bus.ErrReconnecting
)

// Rooms owns a connection dedicated to document-room operations.
type Rooms struct {
	rooms *bus.Rooms
}

// ConnectRooms opens a dedicated connection in the background using the credentials
// in environment, such as NATS_SERVICE_TOKEN_FILE. It does not wait for the server.
// Pass os.LookupEnv to use the process environment.
// Keys must be 32 bytes each. The first key seals messages; any key can open
// them. At least one key is required, and the keys are copied before dialing.
func ConnectRooms(name string, urls []string, environment func(string) (string, bool), keys [][]byte) (*Rooms, error) {
	rooms, err := bus.ConnectRooms(urls, keys, bus.WithName(name), bus.WithEnvironment(environment),
		bus.WithConnectInBackground(), bus.WithSilentCutDetection())
	if err != nil {
		return nil, err
	}
	return &Rooms{rooms: rooms}, nil
}

// QueueBound caps the receive channel at Messages and the handler queue at both
// Messages and Bytes. Both limits must be positive. Bytes includes data and headers.
type QueueBound struct {
	Messages, Bytes int
}

// RoomMessage holds the subject and data of a room delivery. A request delivery
// also carries the private address that Reply uses.
type RoomMessage struct {
	Subject string
	Data    []byte
	request bus.RoomMessage
}

func roomMessage(m bus.RoomMessage) RoomMessage {
	subject, data := m.Subject, m.Data
	m.Subject, m.Data = "", nil // Keep only the private address in the wrapped value.
	return RoomMessage{Subject: subject, Data: data, request: m}
}

// RoomSubscription delivers room messages in arrival order to one handler.
type RoomSubscription struct {
	sub *bus.RoomSubscription
}

// RoomDrops counts drops at the handler queue, at the receive channel, and
// during verification (wrong subject, invalid seal or time outside the window).
type RoomDrops struct {
	Queue, Channel, Unverified uint64
}

// RoomRetained counts messages in the receive channel and messages and payload
// bytes in the handler queue. It does not count a message held by a callback.
type RoomRetained struct {
	ChannelMessages, QueueMessages, QueueBytes int
}

// Replies counts the replies handed to the callback and the drops before Request ended.
type Replies struct {
	Read    int
	Dropped RoomDrops
}

// RoomSubject builds a room subject from two literal tokens: document and kind.
// It returns ErrNotRoomSubject for empty or invalid UTF-8 tokens, dots,
// wildcards, whitespace or control characters.
func RoomSubject(document, kind string) (string, error) {
	return bus.RoomSubject(document, kind)
}

// RoomPattern builds a subscription pattern like RoomSubject, but allows either
// or both tokens to be "*". It does not allow ">" or a partial wildcard.
func RoomPattern(document, kind string) (string, error) {
	return bus.RoomPattern(document, kind)
}

// Publish seals and sends one message on a room subject without confirming receipt. It
// returns ErrTooLarge for an oversized send and ErrReconnecting while disconnected.
// Once Close begins, it returns ErrClosed instead.
func (r *Rooms) Publish(subject string, data []byte) error {
	return r.rooms.Publish(subject, data)
}

// Subscribe runs handler on one worker, in arrival order. For a message past
// the handler queue's bound it calls dropped, if non-nil, on the separate
// forwarding goroutine. dropped must return at once. A channel drop signals
// Lost without calling either function.
//
// A subscription made before connection binds when the client connects. Open
// subscriptions remain active on a reconnect and bind again on a replacement.
// Once Close begins, Subscribe returns ErrClosed.
func (r *Rooms) Subscribe(pattern string, bound QueueBound, handler func(RoomMessage), dropped func(RoomMessage)) (*RoomSubscription, error) {
	sub, err := r.rooms.Subscribe(pattern, bus.RoomQueueBound(bound), wrapHandler(handler), wrapHandler(dropped))
	if err != nil {
		return nil, err
	}
	return &RoomSubscription{sub: sub}, nil
}

func wrapHandler(handler func(RoomMessage)) func(bus.RoomMessage) {
	if handler == nil {
		return nil
	}
	return func(m bus.RoomMessage) { handler(roomMessage(m)) }
}

// Request seals and sends once, then passes each reply, including empty replies, to each
// on the caller's goroutine until it returns true or the context ends. Request
// requires a callback and a deadline, closes its reply subscription before returning, and
// reports ErrNoResponders when no subscription matched. If the context ends
// after the receive channel or queue dropped a reply, the error also matches
// ErrRepliesDropped. Unverified deliveries do not cause ErrRepliesDropped.
// Close ends an in-flight request with ErrClosed and refuses new requests
// with the same error.
func (r *Rooms) Request(ctx context.Context, subject string, data []byte, bound QueueBound, each func(RoomMessage) (done bool)) (Replies, error) {
	var callback func(bus.RoomMessage) bool
	if each != nil {
		callback = func(m bus.RoomMessage) bool { return each(roomMessage(m)) }
	}
	replies, err := r.rooms.Request(ctx, subject, data, bus.RoomQueueBound(bound), callback)
	return Replies{Read: replies.Read, Dropped: RoomDrops(replies.Dropped)}, err
}

// Reply seals data and sends it to the reply address carried by request. It returns
// ErrNotRoomSubject if the address is missing or is not the request's subject
// followed by one literal UTF-8 token. Once Close begins, Reply returns ErrClosed.
func (r *Rooms) Reply(request RoomMessage, data []byte) error {
	original := request.request
	original.Subject = request.Subject
	return r.rooms.Reply(original, data)
}

// Connected reports whether Rooms has a live connection.
func (r *Rooms) Connected() bool { return r.rooms.Connected() }

// ConnectionChanged returns a channel that closes at the next connection event.
func (r *Rooms) ConnectionChanged() <-chan struct{} { return r.rooms.ConnectionChanged() }

// MaxPayload returns the largest message body that fits the server's payload
// limit after sealing, or zero before the first connection.
func (r *Rooms) MaxPayload() int64 { return r.rooms.MaxPayload() }

// Close ends every subscription and drains the connection if it is up. During
// an outage it closes the connection without draining. It does not wait for
// handlers. Later calls return nil.
func (r *Rooms) Close() error { return r.rooms.Close() }

// Dropped returns the cumulative queue, channel and verification drops.
// Connection events can lose messages that none of the counts include.
func (s *RoomSubscription) Dropped() RoomDrops { return RoomDrops(s.sub.Dropped()) }

// Lost signals possible loss after a channel drop or a connection event the
// subscription lived through; a subscription made after an event takes no
// signal for it. One signal can cover several losses, or it can arrive when no
// message was lost.
func (s *RoomSubscription) Lost() <-chan struct{} { return s.sub.Lost() }

// Retained reports the messages now in the receive channel and the messages
// and payload bytes now in the handler queue.
func (s *RoomSubscription) Retained() RoomRetained { return RoomRetained(s.sub.Retained()) }

// PeakRetained reports the queue's highest message and byte counts.
// ChannelMessages is zero: the channel's capacity is the bound on its length.
func (s *RoomSubscription) PeakRetained() RoomRetained { return RoomRetained(s.sub.PeakRetained()) }

// Close reads the final drop count, unsubscribes and discards queued messages.
// It starts no more handler calls and does not wait for callbacks, so a handler
// can call it.
func (s *RoomSubscription) Close() error { return s.sub.Close() }

// Done closes when the handler worker stops, after any running handler returns.
func (s *RoomSubscription) Done() <-chan struct{} { return s.sub.Done() }
