package bus

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
)

// publishAcknowledgementTimeout bounds each send of a publish window (Client.WindowUntil): its wait
// for a connection on the client's window clock (WithWindowClock), a JetStream send's
// acknowledgement, and a Request's answer when its options set no timeout of their own.
// Publish takes publishBound instead.
const publishAcknowledgementTimeout = 5 * time.Second

// ErrUnavailable is wrapped by the outcome of a window's send that NATS did not take because of
// the connection rather than the envelope: the client had no connection within the publish window,
// the window's connection had been lost or had reconnected since its first send (so the window
// sent nothing), or the connection was lost or reconnected after the envelope was sent and before
// NATS answered it, so whether it landed is unknown. NATS giving no answer on a connection that
// stayed current is ErrNotAcknowledged instead. Sending it again is safe: a JetStream publish and
// a Request under a MsgId are stored once by the stream, and the receiver of a Request drops a
// repeat by its dedupe key.
var ErrUnavailable = errors.New("NATS is unreachable")

// ErrNotAcknowledged is wrapped by the outcome of a window's send that NATS gave no
// acknowledgement for on a connection that stayed current: no JetStream acknowledgement within
// publishAcknowledgementTimeout, no responders for the stream's subject, or a Request the stream
// did not acknowledge within its timeout. The envelope may or may not be stored, so the caller
// backs it off and counts an attempt, rather than resending it on the next connection as it does
// an ErrUnavailable.
//
// A Request that ran out of time went unanswered because the stream did not acknowledge the copy
// it was asked to store, which is the whole of a request's outcome: nobody else answers one,
// since no session subscribes to its agent subject (INFRA-771). Such a request is known to have
// left this process when its flush confirmed the publish; a flush that failed or timed out - a
// reconnecting or stalled connection still buffering the request - adds ErrPublishUnconfirmed
// with its own reason, since that request is not known to have left. One the server denied is
// ErrPublishDenied instead, as is one during which the server reported another error or the
// connection dropped, since either may have hidden its denial.
var ErrNotAcknowledged = errors.New("NATS did not acknowledge the publish")

// ErrNotCaptured is wrapped by the outcome of a window's PublishAsync of a topic the stream does
// not capture (StreamCaptures), answered before anything is sent. The window publishes only to the
// stream, whose acknowledgement answers for each envelope; a core forward goes through Request,
// whose receiver answers it. It is neither ErrRefused nor ErrUnavailable: the caller backs the
// envelope off as a failure of its own.
var ErrNotCaptured = errors.New("the stream does not capture the topic")

// ErrWindowDeadline is the outcome of a send of a window with a deadline (Client.WindowUntil) that
// would write at or past it: the deadline had passed when the send began, while its first send
// waited for a connection, or by the moment it would write. The stream holds nothing of such a
// send, which is answered before anything is sent. It is neither ErrUnavailable nor ErrRefused:
// the window's owner may no longer send at all, whatever the connection does.
var ErrWindowDeadline = errors.New("the window's deadline has passed")

// Sender sends envelopes without waiting for NATS's answers (Client.WindowUntil).
type Sender interface {
	// PublishAsync sends item to the stream and returns a channel that receives the outcome
	// exactly once: nil once the stream acknowledged item, or why it did not. A topic the stream
	// does not capture answers ErrNotCaptured.
	PublishAsync(item contracts.Envelope) <-chan error
	// PublishStoredAsync sends item to the stream on subject, which can differ from item.Topic,
	// under msgID as its Nats-Msg-Id when that is not empty, and returns a channel that receives
	// the outcome exactly once: nil once the stream acknowledged item, or why it did not. It is
	// the asynchronous form of Client.PublishStoredAs, for a sender that stores an envelope away
	// from its own topic: Dispatch's outbox keeps a role route no live holder can take on the
	// role's kept lane with it (KeptRoleSubject, KeptMsgID). A subject the stream does not
	// capture answers ErrNotCaptured.
	PublishStoredAsync(subject string, item contracts.Envelope, msgID string) <-chan error
	// Request sends item over core NATS to subject, which can differ from item.Topic, with a reply
	// inbox, and returns a channel that receives the outcome exactly once: nil once the stream
	// that captures subject acknowledged the copy it stored, or why it did not. No receiver
	// answers a request (window.Request).
	Request(subject string, item contracts.Envelope, opts RequestOptions) <-chan error
	// Probe flushes the sender's connection within timeout: nil once the server answered on a
	// connection that is still current, and otherwise an error wrapping ErrUnavailable.
	Probe(timeout time.Duration) error
}

// RequestOptions shapes one Request.
type RequestOptions struct {
	// MsgID is sent as the request's Nats-Msg-Id header (ForwardMsgID), so the stream that
	// captures the subject stores one copy of the envelope however often it is sent. It is
	// required: a request is a forward of one envelope to one recipient, and an unnamed one
	// would be stored again by every attempt, so an empty MsgID is refused ErrNoForwardMsgID
	// before anything is sent, as StartRequestStoredTo refuses one.
	MsgID string
	// Timeout bounds the wait for the stream's acknowledgement once the request is sent; zero is
	// publishAcknowledgementTimeout.
	Timeout time.Duration
}

// WindowUntil returns a Sender whose sends all go out on one connection, or not at all. Its first
// send waits, within publishAcknowledgementTimeout on the client's window clock (WithWindowClock),
// for the client to have a connection, and pins the window to it. Every later send checks that
// connection first and answers ErrUnavailable at once, without sending, once it has been lost or
// has reconnected since (window.current), so a window does not go on sending across a connection it
// saw fail. That check reads no state of nats.go's and waits for no lock nats.go holds, which a
// reconnect's handshake and a write to a slow socket hold: it reads whether nats.go has reported
// the connection's life over (connLife).
//
// A window keeps no order of its own between its sends. Its answers come back in whatever order
// the server and the stream give them, and a JetStream publish NATS did not acknowledge may still
// be stored after sends made later. Order per (owner, destination) is the caller's: the outbox
// makes the next send of one owner to one destination only once the answer to the one before it
// is in (internal/dispatch/outbox, planChains and sendChains), so no two sends of one (owner,
// destination) are ever in flight on a window, and lets everything else proceed side by side.
//
// The pin's check comes before the write, and a reconnect can land between the two. That breaks no
// order: the envelope is then written on the reconnected connection, and its answer - the
// stream's acknowledgement of the copy it stored, of a publish or of a Request alike - comes on
// that connection and answers for it truly, as for any send made after the reconnect. An earlier
// send lost with the old connection is answered ErrUnavailable and sent again by its caller;
// since it is of another (owner, destination), the envelope that landed ahead of it is ahead of
// nothing it must follow.
//
// PublishAsync sends only to the stream, under the MsgId Publish would use: a topic the stream does
// not capture answers ErrNotCaptured, and a core forward goes through Request. An outcome decided
// before anything was sent is in the channel when PublishAsync returns: a refusal (ErrRefused),
// ErrNotCaptured, or ErrUnavailable. Otherwise the answer is the stream's acknowledgement, within
// publishAcknowledgementTimeout (on WithPublishAcknowledgementClock, if set). A publish NATS does
// not acknowledge, or answers with no responders, is ErrNotAcknowledged while the window's
// connection stays current and ErrUnavailable once it does not.
//
// A Request is a send of the window too, pinned and refused by the same rules, and a Probe pins
// the window when nothing has yet (window.Request, window.Probe). The window's methods are safe to
// call from several goroutines at once.
//
// The window's sends never write at or past deadline, read again at each check so a deadline that
// moves on (a hold's renewal) is the one in force. A send checks it before anything else, its first
// send waits for a connection no later than it, and every send checks it again once pinned, the
// last act before the write; a send that finds it passed at any of these answers ErrWindowDeadline,
// in the channel when the send returns, and sends nothing. A nil deadline is none. A Probe sends no
// envelope and does not check it.
func (c *Client) WindowUntil(deadline func() time.Time) Sender {
	return &window{client: c, deadline: deadline}
}

type window struct {
	client *Client
	// deadline, when not nil, is the moment the window's sends stop writing (WindowUntil).
	deadline func() time.Time

	// pinning guards conn, js and life, which the first send sets (pinFirst) and nothing changes
	// after. It is held only to read and to set them: no wait for a connection and no read of
	// nats.go's state is made under it.
	pinning sync.Mutex
	conn    *nats.Conn
	js      nats.JetStreamContext
	// life is the life of conn the window pinned (connLife.current), closed once nats.go has
	// reported that life over.
	life <-chan struct{}
	// afterConnected and pinCountRead are nil outside the row that stages a drop between the
	// connected read and the life pin. The second runs after the count read and before pinIf.
	afterConnected atomic.Pointer[func()]
	pinCountRead   atomic.Pointer[func()]
	// connectionWaitEntered, when set, runs as a first send begins its wait for a connection
	// (pinFirst). It is nil outside tests: a row sets it on the window it drives, to see two first
	// sends wait side by side.
	connectionWaitEntered atomic.Pointer[func()]
	// requestSubscribed, when set, runs once a Request's reply inbox is subscribed and before the
	// request reads the connection's state (observeToSend). It is nil outside tests: a row sets it
	// to hold a reconnect's handshake at that moment.
	requestSubscribed atomic.Pointer[func()]
	// requestDeadlineSet, when set, runs with the deadline a Request's read of the connection's
	// state takes (observeToSend), as soon as the request sets it. It is nil outside tests: a row
	// checks when the request answered against that deadline, and not against a clock read of its
	// own made before the request set it.
	requestDeadlineSet atomic.Pointer[func(deadline time.Time)]
	// requestWaitBegins, when set, runs as a Request's wait for its answer begins, with the inbox's
	// replies, before the wait takes any of them. It is nil outside tests: a row sets it to hold a
	// reconnect's handshake once the stream's answer is waiting in replies.
	requestWaitBegins atomic.Pointer[func(replies <-chan *nats.Msg)]
}

func (w *window) PublishAsync(item contracts.Envelope) <-chan error {
	msgID := ""
	if contracts.DedupeKeyNamesTheUpstreamEvent(item) {
		msgID = ForwardMsgID(item.DedupeKey, item.Topic)
	}
	return outcomeOf(w.send(item.Topic, item, msgID))
}

func (w *window) PublishStoredAsync(subject string, item contracts.Envelope, msgID string) <-chan error {
	return outcomeOf(w.send(subject, item, msgID))
}

// outcomeOf is the channel a send's outcome comes in: err at once when the send failed before
// anything waits, otherwise answer's result once it returns.
func outcomeOf(answer func() error, err error) <-chan error {
	outcome := make(chan error, 1)
	if err != nil {
		outcome <- err
		return outcome
	}
	go func() { outcome <- answer() }()
	return outcome
}

// send writes item to the window's connection on subject, under msgID as its Nats-Msg-Id when
// that is not empty, and returns what waits for the stream's answer. The envelope is encoded as
// it is, so a copy stored away from its own topic keeps that topic (PublishStoredAsync).
func (w *window) send(subject string, item contracts.Envelope, msgID string) (func() error, error) {
	if err := w.expired(); err != nil {
		return nil, err
	}
	if err := checkSubject(subject); err != nil {
		return nil, err
	}
	if !StreamCaptures(subject) {
		return nil, fmt.Errorf("bus: %w: %q", ErrNotCaptured, subject)
	}
	data, err := json.Marshal(item)
	if err != nil {
		return nil, err
	}
	if err := w.pinToSend(); err != nil {
		return nil, err
	}
	return w.sendJetStream(subject, msgID, data)
}

// pin pins the window to the client's connection at its first send, waiting up to wait for the
// client to have one, and at every later one answers ErrUnavailable once that connection is no
// longer current (current).
//
// It holds pinning only to read and to set the pin. The first send's wait for a connection, and its
// reads of the connection, are made with it released and end at wait on the client's window clock
// (windowTime) whatever nats.go is doing (Bounded): nats.go holds its connection lock through a
// reconnect's dial and handshake.
// The check of a pinned connection waits for no lock nats.go holds
// (current), so no send of the window waits for a handshake, nor behind another send that does.
func (w *window) pin(wait time.Duration) error {
	w.pinning.Lock()
	pinned := w.life != nil
	w.pinning.Unlock()
	if !pinned {
		if err := w.pinFirst(wait); err != nil {
			return err
		}
	}
	if !w.current() {
		return fmt.Errorf("bus: %w: the window's connection was lost or reconnected since its first send", ErrUnavailable)
	}
	return nil
}

// pinFirst waits up to wait on the client's window clock (windowTime) for the client to have a
// connection, with pinning released, and pins the window to its current life (connLife), unless
// another send pinned it first. It takes that life before it reads connected; a report of its end
// after either read closes the channel and the loop tries the connection again. The reconnect
// count records a life only while that same channel is still current and unpinned.
//
// The wait ends on the window clock, as the window's deadline does (expired): production's is the
// real clock, and a row whose client runs its windows on a fake it never moves (WithWindowClock)
// has a wait that only the connection ends, however long a staged reconnect takes.
func (w *window) pinFirst(wait time.Duration) error {
	ctx, cancel := w.client.windowTime().WithTimeout(context.Background(), wait)
	defer cancel()
	type connection struct {
		conn *nats.Conn
		js   nats.JetStreamContext
		life <-chan struct{}
	}
	if entered := w.connectionWaitEntered.Load(); entered != nil {
		(*entered)()
	}
	got, _, err := Bounded(ctx, nil, func() (connection, error) {
		for {
			if err := w.client.ensureConnWithContext(ctx); err != nil {
				return connection{}, err
			}
			w.client.mu.Lock()
			pinned := connection{conn: w.client.Conn, js: w.client.js}
			w.client.mu.Unlock()
			life := lifeOf(pinned.conn)
			ch := life.current()
			if !pinned.conn.IsConnected() {
				continue
			}
			if connected := w.afterConnected.Load(); connected != nil {
				(*connected)()
			}
			count := pinned.conn.Stats().Reconnects
			if read := w.pinCountRead.Load(); read != nil {
				(*read)()
			}
			if !life.pinIf(ch, count) {
				continue
			}
			pinned.life = ch
			return pinned, nil
		}
	})
	if err != nil {
		return fmt.Errorf("bus: %w: %w", ErrUnavailable, err)
	}
	w.pinning.Lock()
	defer w.pinning.Unlock()
	if w.life == nil {
		w.conn, w.js, w.life = got.conn, got.js, got.life
	}
	return nil
}

// expired answers ErrWindowDeadline once the window's deadline has passed on the client's window
// clock (WithWindowClock), and nil before it or when the window has none.
func (w *window) expired() error {
	if w.deadline != nil && !w.client.windowTime().Now().Before(w.deadline()) {
		return fmt.Errorf("bus: %w", ErrWindowDeadline)
	}
	return nil
}

// pinToSend pins the window for a send (pin), within publishAcknowledgementTimeout and no later
// than the window's deadline, and answers ErrWindowDeadline when the deadline has passed before
// the pin, during its wait for a connection, or by its end, which is the last check before the
// send writes.
func (w *window) pinToSend() error {
	if w.deadline == nil {
		return w.pin(publishAcknowledgementTimeout)
	}
	remaining := w.deadline().Sub(w.client.windowTime().Now())
	if remaining <= 0 {
		return fmt.Errorf("bus: %w", ErrWindowDeadline)
	}
	pinned := w.pin(min(publishAcknowledgementTimeout, remaining))
	if err := w.expired(); err != nil {
		return err
	}
	return pinned
}

// windowTime is WithWindowClock's clock, or the real clock when none is set.
// Windows use it to check deadlines, wait for their first connection (pinFirst),
// and bound a request's pre-send state read (observeToSend). Probes and confirmed
// publishes use the configured clock through flushWithin.
func (c *Client) windowTime() clock.Clock {
	return cmp.Or(c.windowClock, clock.Real())
}

// ConnLockWait is how long a caller that holds a lock of its own, or that something holding one
// waits for, waits for a call to NATS before it takes nats.go's connection lock as held by a
// reconnect. nats.go holds that lock for microseconds to write or read a frame, and for a whole
// reconnect attempt, the dial and the handshake (v1.55.0 doReconnect, nats.go:3554-3581), up to the
// attempt's connect timeout (connectTimeout), or the hub's authorization timeout while its auth
// service holds the CONNECT. A call kept waiting longer is answered as a reconnect in progress: an
// intake's stop goes on without it (internal/dispatch/delivery), and a read of a connection's state
// that a caller's ctx bounds is answered as one once ctx has ended too (readWithin). On a box loaded
// enough to keep such a call waiting this long, the caller answers a loss it need not have, which
// costs it what a loss costs and holds it no longer.
const ConnLockWait = 100 * time.Millisecond

// current reports whether the window's connection is still in the life the window pinned: nats.go
// has reported it neither reconnecting, disconnected nor closed since (connLife). It reads no state
// of nats.go's and takes no lock but pinning, so a reconnect's handshake and a write to a slow socket
// that hold nats.go's connection lock change nothing here: a healthy connection stays current, and
// one nats.go has reported lost is lost at once. A window pinned after a reconnect landed, and before
// the client heard of it, pinned the life that reconnect began, and keeps it.
//
// nats.go's report of a life's end reaches connLife and ends the life when its drain goroutine
// runs, so a send can be checked between the report and the drain. While nats.go is reconnecting
// it refuses that write (unsent); only a goroutine kept from running through a whole reconnect
// attempt lets the write land on the reconnected connection.
func (w *window) current() bool {
	return lifeCurrent(w.lifeEnded())
}

// lifeEnded is the channel closed when the life the window pinned ends (connLife), the one current
// reads: a wait that must end at the loss selects on it, rather than on the client's connection
// event and a read of current after it. The client hears of a loss on nats.go's callback goroutine
// (onDisconnect) and connLife on its drain goroutine, in either order, so a wait that woke on the
// client's event could read the life as current, wait for the client's next event, and get none
// while the connection kept failing to reconnect.
func (w *window) lifeEnded() <-chan struct{} {
	w.pinning.Lock()
	defer w.pinning.Unlock()
	return w.life
}

// sendJetStream publishes data, an envelope's encoding, to the stream on subject, under msgID as
// its Nats-Msg-Id when that is not empty, and returns what waits for its acknowledgement. It
// notes the time it put the message on the wire, which is what its acknowledgement reads a denial
// of this send alone by (acknowledged). A failure is ErrUnavailable once the window's connection
// is no longer current or nats.go reports the disconnect, and ErrNotAcknowledged when the
// acknowledgement ran out of time or the server answered with no responders on a connection that
// stayed current.
func (w *window) sendJetStream(subject, msgID string, data []byte) (func() error, error) {
	var options []nats.PubOpt
	if msgID != "" {
		options = append(options, nats.MsgId(msgID))
	}
	// The refusal signal is taken before the message goes out, so a violation of this send closes
	// it whenever it is recorded (acknowledged).
	signal := w.client.refusalSignal()
	sentAt := time.Now()
	future, err := w.js.PublishMsgAsync(&nats.Msg{Subject: subject, Data: data}, options...)
	if err != nil {
		return nil, w.unsent(err, len(data))
	}
	return func() error { return w.acknowledged(future, subject, sentAt, signal) }, nil
}

// requestReplies is how many replies to one Request wait to be read: it expects the stream's
// acknowledgement of the one send a request makes, the server's no-responders answer, and
// whatever a subscriber of the subject might send it, and nats.go drops a reply that finds the
// channel full.
const requestReplies = 4

// Request publishes item's encoding to subject over core NATS on the window's connection, with a
// reply inbox it subscribes first and a Nats-Msg-Id header of opts.MsgID, which every request
// carries: an empty one is refused ErrNoForwardMsgID before anything is sent. It is pinned and
// refused as a send of the window is: a subject NATS would not accept answers
// ErrRefused, and a window whose connection was lost or reconnected answers ErrUnavailable, both in
// the channel when Request returns, before anything is sent. So does a read of the connection's
// state before the send that has not answered by the request's deadline, or by the window's
// (observeToSend): ErrUnavailable named the ErrReconnecting it is taken for, or ErrWindowDeadline.
// Otherwise the channel receives:
//
//   - nil on the stream's acknowledgement of a copy it holds, at a sequence and without an error,
//     a duplicate's included (outcome): the request is stored on a subject the stream captures,
//     and that acknowledgement is its whole outcome, since no receiver answers a request. A reply
//     that is neither an acknowledgement nor a refusal is passed over and the wait goes on: the
//     server's no-responders answer, and anything a subscriber of the subject sends;
//   - the stream's refusal of the copy, the moment it comes back: an acknowledgement that carries
//     an error settles the request as that error, a full stream's as ErrStreamFull (outcome,
//     streamFull). It never wraps ErrNotAcknowledged, which says the stream gave no answer at
//     all, and the request does not wait out opts.Timeout for an answer that is already in, as a
//     window's PublishAsync (acknowledged) and Client.StartRequestStoredTo's Wait do not;
//   - ErrPublishDenied when the server denied the publish: the request's flush shows it
//     (confirmFlushed), or, when a violation of another subject hid it there, the violation the
//     connection recorded under this subject does (deniedPublish). The flush runs beside the wait
//     for the answer, not ahead of it, so an acknowledgement that lands first answers the
//     request while the flush is still out; the record is read on the wait's own goroutine, when
//     a flush that could not confirm the publish comes back and once more before the timeout is
//     answered;
//   - ErrUnavailable once the window's connection is lost or reconnects before an answer, whether
//     the loss came before the flush, during it, or after it: the moment connLife ends the life
//     the window pinned, whether or not the client has heard of the loss yet (lifeEnded);
//   - when the stream did not acknowledge the copy within opts.Timeout on a connection that
//     stayed current, an error wrapping ErrNotAcknowledged, and ErrPublishUnconfirmed with the
//     flush's own reason when the flush failed or could not confirm the publish.
//
// Its inbox is unsubscribed once the outcome is decided.
func (w *window) Request(subject string, item contracts.Envelope, opts RequestOptions) <-chan error {
	return outcomeOf(w.request(subject, item, opts))
}

// request sends item as Request describes and returns what waits for its answer.
func (w *window) request(subject string, item contracts.Envelope, opts RequestOptions) (func() error, error) {
	if err := w.expired(); err != nil {
		return nil, err
	}
	if opts.MsgID == "" {
		return nil, fmt.Errorf("%w: to %q", ErrNoForwardMsgID, subject)
	}
	if err := checkSubject(subject); err != nil {
		return nil, err
	}
	data, err := json.Marshal(item)
	if err != nil {
		return nil, err
	}
	if err := w.pinToSend(); err != nil {
		return nil, err
	}
	// The life the pin holds the window to: it never changes once pinned, so its end, at any moment
	// from here on, is the loss this request answers.
	ended := w.lifeEnded()
	inbox := w.conn.NewInbox()
	replies := make(chan *nats.Msg, requestReplies)
	inboxSub, err := w.conn.ChanSubscribe(inbox, replies)
	if err != nil {
		return nil, w.unsent(err, len(data))
	}
	msg := &nats.Msg{
		Subject: subject,
		Reply:   inbox,
		Data:    data,
		Header:  nats.Header{nats.MsgIdHdr: []string{opts.MsgID}},
	}
	if subscribed := w.requestSubscribed.Load(); subscribed != nil {
		(*subscribed)()
	}
	timeout := cmp.Or(opts.Timeout, publishAcknowledgementTimeout)
	deadline := time.Now().Add(timeout)
	if set := w.requestDeadlineSet.Load(); set != nil {
		(*set)(deadline)
	}
	before, err := w.observeToSend(deadline)
	if err != nil {
		endReplies(inboxSub, false)
		return nil, err
	}
	// Read right before the send, so the request takes only a violation the server reported of
	// its own message and never one an earlier send of the subject earned (deniedPublish); the
	// refusal signal is taken first, so a violation of this send closes it whenever it is
	// recorded.
	signal := w.client.refusalSignal()
	sentAt := time.Now()
	if err := w.conn.PublishMsg(msg); err != nil {
		endReplies(inboxSub, false)
		return nil, w.unsent(err, len(data))
	}
	return func() error {
		// The inbox ends with the wait, on this goroutine only once the wait took a reply that
		// answered the request as it arrived, on a connection still current (endReplies). A wait
		// that ends at the connection's loss, a refusal or the timeout - even with an answer found
		// waiting in replies then (drained) - may end while nats.go holds its connection lock,
		// which the unsubscribe waits for, and so may one that took its answer after the
		// connection was lost.
		replied := false
		defer func() { endReplies(inboxSub, replied && w.current()) }()
		var ackWait context.Context
		if w.client.customAcknowledgementClock() {
			var cancel context.CancelFunc
			ackWait, cancel = w.client.publishAcknowledgementClock.WithTimeout(context.Background(), timeout)
			defer cancel()
		}
		// The flush runs beside the wait for the answer rather than ahead of it. nats.go clears
		// the flushes pending on a connection only as that connection turns from connected to
		// reconnecting (clearPendingFlushCalls), so a flush begun after that moment - a server
		// that goes away right behind the publish is enough - queues a PING no server answers and
		// returns only at its timeout, which is the request's whole remaining time. Waiting for it
		// there would hold a request whose connection is already gone until its deadline, when the
		// loss is its answer the moment it is seen. A flush left out this way ends with its own
		// timeout, on a goroutine that then has nothing left to do; its outcome has no reader, and
		// settles nothing, because the request is answered already.
		flushed := make(chan error, 1)
		go func() {
			if tick := w.client.beforeRequestFlush; tick != nil {
				tick()
			}
			ctx := context.Background()
			if w.client.windowClock != nil {
				// The request's real answer bound still ends this flush, even if the window
				// clock does not move.
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, deadline)
				defer cancel()
			}
			flushed <- w.client.confirmFlushed(ctx, w.conn, subject, before, deadline)
		}()
		// denied is the server's refusal of this very send, as the connection recorded it under
		// the subject (deniedPublish). It is the only evidence of a denial the flush cannot name:
		// nats.go keeps one last error per connection, so a violation of another subject recorded
		// between the publish and the flush's read leaves the flush unable to confirm the publish
		// (confirmPublished), and the request would wait out its timeout and end as one nobody
		// answered, naming another subject's violation. It is read on this goroutine alone and
		// never on the flush's: a flush still running after an early answer would take the
		// violation another send of the subject is owed.
		denied := func() error { return w.client.deniedPublish(subject, sentAt) }
		// unconfirmed is what the flush, once it has returned, leaves the timeout to report, named
		// as ErrPublishUnconfirmed whatever the reason; settleFlush takes the flush's outcome and
		// returns the denial that answers the request at once, nil for anything else.
		var unconfirmed error
		settleFlush := func(err error) error {
			flushed = nil
			if err == nil {
				return nil
			}
			if errors.Is(err, ErrPublishDenied) {
				return err
			}
			if denial := denied(); denial != nil {
				return denial
			}
			unconfirmed = err
			if !errors.Is(err, ErrPublishUnconfirmed) {
				// A flush that failed or ran out of the window leaves the publish as unconfirmed
				// as one confirmPublished could not judge, and says so under the one sentinel a
				// caller reads to tell the two timeouts apart.
				unconfirmed = fmt.Errorf("%w: %w", ErrPublishUnconfirmed, err)
			}
			return nil
		}
		// outcome names what reply settles the request as, and reports false for a reply that
		// settles nothing, so the wait goes on. The stream's own acknowledgement is the only
		// reply that settles anything (acknowledgement): anything a subscriber of the subject
		// sent is passed over, and no session subscribes to its agent subject. An
		// acknowledgement that carries an error is the stream's refusal of the copy, which
		// settles the request as that refusal, since the stream answered and nothing later
		// changes its answer; a full stream's reaches the caller as ErrStreamFull, which is how
		// a window's PublishAsync hands that refusal over too. An acknowledgement at a sequence
		// answers the request with the copy it asked for, a duplicate's included; one with no
		// sequence settles nothing, and nats-server 2.15.1, the version the module links and the
		// VM hub runs, gives none: it records no id for a message its stream refused.
		outcome := func(reply *nats.Msg) (bool, error) {
			ack, ok := acknowledgement(reply)
			if !ok || (ack.Error == nil && ack.Sequence == 0) {
				return false, nil
			}
			if ack.Error != nil {
				return true, fmt.Errorf("bus: request to %q: the stream refused the copy: %w", subject, streamFull(ack.Error))
			}
			return true, nil
		}
		// drained reads the replies already in, so an answer that arrived with the connection's
		// loss or the deadline still counts.
		drained := func() (bool, error) {
			for len(replies) > 0 {
				if settled, err := outcome(<-replies); settled {
					return true, err
				}
			}
			return false, nil
		}
		lost := func() error {
			return fmt.Errorf("bus: %w: the window's connection was lost or reconnected before the request to %q was answered", ErrUnavailable, subject)
		}
		if begins := w.requestWaitBegins.Load(); begins != nil {
			(*begins)(replies)
		}
		var expired <-chan time.Time
		var flushSettled func()
		if expiry := w.client.requestExpiry; expiry != nil {
			expired, flushSettled = expiry(deadline)
		}
		var acknowledgementDue <-chan struct{}
		if ackWait != nil {
			acknowledgementDue = ackWait.Done()
		} else if expired == nil {
			timer := time.NewTimer(time.Until(deadline))
			defer timer.Stop()
			expired = timer.C
		}
		timedOut := func() error {
			// A reply that arrived with the timeout still counts.
			if settled, err := drained(); settled {
				return err
			}
			if !w.current() {
				return lost()
			}
			if flushed != nil {
				// The flush reports whether NATS accepted the send. Its own wait belongs to the
				// connection, not to the clock for the stream's acknowledgement.
				if settled := settleFlush(<-flushed); settled != nil {
					return settled
				}
			}
			// The callback can record a violation after the flush has returned.
			if denial := denied(); denial != nil {
				return denial
			}
			if unconfirmed != nil {
				return fmt.Errorf("bus: request to %q: %w: %w", subject, ErrNotAcknowledged, unconfirmed)
			}
			return fmt.Errorf("bus: request to %q: %w", subject, ErrNotAcknowledged)
		}
		// The record answers the request as soon as the violation is recorded too
		// (refusalSignal), so a refusal the flush could not name is not left to the timeout. The
		// signal was taken before the message went out, so a violation recorded since closes it,
		// and it is taken again on each wake before the record is read.
		for {
			if sleeping := w.client.beforeRequestWait; sleeping != nil {
				sleeping(ended)
			}
			select {
			case <-signal:
				signal = w.client.refusalSignal()
				if denial := denied(); denial != nil {
					return denial
				}
			case err := <-flushed:
				if settled := settleFlush(err); settled != nil {
					return settled
				}
				if flushSettled != nil {
					flushSettled()
				}
			case reply := <-replies:
				if settled, err := outcome(reply); settled {
					replied = true
					return err
				}
			case <-ended:
				// The loss is the answer, though a reply that arrived with it still counts.
				if settled, err := drained(); settled {
					return err
				}
				return lost()
			case <-expired:
				return timedOut()
			case <-acknowledgementDue:
				return timedOut()
			}
		}
	}, nil
}

// observeToSend reads the window's connection's state before a Request's send (observe), within
// the earlier of the request's deadline and the window's (readWithin): the read waits for nats.go's
// connection lock, which a reconnect's handshake and a write to a slow socket hold. A read that has
// not answered by then sends nothing, and is ErrWindowDeadline once the window's deadline has
// passed, and otherwise ErrUnavailable named the ErrReconnecting it is taken for, as nats.go's
// refusal of a send while it reconnects is (unsent). A read that answers once the window's
// deadline has passed sends nothing either (ErrWindowDeadline), so the deadline is still read last
// before the send writes, as pinToSend reads it.
func (w *window) observeToSend(deadline time.Time) (connState, error) {
	var windowEnds time.Time
	if w.deadline != nil {
		windowEnds = w.deadline()
		if w.client.windowClock == nil && windowEnds.Before(deadline) {
			deadline = windowEnds
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if w.deadline != nil && w.client.windowClock != nil {
		// The window and the request may read different clocks. A window deadline's
		// timestamp is meaningful only on its own clock.
		windowTime := w.client.windowTime()
		var cancelWindow context.CancelFunc
		ctx, cancelWindow = windowTime.WithTimeout(ctx, windowEnds.Sub(windowTime.Now()))
		defer cancelWindow()
	}
	before, answered := observeWithin(ctx, w.conn)
	if err := w.expired(); err != nil {
		return connState{}, err
	}
	if !answered {
		return connState{}, reconnectingSend{refusal: fmt.Errorf("bus: %w: %w", ErrUnavailable, ctx.Err())}
	}
	return before, nil
}

// replyAck is a JetStream acknowledgement as it comes back on a Request's reply inbox: the
// PubAck's fields, and the error the server sends in their place when the stream refused the
// message.
type replyAck struct {
	nats.PubAck
	Error *nats.APIError `json:"error"`
}

// acknowledgement reads the stream's acknowledgement from reply, and reports false for a reply
// that is not one: anything a subscriber of the subject sent, or the server's refusal, which
// names no stream.
func acknowledgement(reply *nats.Msg) (replyAck, bool) {
	var ack replyAck
	if json.Unmarshal(reply.Data, &ack) != nil || ack.Stream == "" {
		return replyAck{}, false
	}
	return ack, true
}

// Probe pins the window to the client's connection when nothing has yet, waiting up to timeout
// for one on the window clock (WithWindowClock), and flushes that connection within timeout
// (probeFlush). A flush that fails or runs out of time, and a connection lost or reconnected
// since the window pinned it, answer an error wrapping ErrUnavailable. After a window whose sends
// NATS did not acknowledge, it tells a connection that is gone or silent from one whose server
// still answers.
func (w *window) Probe(timeout time.Duration) error {
	if err := w.pin(timeout); err != nil {
		return err
	}
	if err := w.probeFlush(timeout); err != nil {
		return fmt.Errorf("bus: %w: the flush probe failed: %w", ErrUnavailable, err)
	}
	if !w.current() {
		return fmt.Errorf("bus: %w: the window's connection was lost or reconnected since its first send", ErrUnavailable)
	}
	return nil
}

// probeFlush flushes the window's pinned connection within timeout, for Probe.
func (w *window) probeFlush(timeout time.Duration) error {
	return w.client.flushWithin(context.Background(), w.conn, timeout)
}

// acknowledged waits for future's acknowledgement of a publish to topic, sent at sentAt, and names
// what it came to: nil for a message the stream stored or holds, ErrPublishDenied for
// a publish the server refused under the connection's own publish permissions, ErrUnavailable when
// the connection failed or nats.go reported the disconnect, ErrNotAcknowledged when the
// acknowledgement ran out of time or the server answered with no responders on a connection that
// stayed current, or the server's refusal, a full stream's as ErrStreamFull.
//
// A denied publish is acknowledged by nothing, so the violation the connection reported
// (deniedPublish) is the only evidence of it, read under this send's own subject and its own send
// time, and it answers the publish as soon as it is recorded rather than at the end of the
// acknowledgement's own wait: signal is the refusal signal sendJetStream took before it put the
// message on the wire (refusalSignal), so any violation recorded since closes it, and the record is
// read only then and on the error arm. A publish the stream acknowledges reads no record, as at
// main.
func (w *window) acknowledged(future nats.PubAckFuture, topic string, sentAt time.Time, signal <-chan struct{}) error {
	var expired <-chan struct{}
	if w.client.customAcknowledgementClock() {
		ctx, cancel := w.client.publishAcknowledgementClock.WithTimeout(context.Background(), publishAcknowledgementTimeout)
		defer cancel()
		expired = ctx.Done()
	}
	ok, failed := future.Ok(), future.Err()
	failure := func(err error) error {
		// The subject's record can name a denial even when another send overwrote
		// the connection's last error.
		if denied := w.client.deniedPublish(topic, sentAt); denied != nil {
			return denied
		}
		if !w.current() || errors.Is(err, nats.ErrDisconnected) {
			return fmt.Errorf("bus: %w: %w", ErrUnavailable, err)
		}
		if errors.Is(err, nats.ErrAsyncPublishTimeout) || errors.Is(err, nats.ErrNoResponders) {
			return fmt.Errorf("bus: %w: %w", ErrNotAcknowledged, err)
		}
		return streamFull(err)
	}
	for {
		select {
		case <-ok:
			return nil
		case err := <-failed:
			return failure(err)
		case <-expired:
			// As with Request, do not lose an answer ready at the deadline.
			select {
			case <-ok:
				return nil
			case err := <-failed:
				return failure(err)
			default:
				return failure(nats.ErrAsyncPublishTimeout)
			}
		case <-signal:
			signal = w.client.refusalSignal()
			if denied := w.client.deniedPublish(topic, sentAt); denied != nil {
				return denied
			}
		}
	}
}

// unsent names nats.go's refusal to send a message of size bytes: ErrUnavailable when the
// connection is not connected (the client keeps no reconnect buffer, so nats.go sends nothing then)
// or more acknowledgements are pending than nats.go takes, and otherwise as refused names it. A
// refusal while nats.go reconnects is named ErrReconnecting (Reconnecting), and still wraps
// ErrUnavailable: its text is `bus: NATS is reconnecting`, which says the bus is reconnecting
// rather than that a buffer is full.
func (w *window) unsent(err error, size int) error {
	if !w.current() || errors.Is(err, nats.ErrConnectionClosed) || errors.Is(err, nats.ErrConnectionDraining) ||
		errors.Is(err, nats.ErrConnectionReconnecting) || errors.Is(err, nats.ErrReconnectBufExceeded) ||
		errors.Is(err, nats.ErrTooManyStalledMsgs) {
		return Reconnecting(fmt.Errorf("bus: %w: %w", ErrUnavailable, err))
	}
	return w.client.refused(err, size)
}
