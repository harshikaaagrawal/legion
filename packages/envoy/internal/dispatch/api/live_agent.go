package api

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
)

// The agent view is one live session's own conversation on a page's live socket: its turns, tool
// calls and streamed output, relayed from the session itself (agentstream), one agent frame each.
// It keeps every rule of the agent stream (agent_stream.go): a person's alone, nothing written, no
// frame's bytes logged.
//
// A subscription subscribes to the session's frames before anything else, which is what makes the
// replay safe to stitch on: a frame the session publishes while the replay request is in flight
// lands in the subscription's buffer rather than falling between the two. It then tells the session
// a viewer is attached, since a session publishes only while one is, and asks for the replay. All
// of it runs on the subscription's own goroutine, the replay's wait of up to
// agentStreamReplayTimeout and every re-arm included, so the socket's read loop never waits on a
// session.
//
// A viewer that cannot keep up ends its subscription (behind) rather than losing a frame. The relay
// reads only the timing fields and kind, so it cannot tell a superseded snapshot from the settled
// frame of an earlier message. Dropping the wrong one leaves a tool call reading "running…" until
// the page reloads. Ending costs the page a subscribe, which rebuilds from the session's own replay.

// The events an agent frame names: whether anyone answers on the session's control subject, the
// history the session can still replay, and one frame it published.
const (
	agentEventResponder = "responder"
	agentEventReplay    = "replay"
	agentEventFrame     = "frame"
)

// startAgentView checks an agent view, then starts the view's subscription. Only a credential
// acting as its person may watch a session's conversation — the person scope, which /ws/live
// cannot take from the route table because it is one socket serving every view — and the view
// names its kind and a session uuid alone; a deployment with no relay (no NATS) has nothing to
// watch. The refusal is the route gate's code (apicode.OAuthScopeRequired), by the name /api/v1
// gives it, as a frame names every code apicode declares (liveRefusal, which names the socket's own
// INVALID_FRAME and TOO_MANY_SUBSCRIPTIONS, codes apicode does not declare, by their own names); a
// frame carries no HTTP header, so it carries no WWW-Authenticate challenge beside it.
func (s *server) startAgentView(ctx context.Context, stream liveStreamer, sub string, view LiveView, _ *EventsLiveResume) (liveSubscription, *LiveError) {
	if !stream.Holds(model.ScopePerson) {
		refusal := liveRefusal(sub, apicode.OAuthScopeRequired.V1Name(), "this socket's credential does not hold the "+
			model.ScopePerson+" scope, which watching an agent's conversation requires")
		return nil, &refusal
	}
	if view.Window != nil || view.Query != nil || view.At != nil {
		refusal := liveRefusal(sub, "INVALID_FRAME", "an agent view names its kind and its session_id and nothing else")
		return nil, &refusal
	}
	raw := ""
	if view.SessionID != nil {
		raw = *view.SessionID
	}
	sessionID, problem := agentStreamSessionID(raw)
	if problem != "" {
		refusal := liveRefusal(sub, apicode.SessionIDInput.V1Name(), problem)
		return nil, &refusal
	}
	if s.deps.AgentStream == nil {
		refusal := liveRefusal(sub, apicode.StreamUnavailable.V1Name(), "this deployment has no agent conversation relay (it needs NATS)")
		return nil, &refusal
	}
	return s.startAgentSubscription(ctx, stream, sub, sessionID), nil
}

// startAgentSubscription starts sub's view of sessionID's conversation on a goroutine of its own and
// returns at once. The goroutine writes the subscription's frames through stream until ctx ends or
// the subscription is stopped: the responder verdict first, then the session's replay when it has
// one, then each frame the session publishes, and an ended frame should the view fall behind
// (behind), or the relay drop the viewer or fail it (dropped).
func (s *server) startAgentSubscription(ctx context.Context, stream liveStreamer, sub string, sessionID string) liveSubscription {
	running := runSubscription(ctx, func(ctx context.Context) { s.relayAgentConversation(ctx, stream, sub, sessionID) })
	running.agentExit = &s.natsExit
	return running
}

// relayAgentConversation is one agent subscription's whole life: it returns once the subscription
// has ended, on its own or because ctx did.
func (s *server) relayAgentConversation(ctx context.Context, stream liveStreamer, sub, sessionID string) {
	source := s.deps.AgentStream
	queue := newAgentStreamQueue()
	// queue.overflow closes once a frame would take the view past its budget; dropped once the
	// relay ended this viewer, which only the in-memory source's test hook does
	// (agentstream.Memory.Drop): a session's own frame is never nil. The e2e suite has no other way
	// to make a page rebuild its transcript from a second replay.
	dropped := make(chan struct{})
	var droppedOnce sync.Once
	unsubscribe, err := source.Subscribe(sessionID, func(frame agentstream.Frame) {
		if frame == nil {
			droppedOnce.Do(func() { close(dropped) })
			return
		}
		queue.push(frame)
	})
	if err != nil {
		s.endAgentAfterFailure(ctx, stream, sub, "subscribe to the session's frames", err)
		return
	}
	var stopRelayOnce sync.Once
	stopRelay := func() { stopRelayOnce.Do(unsubscribe) }
	defer stopRelay()
	// The session publishes only while a viewer is attached, so it has to hear from this one
	// before the first turn, not after it.
	if err := source.Watch(sessionID); err != nil {
		stopRelay()
		s.endAgentAfterFailure(ctx, stream, sub, "tell the session a viewer is attached", err)
		return
	}

	skipped := 0
	defer func() {
		if skipped > 0 {
			slog.Warn("dispatch: skipped agent frames that are not JSON", "skipped", skipped)
		}
	}()
	clk := s.clock()
	var wire agentFrameWire
	// Count and skip invalid JSON here rather than letting it close the socket's writer. For live
	// output, prepare the stamp here but take the relay time only once the writer is ready.
	send := func(event string, data []byte) bool {
		frame := liveAgentFrame(sub, event, data)
		if event == agentEventFrame {
			frame.Data, frame.timing = wire.prepare(data)
		} else if !json.Valid(data) {
			frame.Data = nil
		}
		if frame.Data == nil {
			skipped++
			return true
		}
		return stream.SendWait(ctx, frame) == nil
	}
	// answer says whether anyone is listening on the session's control subject, which says whether
	// it can stream at all - every plugin release that can answers, and one that predates the live
	// view never does - and then sends the history it answered with. A session that answers with
	// nothing has simply not spoken yet, and a replay that failed for any other reason leaves the
	// viewer the live conversation with no history behind it.
	answer := func(replay agentstream.Frame, responding bool) bool {
		if !send(agentEventResponder, responderEvent(responding)) {
			return false
		}
		return len(replay) == 0 || send(agentEventReplay, replay)
	}
	replay, responding := s.replayAgentStream(ctx, source, sessionID)
	if !answer(replay, responding) {
		return
	}

	// endedBy is why the view has ended, or "": it fell past its budget and lost a frame, or the
	// relay dropped it as a lost connection does.
	endedBy := func() string {
		select {
		case <-queue.overflow:
			return liveEndedBehind
		default:
		}
		select {
		case <-dropped:
			return liveEndedDropped
		default:
			return ""
		}
	}
	// tick is one re-arm's work: the session hears again that a viewer is attached and, while it
	// has not answered on its control subject, is asked again for its replay. It is false once the
	// view has ended.
	tick := func() bool {
		if err := source.Watch(sessionID); err != nil {
			stopRelay()
			s.endAgentAfterFailure(ctx, stream, sub, "re-arm the session", err)
			return false
		}
		if responding {
			return true
		}
		// The session was not on its control subject when this viewer arrived. It may be now - a
		// session restarted onto a plugin that streams - so every re-arm asks again, and the first
		// answer delivers its history without the page subscribing again.
		retry, answered := s.replayAgentStream(ctx, source, sessionID)
		if !answered {
			return true
		}
		responding = true
		return answer(retry, true)
	}
	// The re-arm runs every agentStreamWatchInterval on the server's clock, so the session hears
	// from this viewer.
	rearm := clock.NewTicker(clk, agentStreamWatchInterval, false)
	defer rearm.Stop()
	for {
		var frames []agentstream.Frame
		var size int
		select {
		case <-ctx.Done():
			return
		case <-queue.overflow:
		case <-dropped:
		case <-queue.wake:
			frames, size = queue.take()
		case <-rearm.C():
			rearm.Took()
			if !tick() {
				return
			}
			rearm.Next()
			continue
		}
		// A frame goes only while nothing has ended the view: sending what was queued after the
		// frame the budget lost would stitch a gap into the middle of the conversation, and the
		// page's subscribe replays it whole, which is the honest answer.
		if reason := endedBy(); reason != "" {
			_ = stream.SendWait(ctx, liveEnded(sub, reason))
			return
		}
		for _, frame := range frames {
			if !send(agentEventFrame, frame) {
				return
			}
		}
		queue.release(size)
	}
}

// endAgentAfterFailure ends a view whose relay call failed with an ended frame (dropped), so its
// page subscribes again rather than watching a session that never hears of it. It waits
// agentStreamRetry on the server's clock first: a page answers an ended frame by subscribing again
// at once, and a relay that keeps failing would otherwise have the page and the subscription take
// turns as fast as the failure comes back. A view whose own context ended (stopped, or its socket
// closed) sends nothing.
func (s *server) endAgentAfterFailure(ctx context.Context, stream liveStreamer, sub, what string, err error) {
	if ctx.Err() != nil {
		return
	}
	slog.Warn("dispatch: an agent view could not "+what+"; it ends, and its page subscribes again", "error", err)
	if s.clock().Sleep(ctx, agentStreamRetry) != nil {
		return
	}
	_ = stream.SendWait(ctx, liveEnded(sub, liveEndedDropped))
}

// liveAgentFrame is sub's agent frame named event, carrying data: the session's own JSON, or the
// responder verdict Dispatch writes (responderEvent).
func liveAgentFrame(sub, event string, data []byte) LiveAgentFrame {
	return LiveAgentFrame{Type: "agent", Sub: sub, Event: event, Data: data}
}

// agentFrameWire reuses a decoder for one subscription. The decoder reads directly from
// a bytes.Buffer over the frame; it does not decode or copy the output and unknown fields.
type agentFrameWire struct {
	reader  bytes.Buffer
	decoder jsontext.Decoder
}

// agentFrameTiming is the publish stamp and the offset of the JSON object's closing brace. A
// zero offset means this frame has no usable stamp.
type agentFrameTiming struct {
	publishedAt int64
	closing     int
}

const maxEpochMillis = 1<<53 - 1 // largest integer JavaScript can represent exactly

// prepare returns the JSON to send (nil for invalid JSON), with any forged relay stamp removed,
// and the metadata the writer needs to stamp a live output frame without decoding it again.
func (w *agentFrameWire) prepare(data []byte) ([]byte, agentFrameTiming) {
	w.reader = *bytes.NewBuffer(data)
	d := &w.decoder
	d.Reset(&w.reader, jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	defer func() {
		// A subscription may go idle after a frame. Do not keep its bytes in the decoder.
		w.reader = bytes.Buffer{}
		d.Reset(&w.reader)
	}()
	if d.PeekKind() != '{' {
		if json.Valid(data) {
			return data, agentFrameTiming{}
		}
		return nil, agentFrameTiming{}
	}
	if _, err := d.ReadToken(); err != nil {
		return nil, agentFrameTiming{}
	}
	opening := int(d.InputOffset())
	var output, hasPublishedAt bool
	publishedAt := int64(-1)
	type span struct{ start, end int }
	var relayFields []span
	for d.PeekKind() == '"' {
		start := int(d.InputOffset())
		key, err := d.ReadToken()
		if err != nil {
			return nil, agentFrameTiming{}
		}
		name := key.String()
		if name == "kind" && d.PeekKind() == '"' {
			kind, err := d.ReadToken()
			if err != nil {
				return nil, agentFrameTiming{}
			}
			switch kind.String() {
			case "message", "tool-result":
				output = true
			default:
				output = false
			}
			continue
		}
		value, err := d.ReadValue()
		if err != nil {
			return nil, agentFrameTiming{}
		}
		switch name {
		case "kind":
			output = false
		case "publishedAt":
			if !hasPublishedAt && len(value) <= 16 {
				if at, err := strconv.ParseInt(string(value), 10, 64); err == nil && at >= 0 && at <= maxEpochMillis {
					publishedAt = at
				}
			} else {
				publishedAt = -1
			}
			hasPublishedAt = true
		case "relayedAt":
			// The sender cannot supply Dispatch's time. Join adjacent members into one cut.
			end := int(d.InputOffset())
			if last := len(relayFields) - 1; last >= 0 && relayFields[last].end == start {
				relayFields[last].end = end
			} else {
				relayFields = append(relayFields, span{start, end})
			}
		}
	}
	if token, err := d.ReadToken(); err != nil || token.Kind() != '}' {
		return nil, agentFrameTiming{}
	}
	closing := int(d.InputOffset()) - 1
	if len(bytes.Trim(data[closing+1:], " \t\r\n")) != 0 {
		return nil, agentFrameTiming{}
	}
	if !output {
		publishedAt = -1
	}
	if len(relayFields) == 0 {
		if publishedAt < 0 {
			return data, agentFrameTiming{}
		}
		return data, agentFrameTiming{publishedAt: publishedAt, closing: closing}
	}
	clean := make([]byte, 0, len(data))
	copied := 0
	for _, field := range relayFields {
		clean = append(clean, data[copied:field.start]...)
		copied = field.end
		if field.start == opening {
			// The removed prefix had no leading comma, so cut the one before the next member.
			copied += bytes.IndexByte(data[copied:closing], ',') + 1
		}
	}
	clean = append(clean, data[copied:closing]...)
	timing := agentFrameTiming{}
	if publishedAt >= 0 {
		timing = agentFrameTiming{publishedAt: publishedAt, closing: len(clean)}
	}
	return append(clean, data[closing:]...), timing
}

// relay stamps the actual relay time even when the publisher's wall clock is ahead. A negative
// publish-to-relay duration never enters the histogram.
func (t agentFrameTiming) relay(data []byte, at time.Time) ([]byte, int64, bool) {
	relayedAt := at.UnixMilli()
	if relayedAt < 0 || relayedAt > maxEpochMillis {
		return data, 0, false
	}
	const member = `,"relayedAt":`
	stamped := make([]byte, 0, len(data)+len(member)+16)
	stamped = append(stamped, data[:t.closing]...)
	stamped = append(stamped, member...)
	stamped = strconv.AppendInt(stamped, relayedAt, 10)
	return append(stamped, data[t.closing:]...), relayedAt - t.publishedAt, relayedAt >= t.publishedAt
}
