package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/metrics"
	"github.com/sjawhar/envoy/internal/testwait"
)

// plannerSessionID is the session whose conversation the agent views below watch: an agent view
// names a session uuid.
const plannerSessionID = "01a0e090-4848-7473-acc5-fc96e6a646d3"

// reviewerSessionID is a second session, for a page watching two at once.
const reviewerSessionID = "6f1c5b1e-8a3c-4b7e-9a51-0d2f3c4b5a69"

// agentFrame reads the next frame but a heartbeat, which must be sub's agent frame named event, and
// answers its data.
func (c *socketClient) agentFrame(t *testing.T, sub, event string) string {
	t.Helper()
	frame := c.next(t, "the "+event+" of "+sub)
	agent, ok := frame.(LiveAgentFrame)
	if !ok || agent.Sub != sub || agent.Event != event {
		t.Fatalf("frame = %+v, want the %s of %s", frame, event, sub)
	}
	return string(agent.Data)
}

// endedAs reads the next frame but a heartbeat, which must end sub, and answers its reason.
func (c *socketClient) endedAs(t *testing.T, sub string) string {
	t.Helper()
	frame := c.next(t, "the end of "+sub)
	ended, ok := frame.(LiveEnded)
	if !ok || ended.Sub != sub {
		t.Fatalf("frame = %+v, want the end of %s", frame, sub)
	}
	return ended.Reason
}

// subscribeAgent subscribes sub to session's conversation.
func (c *socketClient) subscribeAgent(t *testing.T, sub, session string) {
	t.Helper()
	c.send(t, liveSubscribe(sub, agentView(session), ""))
}

// refusedViewWhy is the why of the span a test holds after the socket refused an agent view
// (testwait.Span).
const refusedViewWhy = "a view the kind refused yet started would send from a goroutine of its own, which no state the test reads " +
	"reports before it runs, no later frame of the page is ordered after (the socket answers a page's frame on the hub's queue, " +
	"which its writer sends ahead of the stream's, and another view's frames come from a goroutine of their own), " +
	"and synctest cannot wait for, since the socket's server does real network I/O"

func TestAgentStreamRelaysTheSessionsOwnReplayThenItsLiveFrames(t *testing.T) {
	t.Parallel()
	source := &heldReplaySource{
		Memory:  agentstream.NewMemory(),
		held:    plannerSessionID,
		asked:   make(chan *heldReplay, 1),
		release: make(chan struct{}),
	}
	release := sync.OnceFunc(func() { close(source.release) })
	defer release()
	const legacy = `{"v":1,"kind":"message","seq":7}`
	const replay = `{"v":1,"session_id":"` + plannerSessionID + `","frames":[{"v":1,"kind":"message","seq":6,"publishedAt":1,"relayedAt":2}]}`
	source.SetReplay(plannerSessionID, agentstream.Frame(replay))
	fake := clocktest.New(time.Now())
	registry := metrics.New()
	rig := newLiveSocketRig(t, testServerOptions{
		agentStream: source, clock: fake, metrics: registry,
		liveSocketPingClock: clocktest.Held(), liveSocketClock: clocktest.Held(),
	}, nil)
	writer := newIdleWriterHold(t)
	rig.served.liveWriterBeforePick = writer.beforePick
	writer.holdNext()
	client := rig.dial(t, asUser("alice"))
	writer.waitHeld(t)
	socket := rig.sockets(t, 1)[0]
	client.subscribeAgent(t, "agent", plannerSessionID)
	testwait.Receive(t, "the session's replay request", source.asked)

	// Hold the writer while the replay and live output enter its queue, then move the relay clock.
	source.Publish(plannerSessionID, agentstream.Frame(legacy))
	publishedAt := fake.Now()
	const body = `{"v":1,"kind":"message","seq":8,"message":{"at":50,"id":"reply","parts":[],"role":"assistant","streaming":true},"extra":{"number":9007199254740993}`
	frame := fmt.Sprintf(`%s,"publishedAt":%d,"relayedAt":1}`, body, publishedAt.UnixMilli())
	source.Publish(plannerSessionID, agentstream.Frame(frame))
	const tool = `{"v":1,"kind":"tool-result","seq":9,"publishedAt":%d}`
	future := publishedAt.Add(time.Second).UnixMilli()
	source.Publish(plannerSessionID, agentstream.Frame(fmt.Sprintf(tool, future)))
	// This unstamped frame is a barrier after the timed writes and their observations.
	const barrier = `{"v":1,"kind":"message","seq":10}`
	source.Publish(plannerSessionID, agentstream.Frame(barrier))
	release()
	waitUntil(t, "the responder, replay and four live frames queued behind the writer", func() bool {
		return len(socket.stream) == 6
	})
	fake.Set(publishedAt.Add(25 * time.Millisecond))
	writer.release()

	// Every view opens by saying whether the session is answering at all: an empty transcript
	// means one thing for a session that answers and another for one nobody is listening for.
	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the first frame's data is %s, want the responder verdict", data)
	}
	if data := client.agentFrame(t, "agent", "replay"); data != replay {
		t.Fatalf("the second frame's data is %s, want the session's replay", data)
	}
	// The session publishes only while a viewer is attached, so the relay must have told it so
	// before any turn ran — not on its first ten-second re-arm.
	if got := source.Watches(plannerSessionID); got < 1 {
		t.Fatalf("the relay armed the session %d times, want at least 1", got)
	}

	if data := client.agentFrame(t, "agent", "frame"); data != legacy {
		t.Fatalf("the legacy live frame's data is %s, want the published frame", data)
	}

	want := fmt.Sprintf(`%s,"publishedAt":%d,"relayedAt":%d}`, body, publishedAt.UnixMilli(), fake.Now().UnixMilli())
	if data := client.agentFrame(t, "agent", "frame"); data != want {
		t.Fatalf("the timed live frame's data is %s, want %s", data, want)
	}
	want = fmt.Sprintf(`{"v":1,"kind":"tool-result","seq":9,"publishedAt":%d,"relayedAt":%d}`, future, fake.Now().UnixMilli())
	if data := client.agentFrame(t, "agent", "frame"); data != want {
		t.Fatalf("the future-stamped frame's data is %s, want the actual relay stamp %s", data, want)
	}
	if data := client.agentFrame(t, "agent", "frame"); data != barrier {
		t.Fatalf("the last unstamped frame's data is %s, want %s", data, barrier)
	}
	samples := scrape(t, registry)
	if !strings.Contains(samples, "\nenvoy_dispatch_agent_frame_relay_seconds_count 1\n") ||
		!strings.Contains(samples, "\nenvoy_dispatch_agent_frame_relay_seconds_sum 0.025\n") {
		t.Fatalf("the registry must count only the timed live write and its 25ms queue wait:\n%s", samples)
	}
}

func TestAgentStreamRelayOnlyMeasuresValidLiveTiming(t *testing.T) {
	t.Parallel()
	fake := clocktest.New(time.UnixMilli(1000))
	var wire agentFrameWire
	for _, row := range []struct {
		name, input, want string
		millis            int64
		measured          bool
	}{
		{
			name:     "tool result",
			input:    `{"v":1,"kind":"tool-result","publishedAt":980}`,
			want:     `{"v":1,"kind":"tool-result","publishedAt":980,"relayedAt":1000}`,
			millis:   20,
			measured: true,
		},
		{
			name:     "same millisecond",
			input:    `{"v":1,"kind":"message","publishedAt":1000}`,
			want:     `{"v":1,"kind":"message","publishedAt":1000,"relayedAt":1000}`,
			measured: true,
		},
		{
			name:  "missing publish stamp",
			input: `{"v":1,"kind":"message","relayedAt":900}`,
			want:  `{"v":1,"kind":"message"}`,
		},
		{
			name:  "malformed publish stamp",
			input: `{"v":1,"kind":"message","publishedAt":{"relayedAt":950},"relayedAt":900}`,
			want:  `{"v":1,"kind":"message","publishedAt":{"relayedAt":950}}`,
		},
		{
			name:  "duplicate publish stamp cannot be measured",
			input: `{"v":1,"kind":"message","publishedAt":900,"published\u0041t":950}`,
			want:  `{"v":1,"kind":"message","publishedAt":900,"published\u0041t":950}`,
		},
		{
			name:   "publisher clock ahead",
			input:  `{"v":1,"kind":"message","publishedAt":1001}`,
			want:   `{"v":1,"kind":"message","publishedAt":1001,"relayedAt":1000}`,
			millis: -1,
		},
		{
			name:     "only the relay can set its stamp",
			input:    `{"relayed\u0041t":1,"relayedAt":2,"v":1,"kind":"messag\u0065","relayedAt":3,"publishedAt":950}`,
			want:     `{"v":1,"kind":"messag\u0065","publishedAt":950,"relayedAt":1000}`,
			millis:   50,
			measured: true,
		},
		{
			name:  "control frame",
			input: `{"v":1,"kind":"context","publishedAt":950}`,
			want:  `{"v":1,"kind":"context","publishedAt":950}`,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			got, timing := wire.prepare([]byte(row.input))
			var millis int64
			var measured bool
			if timing.closing != 0 {
				got, millis, measured = timing.relay(got, fake.Now())
			}
			if string(got) != row.want || millis != row.millis || measured != row.measured {
				t.Fatalf("got %s, %d ms, measured=%t; want %s, %d ms, measured=%t",
					got, millis, measured, row.want, row.millis, row.measured)
			}
		})
	}
}

// A session nobody answers for is a different statement from a session with an empty history,
// and it is the only thing that tells a plugin that cannot stream from one that has not spoken:
// every release that can stream answers the control subject, and none that cannot does. The
// relay says so on the wire rather than leaving a viewer waiting on a turn that cannot arrive.
func TestAgentStreamReportsASessionNobodyAnswersFor(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetResponder(plannerSessionID, false)
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)

	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":false}` {
		t.Fatalf("the first frame's data is %s, want the no-responder verdict", data)
	}
	// The view itself is healthy: a frame published to it still reaches the viewer, which is
	// what makes the verdict a statement about the session rather than about the relay.
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	if data := client.agentFrame(t, "agent", "frame"); data != `{"v":1,"kind":"message","seq":1}` {
		t.Fatalf("the live frame's data is %s, want the published frame", data)
	}
}

// A session that was not on its control subject when its viewer arrived may be later - a session
// restarted onto a plugin that streams - so every re-arm asks for its replay again, and the first
// answer delivers the history without the page subscribing again. Once it has answered, a re-arm
// only tells the session the viewer is still there.
//
// The re-arm runs on the server's clock, a fake the test moves to each re-arm only once the view
// has armed it, agentStreamWatchInterval past the one before.
func TestAgentStreamRearmsTheSessionAndDeliversItsReplayOnItsFirstAnswer(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetResponder(plannerSessionID, false)
	fake := clocktest.New(time.Now())
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source, clock: fake}, nil)
	// rearm moves the server's clock to the view's next re-arm once the view has armed it, and
	// waits for that re-arm's watch of the session. The view's re-arms fall on a grid one
	// agentStreamWatchInterval apart from the moment the view started, which is the fake's start,
	// since nothing moves the fake before the first re-arm, and the view arms each once the one
	// before has done its work. Each move reaches a re-arm's grid moment exactly, so the next is
	// armed agentStreamWatchInterval past the moment the last move reached.
	rearm := func() {
		t.Helper()
		watched := source.Watches(plannerSessionID)
		at := fake.Now().Add(agentStreamWatchInterval)
		fake.AwaitArmedAt(t, "the view's next re-arm of the session", at)
		fake.Set(at)
		waitUntil(t, "the re-arm's watch of the session", func() bool { return source.Watches(plannerSessionID) > watched })
	}
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":false}` {
		t.Fatalf("the first frame's data is %s, want the no-responder verdict", data)
	}
	rearm()
	rearm()

	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"late-replay"}`))
	rearm()
	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the frame after the session answered has data %s, want it responding", data)
	}
	if data := client.agentFrame(t, "agent", "replay"); data != `{"v":1,"kind":"late-replay"}` {
		t.Fatalf("the frame after the responder has data %s, want the session's replay", data)
	}
	// Once the session has answered, a re-arm should only watch. Wait for both ticks to finish
	// before publishing so any replay either tick sent would come before the live frame.
	rearm()
	rearm()
	fake.AwaitArmedAt(t, "the re-arm after both watches", fake.Now().Add(agentStreamWatchInterval))
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	if data := client.agentFrame(t, "agent", "frame"); data != `{"v":1,"kind":"message","seq":1}` {
		t.Fatalf("the frame after two re-arms has data %s, want the frame the session published: a re-arm after the session answered sent the page more", data)
	}
}

func TestAgentStreamWritesNothingToPostgres(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"replay-body"}`))
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)

	// The relay's promise is that a session's conversation reaches a viewer and is never written
	// down, so the proof is that not one row changes anywhere while frames flow.
	before := databaseFingerprint(t, rig.database)

	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	client.agentFrame(t, "agent", "responder")
	client.agentFrame(t, "agent", "replay")
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"tool-result","secret":"hunter2"}`))
	client.agentFrame(t, "agent", "frame")
	_ = client.conn.Close()
	rig.sockets(t, 0)

	after := databaseFingerprint(t, rig.database)
	for name, digest := range after {
		if digest != before[name] {
			t.Fatalf("relaying a session's conversation wrote to %s", name)
		}
	}
}

// A caller with no credential never gets a socket at all, so it never reaches the session it
// asked about. What a credential that does resolve may watch is the scope it holds, which
// TestAnAgentViewIsServedToThePersonScopeAndRefusedWithoutIt below decides.
func TestAgentStreamRefusesAViewerWithNoCredential(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)

	if status := rig.refused(t, nil); status != http.StatusUnauthorized {
		t.Fatalf("an anonymous viewer's upgrade answered %d, want 401", status)
	}
	if got := source.Watches(plannerSessionID); got != 0 {
		t.Fatalf("a refused viewer armed the session %d times, want 0", got)
	}
	if got := source.Viewers(plannerSessionID); got != 0 {
		t.Fatalf("a refused viewer holds %d subscriptions to the session's frames, want 0", got)
	}
}

// What a socket may watch is what its credential holds, not whether it is a browser: a personal
// token holding the person scope is served a session's conversation exactly as a person's cookie
// is, and a credential that holds no scope — another personal token, the deployment's shared
// token — is refused the view with the code the HTTP routes answer, OAUTH_SCOPE_REQUIRED, in a
// frame naming the scope it lacks. /ws/live is one socket serving every view, so this check is
// the view's own and not the route table's.
func TestAnAgentViewIsServedToThePersonScopeAndRefusedWithoutIt(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"replay-body"}`))
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)

	holder := rig.dial(t, withBearer(personalTokenHolding(t, rig.database, model.ScopePerson)))
	holder.subscribeAgent(t, "agent", plannerSessionID)
	if data := holder.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the person-scoped token's first frame is %s, want the responder verdict", data)
	}
	if data := holder.agentFrame(t, "agent", "replay"); data != `{"v":1,"kind":"replay-body"}` {
		t.Fatalf("the person-scoped token's second frame is %s, want the session's replay", data)
	}

	// Each refused caller asks after a second session, which no admitted viewer watches, so the
	// relay's own count proves the refusal stopped before the session was reached.
	for name, token := range map[string]string{
		"a personal token holding no scope": personalTokenHolding(t, rig.database),
		"the deployment's shared token":     "agent-token",
	} {
		client := rig.dial(t, withBearer(token))
		client.subscribeAgent(t, "agent", reviewerSessionID)
		refusal := client.refusal(t, "agent", apicode.OAuthScopeRequired.V1Name())
		if !strings.Contains(refusal.Message, model.ScopePerson) {
			t.Fatalf("%s was refused %q, which does not name the %s scope", name, refusal.Message, model.ScopePerson)
		}
		client.quiet(t, 300*time.Millisecond, refusedViewWhy, "after the agent view of "+name+" was refused")
		if got := source.Watches(reviewerSessionID); got != 0 {
			t.Fatalf("%s armed the session %d times, want 0", name, got)
		}
		if got := source.Viewers(reviewerSessionID); got != 0 {
			t.Fatalf("%s holds %d subscriptions to the session's frames, want 0", name, got)
		}
	}
}

func TestAgentStreamReportsADeploymentWithNoRelay(t *testing.T) {
	t.Parallel()
	rig := newLiveSocketRig(t, testServerOptions{}, nil)
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	client.refusal(t, "agent", "STREAM_UNAVAILABLE")
}

// A session id goes straight into a NATS subject, where `*` and `>` are wildcards: one view
// naming either would subscribe a single viewer to every armed session on the bus. The view is
// refused anything that is not a session uuid before it touches NATS at all.
func TestAgentStreamRefusesASessionIdThatIsNotAUUID(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))

	ids := []string{"*", ">", "planner-session", plannerSessionID + ".>", " "}
	for index, id := range ids {
		sub := fmt.Sprintf("agent-%d", index)
		client.subscribeAgent(t, sub, id)
		client.refusal(t, sub, "SESSION_ID_INPUT")
	}
	client.send(t, liveSubscribe("no-session", LiveView{DeliveryLiveView: DeliveryLiveView{Kind: liveAgentView}}, ""))
	client.refusal(t, "no-session", "SESSION_ID_INPUT")
	client.quiet(t, 300*time.Millisecond, refusedViewWhy, "after every refused session id")
	for _, id := range ids {
		if got := source.Watches(id); got != 0 {
			t.Fatalf("a refused session id %q reached the bus %d times, want 0", id, got)
		}
		if got := source.Viewers(id); got != 0 {
			t.Fatalf("a refused session id %q holds %d subscriptions, want 0", id, got)
		}
	}
}

// An agent view names its kind and its session and nothing else.
func TestAnAgentViewNamesItsKindAndItsSessionAlone(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))
	preset, query, at, session := 7, "repo=acme/widgets", "2026-10-14T09:00:00Z", plannerSessionID
	for _, frame := range []LiveSubscribe{
		liveSubscribe("a", LiveView{DeliveryLiveView: DeliveryLiveView{Kind: liveAgentView, Window: &DeliveryLiveWindow{Preset: &preset}}, SessionID: &session}, ""),
		liveSubscribe("b", LiveView{DeliveryLiveView: DeliveryLiveView{Kind: liveAgentView, Query: &query}, SessionID: &session}, ""),
		liveSubscribe("c", LiveView{DeliveryLiveView: DeliveryLiveView{Kind: liveAgentView, At: &at}, SessionID: &session}, ""),
	} {
		client.send(t, frame)
		client.refusal(t, frame.Sub, "INVALID_FRAME")
	}
	if got := source.Watches(plannerSessionID); got != 0 {
		t.Fatalf("a refused agent view armed the session %d times, want 0", got)
	}
}

// paddedFrame is a frame of exactly size bytes that names its place in the sequence.
func paddedFrame(seq, size int) agentstream.Frame {
	head := fmt.Sprintf(`{"seq":%d,"pad":"`, seq)
	return agentstream.Frame(head + strings.Repeat("x", size-len(head)-len(`"}`)) + `"}`)
}

// agentFrameOf reads the subscription's next frame, which must be agent's frame named event, and
// answers its data.
func agentFrameOf(t *testing.T, stream *gatedStream, event string) string {
	t.Helper()
	frame, ok := stream.next(t, "the "+event+" of agent").(LiveAgentFrame)
	if !ok || frame.Sub != "agent" || frame.Event != event {
		t.Fatalf("frame = %+v, want the %s of agent", frame, event)
	}
	return string(frame.Data)
}

// A view's budget is bytes, not frames: agentStreamBufferBytes of them. Everything published while
// its page reads nothing is held, up to the whole budget, and reaches the page in order. The
// subscription here waits for room as a socket's does while its page reads nothing, so it drains
// nothing of what the session publishes until the test lets it.
func TestAnAgentViewHoldsFramesWithinTheViewersBudget(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name   string
		frames int
		size   int
	}{
		{name: "200 small frames", frames: 200, size: 1 << 10},
		// A session snapshots a message at most every 100 ms, so a two-second replay wait on a
		// large message queues about this many snapshots of it.
		{name: "20 snapshots of a large message", frames: 20, size: 300 << 10},
		{name: "the whole budget", frames: agentStreamBufferBytes / (1 << 20), size: 1 << 20},
	} {
		t.Run(test.name, func(t *testing.T) {
			source := agentstream.NewMemory()
			_, _, _, served := newRegisteredTestServer(t, testServerOptions{agentStream: source})
			stream := newGatedStream()
			running := served.startAgentSubscription(t.Context(), stream, "agent", plannerSessionID)
			t.Cleanup(func() { testwait.Returns(t, "the agent view's goroutine to return once stopped", running.stop) })
			waitUntil(t, "the view arms the session", func() bool { return source.Watches(plannerSessionID) >= 1 })

			for index := range test.frames {
				source.Publish(plannerSessionID, paddedFrame(index, test.size))
			}
			close(stream.gate)

			agentFrameOf(t, stream, "responder")
			for index := range test.frames {
				if data := agentFrameOf(t, stream, "frame"); data != string(paddedFrame(index, test.size)) {
					t.Fatalf("frame %d is %d bytes, %.20q, want frame seq %d", index, len(data), data, index)
				}
			}
		})
	}
}

// A viewer that falls further behind than its budget ends its subscription rather than losing a
// frame. The relay never parses a frame, so it cannot tell a superseded snapshot from a tool
// result or from the settled frame of an earlier message; dropping the wrong one would leave a
// tool call reading "running…" with nothing later to correct it. Ending the subscription costs
// the page a subscribe, and the subscribe rebuilds from the session's own replay.
func TestAnAgentViewThatFallsPastItsBudgetEndsAsBehind(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	_, _, _, served := newRegisteredTestServer(t, testServerOptions{agentStream: source})
	stream := newGatedStream()
	running := served.startAgentSubscription(t.Context(), stream, "agent", plannerSessionID)
	t.Cleanup(func() { testwait.Returns(t, "the agent view's goroutine to return once stopped", running.stop) })
	waitUntil(t, "the view arms the session", func() bool { return source.Watches(plannerSessionID) >= 1 })

	// The whole budget, and then one frame more than it holds.
	frames := agentStreamBufferBytes / (1 << 20)
	for index := range frames {
		source.Publish(plannerSessionID, paddedFrame(index, 1<<20))
	}
	source.Publish(plannerSessionID, paddedFrame(frames, 64))
	close(stream.gate)
	if frame, ok := stream.next(t, "the responder").(LiveAgentFrame); !ok || frame.Event != "responder" {
		t.Fatalf("first frame = %+v, want the responder", frame)
	}
	// What was held before the view fell past its budget may still go, in order; after it, the end.
	for last := -1; ; {
		switch frame := stream.next(t, "the end of agent").(type) {
		case LiveAgentFrame:
			var seq int
			if _, err := fmt.Sscanf(string(frame.Data), `{"seq":%d,`, &seq); err != nil || frame.Event != "frame" || seq != last+1 {
				t.Fatalf("frame %+v after seq %d, want the next frame in order", frame, last)
			}
			last = seq
			continue
		case LiveEnded:
			if frame.Sub != "agent" || frame.Reason != "behind" {
				t.Fatalf("ended = %+v, want agent's, behind", frame)
			}
		default:
			t.Fatalf("frame = %+v, want agent's frames and then its end", frame)
		}
		break
	}
	waitUntil(t, "the view that fell behind leaves the session's frames", func() bool { return source.Viewers(plannerSessionID) == 0 })
}

// The relay ending a viewer, as a connection lost on the way to the page does, ends the
// subscription as dropped, and the socket stays open: the page subscribes again at once, and that
// subscription rebuilds from the session's replay.
func TestARelayDropEndsTheSubscriptionAsDropped(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"first-replay"}`))
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	client.agentFrame(t, "agent", "responder")
	client.agentFrame(t, "agent", "replay")

	source.Drop(plannerSessionID)
	if reason := client.endedAs(t, "agent"); reason != "dropped" {
		t.Fatalf("the dropped view ended %q, want dropped", reason)
	}
	// The view leaves the session's frames only once its last send has returned (relayAgentConversation
	// defers stopRelay), so once it has no viewer left, everything it sent is on the socket's stream,
	// and a frame the session publishes from then reaches no subscription. A probe view of another
	// session, subscribed now, queues its frames behind all of that, from a goroutine of its own, and
	// the socket writes its stream in order: the page reads the probe's first frame next only if
	// nothing of the ended view reached it after its end. The probe is under a sub of its own, so no
	// replacement of agent passes a stray frame of the ended view over before the page could read it.
	waitUntil(t, "the dropped view leaves the session's frames", func() bool { return source.Viewers(plannerSessionID) == 0 })
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	client.subscribeAgent(t, "probe", reviewerSessionID)
	client.agentFrame(t, "probe", "responder")
	if !client.open() {
		t.Fatalf("the socket ended with the view: %v", client.err)
	}

	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"second-replay"}`))
	client.subscribeAgent(t, "agent", plannerSessionID)
	client.agentFrame(t, "agent", "responder")
	if data := client.agentFrame(t, "agent", "replay"); data != `{"v":1,"kind":"second-replay"}` {
		t.Fatalf("the subscribe after the drop replays %s, want the session's replay as it is now", data)
	}
}

// A frame is the session's own bytes, which Dispatch never parses but has to carry as JSON: one
// that is not JSON is skipped, as a replay that is not is, rather than closing the page's socket
// (the writer closes a socket with 1011 for a frame it cannot encode). The subscription counts what
// it skipped in one WARN when it ends, the count alone and never the bytes.
func TestAFrameThatIsNotJSONIsSkipped(t *testing.T) {
	// Not parallel: it swaps the default logger (logtest.SetDefault).
	logs := &storetest.LockedLog{}
	logtest.SetDefault(t, slog.NewTextHandler(logs, nil))
	source := agentstream.NewMemory()
	source.SetReplay(plannerSessionID, agentstream.Frame(`replay-secret not json`))
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the first frame's data is %s, want the session responding", data)
	}

	source.Publish(plannerSessionID, agentstream.Frame(`frame-secret not json`))
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	source.Publish(plannerSessionID, agentstream.Frame(`{"half-secret":`))
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":2}`))
	for _, want := range []string{`{"v":1,"kind":"message","seq":1}`, `{"v":1,"kind":"message","seq":2}`} {
		if data := client.agentFrame(t, "agent", "frame"); data != want {
			t.Fatalf("the next frame's data is %s, want %s: a frame that is not JSON was not skipped", data, want)
		}
	}
	if !client.open() {
		t.Fatalf("the socket ended: %v", client.err)
	}

	client.send(t, LiveUnsubscribe{Type: "unsubscribe", Sub: "agent"})
	const message = "dispatch: skipped agent frames that are not JSON"
	waitUntil(t, "the ended view logs what it skipped", func() bool { return logs.Lines(message) != "" })
	lines := logs.Lines(message)
	if strings.Count(lines, message) != 1 || !strings.Contains(lines, "level=WARN") || !strings.Contains(lines, "skipped=3") {
		t.Fatalf("the view logged %q, want one WARN counting 3 skipped frames", lines)
	}
	if strings.Contains(logs.String(), "secret") {
		t.Fatalf("a skipped frame's bytes reached the log: %s", logs.String())
	}
}

// One page's socket carries every agent view it shows: each subscription relays its own session
// alone, and one that stops leaves the session's frames while the other goes on.
func TestTwoAgentViewsShareOneSocket(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	source.SetReplay(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"planner-replay"}`))
	source.SetResponder(reviewerSessionID, true)
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source}, nil)
	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "planner", plannerSessionID)
	client.subscribeAgent(t, "reviewer", reviewerSessionID)

	// The two subscriptions run beside each other, so their opening frames interleave as they
	// will; each sub's own come in order.
	want := map[string][]string{
		"planner":  {`responder {"v":1,"responding":true}`, `replay {"v":1,"kind":"planner-replay"}`},
		"reviewer": {`responder {"v":1,"responding":true}`},
	}
	for len(want["planner"])+len(want["reviewer"]) > 0 {
		frame, ok := client.next(t, "the views' opening frames").(LiveAgentFrame)
		if !ok || len(want[frame.Sub]) == 0 || want[frame.Sub][0] != frame.Event+" "+string(frame.Data) {
			t.Fatalf("frame = %+v, want the next of %v", frame, want)
		}
		want[frame.Sub] = want[frame.Sub][1:]
	}

	source.Publish(reviewerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	if data := client.agentFrame(t, "reviewer", "frame"); data != `{"v":1,"kind":"message","seq":1}` {
		t.Fatalf("the reviewer's frame has data %s", data)
	}
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":2}`))
	if data := client.agentFrame(t, "planner", "frame"); data != `{"v":1,"kind":"message","seq":2}` {
		t.Fatalf("the planner's frame has data %s", data)
	}

	client.send(t, LiveUnsubscribe{Type: "unsubscribe", Sub: "planner"})
	waitUntil(t, "the unsubscribed view leaves the planner's frames", func() bool { return source.Viewers(plannerSessionID) == 0 })
	if got := source.Viewers(reviewerSessionID); got != 1 {
		t.Fatalf("the reviewer's frames have %d viewers after the planner's view stopped, want 1", got)
	}
	// Leaving the session's frames is the planner's view's last act, so from here it sends nothing,
	// and seq 3 reaches no subscription. What the view sent before is on the socket's stream ahead
	// of seq 4, which the reviewer's view queues next, or is passed over as a frame of a view the
	// page unsubscribed (endLive); the socket writes its stream in order. So the page reads seq 4
	// next only if nothing of the planner's view reached it after the unsubscribe.
	source.Publish(plannerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":3}`))
	source.Publish(reviewerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":4}`))
	if data := client.agentFrame(t, "reviewer", "frame"); data != `{"v":1,"kind":"message","seq":4}` {
		t.Fatalf("the frame after the planner's view stopped has data %s, want the reviewer's", data)
	}
}

// heldReplaySource is the in-memory relay but for one session whose replay request waits until it
// is released or its request's context ends, as a session slow to answer holds a real request up to
// its timeout. Each request of the held session sends asked a record of its own (heldReplay), so
// how one request ended is never read as another's.
type heldReplaySource struct {
	*agentstream.Memory
	held    string
	asked   chan *heldReplay
	release chan struct{}
}

// heldReplay is one replay request of the held session.
type heldReplay struct {
	mu sync.Mutex
	// ended is the error the request ended with, its context's, and nil while it still waits.
	ended error
}

func (s *heldReplaySource) Replay(ctx context.Context, sessionID string) (agentstream.Frame, error) {
	if sessionID == s.held {
		request := &heldReplay{}
		s.asked <- request
		select {
		case <-s.release:
		case <-ctx.Done():
			request.end(ctx.Err())
			return nil, ctx.Err()
		}
	}
	return s.Memory.Replay(ctx, sessionID)
}

// end records how the request ended.
func (r *heldReplay) end(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ended = err
}

// endedWith is the error the request ended with, its context's, and nil while it still waits.
func (r *heldReplay) endedWith() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ended
}

func TestAgentStreamRetriesTimedOutReplayWithoutInterruptingLiveFrames(t *testing.T) {
	t.Parallel()
	const replayFrame = `{"v":1,"kind":"late-replay"}`
	memory := agentstream.NewMemory()
	memory.SetReplay(plannerSessionID, agentstream.Frame(replayFrame))
	source := &heldReplaySource{Memory: memory, held: plannerSessionID, asked: make(chan *heldReplay, 4), release: make(chan struct{})}
	fake := clocktest.New(time.Now())
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source, clock: fake}, nil)

	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "agent", plannerSessionID)
	initial := testwait.Receive(t, "the first replay request", source.asked)
	fake.Set(fake.Now().Add(agentStreamReplayTimeout))
	if data := client.agentFrame(t, "agent", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the timed-out replay sent responder data %s, want responding:true", data)
	}
	if err := initial.endedWith(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the first replay ended with %v, want its deadline", err)
	}

	retryAt := fake.Now().Add(agentStreamWatchInterval)
	fake.AwaitArmedAt(t, "the first watch after the timeout", retryAt)
	fake.Set(retryAt)
	retry := testwait.Receive(t, "the replay retry on that watch", source.asked)
	const liveFrame = `{"v":1,"kind":"message","seq":7}`
	memory.Publish(plannerSessionID, agentstream.Frame(liveFrame))
	if data := client.agentFrame(t, "agent", "frame"); data != liveFrame {
		t.Fatalf("while the retry waited, the live frame was %s, want %s", data, liveFrame)
	}

	fake.Set(retryAt.Add(agentStreamReplayTimeout))
	nextWatch := retryAt.Add(agentStreamWatchInterval)
	fake.AwaitArmedAt(t, "the next watch after the retry timed out", nextWatch)
	if err := retry.endedWith(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the retry ended with %v, want its deadline", err)
	}
	fake.Set(nextWatch)
	testwait.Receive(t, "another replay retry on the next watch", source.asked)
	close(source.release)
	if data := client.agentFrame(t, "agent", "replay"); data != replayFrame {
		t.Fatalf("the same subscription received replay %s, want %s", data, replayFrame)
	}
}

// A session's replay can take up to two seconds to answer, and it is asked on the subscription's
// own goroutine: the socket's read loop goes on taking the page's frames, so another view on the
// same socket opens while the replay waits, and an unsubscribe ends the waiting view at once,
// cancelling its request rather than waiting the request out.
//
// The replay's own timeout (agentStreamReplayTimeout) runs on the server's clock, a fake no one
// moves here, so the held request ends only by the release or by its view's end, however long a
// loaded machine takes between the request and the row's checks. A read loop that waits on the
// replay never opens the second view, and a view that waits its request out never ends it
// cancelled, so either fails by the name of the wait it holds.
func TestAnAgentViewAsksForItsReplayOffTheReadLoop(t *testing.T) {
	t.Parallel()
	memory := agentstream.NewMemory()
	memory.SetResponder(plannerSessionID, true)
	memory.SetResponder(reviewerSessionID, true)
	source := &heldReplaySource{Memory: memory, held: plannerSessionID, asked: make(chan *heldReplay, 4), release: make(chan struct{})}
	t.Cleanup(func() { close(source.release) })
	// The server's clock is held: the replay's wait (agentStreamReplayTimeout) never ends on it, and
	// neither does any other timer of the server's, so a row that came to wait on one would reach
	// the binary's deadline, where testwait ends it by name.
	rig := newLiveSocketRig(t, testServerOptions{agentStream: source, clock: clocktest.Held()}, nil)

	client := rig.dial(t, asUser("alice"))
	client.subscribeAgent(t, "planner", plannerSessionID)
	replay := testwait.Receive(t, "the planner's view's request for its replay", source.asked)
	client.subscribeAgent(t, "reviewer", reviewerSessionID)
	// The planner's view answers only once its replay has ended, which nothing ends yet, so the
	// first frame is the reviewer's.
	if data := client.agentFrame(t, "reviewer", "responder"); data != `{"v":1,"responding":true}` {
		t.Fatalf("the reviewer's first frame has data %s", data)
	}
	if ended := replay.endedWith(); ended != nil {
		t.Fatalf("the reviewer's view opened once the planner's replay had ended (%v), want it opened while that replay waited", ended)
	}

	client.send(t, LiveUnsubscribe{Type: "unsubscribe", Sub: "planner"})
	waitUntil(t, "the unsubscribed view's end", func() bool { return memory.Viewers(plannerSessionID) == 0 })
	if cancelled := replay.endedWith(); !errors.Is(cancelled, context.Canceled) {
		t.Fatalf("the planner's replay ended %v, want it cancelled by its unsubscribe", cancelled)
	}
	// Leaving the session's frames is the planner's view's last act, so from here it sends nothing.
	// What it sent before is on the socket's stream ahead of a frame the reviewer's view queues now,
	// or is passed over as a frame of a view the page unsubscribed (endLive); the socket writes its
	// stream in order. So the page reads the reviewer's frame next only if nothing of the planner's
	// view reached it after the unsubscribe.
	memory.Publish(reviewerSessionID, agentstream.Frame(`{"v":1,"kind":"message","seq":1}`))
	if data := client.agentFrame(t, "reviewer", "frame"); data != `{"v":1,"kind":"message","seq":1}` {
		t.Fatalf("the frame after the waiting view was unsubscribed has data %s, want the reviewer's", data)
	}
}

// failingSource is the in-memory relay whose subscribe or watch fails, as a NATS connection that is
// closed or reconnecting fails them.
type failingSource struct {
	*agentstream.Memory
	subscribe, watch error
}

func (s *failingSource) Subscribe(sessionID string, deliver func(agentstream.Frame)) (func(), error) {
	if s.subscribe != nil {
		return nil, s.subscribe
	}
	return s.Memory.Subscribe(sessionID, deliver)
}

func (s *failingSource) Watch(sessionID string) error {
	if s.watch != nil {
		return s.watch
	}
	return s.Memory.Watch(sessionID)
}

// A relay that cannot subscribe the view or tell the session it is attached ends the subscription
// as dropped, so its page subscribes again rather than watching a session that never hears of it;
// and it waits agentStreamRetry on the server's clock first, so a relay that keeps failing is asked
// again at that pace rather than as fast as the page can subscribe. The server's clock is a fake
// the test moves to the retry only once the view has armed it, having read that the view holds no
// subscription to the session's frames and has sent nothing.
func TestAnAgentViewWhoseRelayFailsEndsAsDropped(t *testing.T) {
	t.Parallel()
	for name, source := range map[string]*failingSource{
		"its subscribe": {Memory: agentstream.NewMemory(), subscribe: errors.New("nats: connection closed")},
		"its watch":     {Memory: agentstream.NewMemory(), watch: errors.New("nats: connection reconnecting")},
	} {
		t.Run(name, func(t *testing.T) {
			fake := clocktest.New(time.Now())
			_, _, _, served := newRegisteredTestServer(t, testServerOptions{agentStream: source, clock: fake})
			stream := newGatedStream()
			close(stream.gate)
			retry := fake.Now().Add(agentStreamRetry)
			// A timer of the server's own due at the same moment would answer a wait for one armed
			// there, so the wait counts the view's retry past those armed before the view started.
			before := 0
			for _, at := range fake.Armed() {
				if at.Equal(retry) {
					before++
				}
			}
			running := served.startAgentSubscription(t.Context(), stream, "agent", plannerSessionID)
			t.Cleanup(func() { testwait.Returns(t, "the agent view's goroutine to return once stopped", running.stop) })
			fake.AwaitArmedCountAt(t, "the failed view's retry", retry, before+1)
			// The view waits out its retry having let go of the session's frames and sent nothing.
			if got := source.Viewers(plannerSessionID); got != 0 {
				t.Fatalf("the failed view holds %d subscriptions to the session's frames while it waits its retry, want 0", got)
			}
			if queued := len(stream.frames); queued != 0 {
				t.Fatalf("the failed view sent %d frames before the server's clock reached its retry (%s)", queued, agentStreamRetry)
			}
			fake.Set(retry)
			ended, ok := stream.next(t, "agent's end").(LiveEnded)
			if !ok || ended.Sub != "agent" || ended.Reason != "dropped" {
				t.Fatalf("the first frame of a view whose relay failed = %+v, want its end, dropped", ended)
			}
			waitUntil(t, "the failed view leaves the session's frames", func() bool {
				return source.Viewers(plannerSessionID) == 0
			})
		})
	}
}

// GET /api/v1/agents/{session_id}/stream is gone; the test hook that feeds the in-memory relay
// stays, since the browser suite's agent views read from it.
func TestTheAgentStreamRouteIsGone(t *testing.T) {
	t.Parallel()
	source := agentstream.NewMemory()
	rig := newLiveSocketRig(t, testServerOptions{testHooks: true, agentStream: source}, nil)
	if response := dispatchRequest(t, rig.handler, http.MethodGet, "/api/v1/agents/"+plannerSessionID+"/stream", nil, "alice"); response.Code != http.StatusNotFound {
		t.Errorf("GET the agent stream: status=%d, want 404", response.Code)
	}
	if response := dispatchRequest(t, rig.handler, http.MethodPost, "/api/v1/agents/"+plannerSessionID+"/stream/_test/publish?as=replay", map[string]any{"v": 1}, "alice"); response.Code != http.StatusOK {
		t.Fatalf("the publish hook: status=%d body=%s, want 200", response.Code, response.Body.String())
	}
	if replay, err := source.Replay(t.Context(), plannerSessionID); err != nil || string(replay) != `{"v":1}` {
		t.Fatalf("the hook set the replay %s (%v), want the body it was sent", replay, err)
	}
}

// The responder test hook refuses a member it does not declare, as every test hook does
// (decodeJSONTestHook): a browser row that misspells `responding` would otherwise be answered 200
// with the session's verdict left as it was.
func TestTheResponderTestHookRefusesAMemberItDoesNotDeclare(t *testing.T) {
	t.Parallel()
	rig := newLiveSocketRig(t, testServerOptions{testHooks: true, agentStream: agentstream.NewMemory()}, nil)
	hook := "/api/v1/agents/" + plannerSessionID + "/stream/_test/publish?as=responder"
	refused := dispatchRequest(t, rig.handler, http.MethodPost, hook, map[string]any{"responding": true, "respondng": true}, "alice")
	if refused.Code != http.StatusBadRequest {
		t.Fatalf("the responder hook sent a member it does not declare: status=%d body=%s, want 400", refused.Code, refused.Body.String())
	}
	if !strings.Contains(refused.Body.String(), "respondng") {
		t.Fatalf("the refusal is %s, want it naming the member respondng", refused.Body.String())
	}
	if taken := dispatchRequest(t, rig.handler, http.MethodPost, hook, map[string]any{"responding": true}, "alice"); taken.Code != http.StatusOK {
		t.Fatalf("the responder hook sent only the member it declares: status=%d body=%s, want 200", taken.Code, taken.Body.String())
	}
}
