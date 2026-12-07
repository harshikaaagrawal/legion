package agentstream_test

//ci:reads packages/contracts/fixtures/agent-stream-stop.json TestTheStopShapesAreTheContractsFixtures

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream"
	"github.com/sjawhar/envoy/internal/dispatch/agentstream/agentstreamtest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// controlResponder is a session on its control subject, answering every replay request with
// history, as both plugins do; refused records each publish the server refused it.
type controlResponder struct {
	replies atomic.Int32
	mu      sync.Mutex
	reply   string
	refused []string
}

func startControlResponder(t *testing.T, uri, seed, sessionID string, history []byte) *controlResponder {
	t.Helper()
	responder := &controlResponder{}
	conn, err := testnats.ConnectSeed(t, uri, seed, natsgo.ErrorHandler(func(_ *natsgo.Conn, _ *natsgo.Subscription, err error) {
		responder.mu.Lock()
		defer responder.mu.Unlock()
		responder.refused = append(responder.refused, err.Error())
	}))
	if err != nil {
		t.Fatalf("connect as session %s: %v", sessionID, err)
	}
	t.Cleanup(conn.Close)
	if _, err := conn.Subscribe(contracts.AgentStreamControlSubject(sessionID), func(msg *natsgo.Msg) {
		if msg.Reply == "" {
			return
		}
		responder.mu.Lock()
		responder.reply = msg.Reply
		responder.mu.Unlock()
		responder.replies.Add(1)
		_ = msg.Respond(history)
	}); err != nil {
		t.Fatalf("subscribe the control subject of %s: %v", sessionID, err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush the subscription: %v", err)
	}
	return responder
}

func (r *controlResponder) refusals() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.refused)
}

// A session holding only its own grant answers Dispatch's replay request, which asks on a reply
// subject naming that session (bus.SessionReplySubject), and Replay returns the history. The
// control is the request Replay made before, on nats.go's own request inbox: the same session's
// answer to it is refused by the server and the request waits out its deadline, so the grant the
// session holds is one that would keep its history from the viewer had Replay not moved.
func TestAReplayIsAnsweredUnderTheSessionsOwnGrant(t *testing.T) {
	const sessionID = "ses_replay"
	history := []byte(`{"v":1,"type":"replay","frames":[]}`)
	uri, dispatch, seeds := agentstreamtest.Hub(t, sessionID)
	responder := startControlResponder(t, uri, seeds[sessionID], sessionID, history)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	replay, err := agentstream.NewNATS(dispatch).Replay(ctx, sessionID)
	if err != nil || string(replay) != string(history) {
		t.Fatalf("Replay answered %q, %v; want the session's history %q", replay, err, history)
	}
	responder.mu.Lock()
	reply := responder.reply
	responder.mu.Unlock()
	if !bus.SubjectContains(bus.SessionReplies(sessionID), reply) {
		t.Fatalf("the replay asked on reply subject %q, which the session's grant entry %q does not admit", reply, bus.SessionReplies(sessionID))
	}

	before := responder.replies.Load()
	oldCtx, oldCancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer oldCancel()
	if answer, err := dispatch.RequestWithContext(oldCtx, contracts.AgentStreamControlSubject(sessionID), []byte(`{"v":1,"type":"replay"}`)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the request on nats.go's own inbox answered %v, %v; want its deadline, the session's answer refused", answer, err)
	}
	refusals := testwait.Until(t, "the server to refuse the session's one answer on nats.go's request inbox (the refusals last read)", func() ([]string, bool) {
		refusals := responder.refusals()
		if len(refusals) > 1 {
			t.Fatalf("the server refused the session %v, want exactly its one answer on nats.go's request inbox", refusals)
		}
		return refusals, len(refusals) == 1
	})
	if refusal := refusals[0]; !strings.Contains(refusal, `Permissions Violation for Publish to "`+natsgo.InboxPrefix) {
		t.Fatalf("the server refused %q, want the answer on nats.go's request inbox", refusal)
	}
	// Read only now: the request's deadline can pass before the session's callback runs, and the
	// refusal above comes after that callback counted the request and answered it.
	if responder.replies.Load() != before+1 {
		t.Fatalf("the session heard %d requests after Replay, want the one", responder.replies.Load()-before)
	}
}

// No subscriber, a subscriber that stays silent, and a subscriber that sends an empty reply
// have distinct answers. The relay retries the first two and accepts the last as empty history.
func TestAReplayDistinguishesNoResponderTimeoutAndEmptyReply(t *testing.T) {
	uri, dispatch, seeds := agentstreamtest.Hub(t, "ses_silent", "ses_empty")
	silent, err := testnats.ConnectSeed(t, uri, seeds["ses_silent"])
	if err != nil {
		t.Fatalf("connect the silent session: %v", err)
	}
	t.Cleanup(silent.Close)
	if _, err := silent.SubscribeSync(contracts.AgentStreamControlSubject("ses_silent")); err != nil {
		t.Fatalf("subscribe the silent session: %v", err)
	}
	if err := silent.Flush(); err != nil {
		t.Fatalf("flush the silent session: %v", err)
	}
	startControlResponder(t, uri, seeds["ses_empty"], "ses_empty", nil)
	source := agentstream.NewNATS(dispatch)

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if replay, err := source.Replay(ctx, "ses_nobody"); !errors.Is(err, agentstream.ErrNoResponder) || replay != nil {
		t.Fatalf("a replay nobody listens for answered %q, %v; want ErrNoResponder", replay, err)
	}

	silentCtx, silentCancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer silentCancel()
	if replay, err := source.Replay(silentCtx, "ses_silent"); !errors.Is(err, context.DeadlineExceeded) || len(replay) != 0 {
		t.Fatalf("a replay a silent session holds answered %q, %v; want the deadline error", replay, err)
	}

	if replay, err := source.Replay(ctx, "ses_empty"); err != nil || len(replay) != 0 {
		t.Fatalf("an explicitly empty replay answered %q, %v; want empty history and no error", replay, err)
	}
}

func interruptSubscription(t *testing.T, uri, seed, sessionID string) *natsgo.Subscription {
	t.Helper()
	conn, err := testnats.ConnectSeed(t, uri, seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	sub, err := conn.SubscribeSync(contracts.AgentStreamControlSubject(sessionID))
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	return sub
}

func TestAnInterruptIsAnsweredUnderTheSessionsOwnGrant(t *testing.T) {
	const sessionID = "ses_interrupt"
	uri, dispatch, seeds := agentstreamtest.Hub(t, sessionID)
	sub := interruptSubscription(t, uri, seeds[sessionID], sessionID)
	checkInterruptRoundTrip(t, agentstream.NewNATS(dispatch), sub, sessionID, "turn-1",
		[]byte(`{"v":1,"type":"interrupt","turnId":"turn-1"}`))
}

func checkInterruptRoundTrip(t *testing.T, source *agentstream.NATS, sub *natsgo.Subscription, sessionID, turnID string, want []byte) {
	t.Helper()
	ctx := testwait.Context(t)
	type result struct {
		answer agentstream.Frame
		err    error
	}
	replied := make(chan result, 1)
	go func() {
		answer, err := source.Interrupt(ctx, ctx, sessionID, turnID)
		replied <- result{answer, err}
	}()
	request, err := sub.NextMsgWithContext(ctx)
	if err != nil {
		t.Fatalf("read the interrupt request: %v", err)
	}
	if !bus.SubjectContains(bus.SessionReplies(sessionID), request.Reply) {
		t.Fatalf("reply subject %q is outside the session's grant", request.Reply)
	}
	var gotJSON, wantJSON any
	if json.Unmarshal(request.Data, &gotJSON) != nil || json.Unmarshal(want, &wantJSON) != nil || !reflect.DeepEqual(gotJSON, wantJSON) {
		t.Fatalf("interrupt = %s, want %s", request.Data, want)
	}
	const answer = `{"v":1,"outcome":"stopped","withdrawn":[],"extra":1}`
	if err := request.Respond([]byte(answer)); err != nil {
		t.Fatal(err)
	}
	got := testwait.Receive(t, "the answer on the session's granted reply subject", replied)
	if string(got.answer) != answer || got.err != nil {
		t.Fatalf("Interrupt answered %q, %v, want %s", got.answer, got.err, answer)
	}
}

func TestAnInterruptNobodyAnswersIsNoResponderOrNoAnswer(t *testing.T) {
	const sessionID = "ses_silent"
	uri, _, seeds := agentstreamtest.Hub(t, sessionID)
	silent := interruptSubscription(t, uri, seeds[sessionID], sessionID)
	hold := testnats.StartHandshakeHold(t, uri)
	dispatch, err := natsgo.Connect(hold.URL(), natsgo.UserInfo("dispatch", "dispatch"))
	if err != nil {
		t.Fatalf("connect Dispatch through the handshake hold: %v", err)
	}
	t.Cleanup(dispatch.Close)
	t.Cleanup(hold.Release)
	source := agentstream.NewNATS(dispatch)
	ctx := testwait.Context(t)
	if reply, err := source.Interrupt(ctx, ctx, "ses_nobody", "turn-1"); reply != nil || !errors.Is(err, agentstream.ErrNoResponder) {
		t.Fatalf("Interrupt without a subscriber = %q, %v, want no responder", reply, err)
	}
	fake := clocktest.New(time.Now())
	silentCtx, cancel := fake.WithTimeout(ctx, time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := source.Interrupt(silentCtx, silentCtx, sessionID, "turn-1")
		result <- err
	}()
	if _, err := silent.NextMsgWithContext(ctx); err != nil {
		t.Fatalf("the silent session never received the request: %v", err)
	}
	// The request is waiting for a reply. Hold the connection lock before ending its wait.
	hold.HoldReconnectUntilEnded(t, dispatch)
	fake.Set(fake.Now().Add(time.Second))
	if err := testwait.Receive(t, "the stop deadline", result); !errors.Is(err, agentstream.ErrNoAnswer) {
		t.Fatalf("Interrupt with a silent subscriber = %v, want no answer", err)
	}
	testnats.RequireLockHeld(t, dispatch)
}

func TestTheStopShapesAreTheContractsFixtures(t *testing.T) {
	interrupts, answers := agentstreamtest.StopCases(t)
	const sessionID = "ses_contract"
	uri, dispatch, seeds := agentstreamtest.Hub(t, sessionID)
	sub := interruptSubscription(t, uri, seeds[sessionID], sessionID)
	source := agentstream.NewNATS(dispatch)
	for _, row := range interrupts {
		if !row.Valid {
			continue // Dispatch writes only the supported version, type and turn ID.
		}
		t.Run(row.Name, func(t *testing.T) {
			var input struct{ TurnID string }
			if err := json.Unmarshal(row.Value, &input); err != nil || !agentstream.ValidTurnID(input.TurnID) {
				t.Fatalf("decode turn ID in fixture %q: %v", row.Value, err)
			}
			checkInterruptRoundTrip(t, source, sub, sessionID, input.TurnID, row.Value)
		})
	}
	for _, row := range answers {
		t.Run(row.Name, func(t *testing.T) {
			got, ok := agentstream.ParseInterruptAnswer(agentstream.Frame(row.Value))
			if ok != row.Valid {
				t.Fatalf("accepted = %t for %s, want %t", ok, row.Value, row.Valid)
			}
			if row.Valid {
				var want agentstream.InterruptAnswer
				if err := json.Unmarshal(row.Value, &want); err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("decoded = %+v, want %+v (%v)", got, want, err)
				}
			}
		})
	}
	if _, ok := agentstream.ParseInterruptAnswer(agentstream.Frame(`{"v":1,"outcome":"nothing_to_stop","extension":null}`)); !ok {
		t.Fatal("an unrelated extension made the answer invalid")
	}
}
