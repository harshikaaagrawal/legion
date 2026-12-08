package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
	"github.com/sjawhar/envoy/listenerwire"
)

// Security[untrusted-input]: the publish route refuses Dispatch's lane and GitHub's lane by name.
// The Legion daemon trusts an event on Dispatch's lane as Dispatch's, and it applies a merge and a
// deciding review from an event on GitHub's lane. A grant refuses a direct publish on either lane
// to every user but the lane's own publisher (packages/envoy/natsgrant). No grant can refuse a
// caller of this route on the listener beside envoy-dispatch, whose user holds Dispatch's lane, or
// on the webhook listener, whose user holds GitHub's lane. So the route answers 400 naming the lane
// and publishes nothing, and a subscriber on each lane sees nothing. A team topic and a role topic
// still publish on the same route.
func TestThePublishRouteRefusesDispatchAndGitHubLanes(t *testing.T) {
	t.Parallel()
	harness, _ := heldSessionHarness(t, setupPublishTestClient(t))
	const (
		holder = "ses_lane_refusal_holder"
		role   = "lane-refusal"
		team   = "notifications.team.lane-refusal"
	)
	claimRoleFor(t, harness.registry, harness.sessions, holder, role, nil)
	frames := startStandIn(t, testnats.URL(t), holder)
	subscribe := func(subject string, into chan *natsgo.Msg) {
		t.Helper()
		subscription, err := harness.client.Conn.ChanSubscribe(subject, into)
		if err != nil {
			t.Fatalf("subscribe %s: %v", subject, err)
		}
		t.Cleanup(func() { _ = subscription.Unsubscribe() })
	}
	// Both lanes share one channel, so a message on either fails the row that reads it.
	onLanes, onTeam := make(chan *natsgo.Msg, 16), make(chan *natsgo.Msg, 16)
	subscribe(bus.DispatchTopicPrefix+">", onLanes)
	subscribe(contracts.GithubTopicPrefix+">", onLanes)
	subscribe(team, onTeam)
	if err := harness.client.Conn.Flush(); err != nil {
		t.Fatalf("flush the subscriptions: %v", err)
	}
	d := harness.publishDeps(t)
	// noLaneMessage fails when what reached either lane. what is one or more publishes the route
	// has answered, so the route has published all it publishes for them, on harness.client, the
	// connection both lane subscriptions are on. A marker published on that connection to each
	// lane reaches its subscription after anything published there before it, so the probe must
	// be handed the two markers, in either order, before any other message: the proof is a later
	// action's effect rather than a window.
	noLaneMessage := func(t *testing.T, what string) {
		t.Helper()
		markers := map[string]bool{}
		for _, lane := range []string{bus.DispatchTopicPrefix, contracts.GithubTopicPrefix} {
			subject := lane + "test-marker." + id.New()
			if err := harness.client.Conn.Publish(subject, []byte("marker")); err != nil {
				t.Fatalf("publish the marker to %s: %v", subject, err)
			}
			markers[subject] = true
		}
		for len(markers) > 0 {
			msg := testwait.Receive(t, fmt.Sprintf("the %d markers still to come of those published to the lanes after %s", len(markers), what), onLanes)
			if !markers[msg.Subject] {
				t.Fatalf("%s reached NATS on %s", what, msg.Subject)
			}
			delete(markers, msg.Subject)
		}
	}

	// Each lane row publishes under source agent, so its refusal is the lane's: a publish under
	// the lane's own publisher's source is refused for that source first, on every topic
	// (TestThePublishRouteRefusesAnotherSystemsSource). The rows are subtests on the parent's bus,
	// so a row that fails leaves the next one to run.
	for _, row := range []struct{ lane, topic string }{
		{bus.DispatchTopicPrefix, bus.DispatchTopicPrefix + "issue.INFRA.INFRA-1.comment.created"},
		{contracts.GithubTopicPrefix, contracts.GithubTopicPrefix + "example-org.example-repo.pr.1.review"},
	} {
		t.Run("refuses "+row.lane, func(t *testing.T) {
			recorder, _ := publishThrough(d, `{"topic":"`+row.topic+`","source":"agent","message":"a forged event"}`)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("publish to %s: status %d, want 400; body %s", row.topic, recorder.Code, recorder.Body.String())
			}
			var refusal listenerwire.APIError
			if err := json.Unmarshal(recorder.Body.Bytes(), &refusal); err != nil {
				t.Fatalf("decode the refusal of %s %s: %v", row.topic, recorder.Body.String(), err)
			}
			if !strings.Contains(refusal.Error, row.lane) || !reflect.DeepEqual(refusal.Expected, []string{"topic"}) {
				t.Fatalf("publish to %s: refusal %+v, want it to name the lane %s and the topic field", row.topic, refusal, row.lane)
			}
		})
	}
	t.Run("publishes nothing on either lane", func(t *testing.T) {
		noLaneMessage(t, "a refused publish")
	})

	t.Run("still publishes a team topic", func(t *testing.T) {
		if recorder, _ := publishThrough(d, `{"topic":"`+team+`","source":"agent","message":"a team message"}`); recorder.Code != http.StatusOK {
			t.Fatalf("publish to %s: status %d, want 200; body %s", team, recorder.Code, recorder.Body.String())
		}
		if msg := testwait.Receive(t, "the publish to "+team, onTeam); msg.Subject != team {
			t.Fatalf("the team publish reached %s, want %s", msg.Subject, team)
		}
	})

	t.Run("still publishes a role topic", func(t *testing.T) {
		roleTopic := contracts.RoleTopicPrefix + role
		recorder, _ := publishThrough(d, `{"topic":"`+roleTopic+`","source":"agent","message":"a role message"}`)
		if recorder.Code != http.StatusOK {
			t.Fatalf("publish to %s: status %d, want 200; body %s", roleTopic, recorder.Code, recorder.Body.String())
		}
		var answer listenerwire.PublishResponse
		if err := json.Unmarshal(recorder.Body.Bytes(), &answer); err != nil {
			t.Fatalf("decode the answer %s: %v", recorder.Body.String(), err)
		}
		if answer.Holder != holder {
			t.Fatalf("the role publish answered holder %q, want %s; body %s", answer.Holder, holder, recorder.Body.String())
		}
		if frame := expectFrames(t, frames, 1)[0]; frame.EventID != answer.EventID || frame.Topic != roleTopic {
			t.Fatalf("the holder received event %s on %s, want the answered event %s on %s", frame.EventID, frame.Topic, answer.EventID, roleTopic)
		}
		// The route has answered, so it has made every forward it makes.
		noFurtherFrame(t, harness.client.Conn, holder, frames)
		noLaneMessage(t, "the team or role publish")
	})
}
