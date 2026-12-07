//go:build unix

package testnats

import (
	"encoding/json"
	"strings"
	"testing"

	natsgo "github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/testwait"
)

// LeaderReadsBefore is the key each stream message get that leaderReads, a subscription on conn,
// holds names (its last_by_subj, under bucket's KV subject prefix), counted only once a sentinel
// published on conn after the read under test answered has come back to it. The server hands one
// connection the messages it publishes in the order it took them, and nats.go files each with its
// subscription as it reads it, so every request conn sent before the sentinel is held by then and
// none is still on its way, with no wait on a clock.
func LeaderReadsBefore(t testing.TB, conn *natsgo.Conn, leaderReads *natsgo.Subscription, bucket string) []string {
	t.Helper()
	sentinels := make(chan *natsgo.Msg, 1)
	sentinel, err := conn.ChanSubscribe(natsgo.NewInbox(), sentinels)
	if err != nil {
		t.Fatalf("subscribe to the sentinel: %v", err)
	}
	defer func() { _ = sentinel.Unsubscribe() }()
	if err := conn.Publish(sentinel.Subject, nil); err != nil {
		t.Fatalf("publish the sentinel: %v", err)
	}
	testwait.Receive(t, "the sentinel published once the read answered", sentinels)
	pending, _, err := leaderReads.Pending()
	if err != nil {
		t.Fatalf("count the stream message gets: %v", err)
	}
	prefix := KVSubject(bucket, "")
	keys := make([]string, 0, pending)
	for range pending {
		// Each is held already (Pending), so the read takes it at once.
		request, err := leaderReads.NextMsg(0)
		if err != nil {
			t.Fatalf("read a stream message get the subscription holds: %v", err)
		}
		var body struct {
			LastBySubj string `json:"last_by_subj"`
		}
		if err := json.Unmarshal(request.Data, &body); err != nil {
			t.Fatalf("decode the stream message get %s: %v", request.Data, err)
		}
		keys = append(keys, strings.TrimPrefix(body.LastBySubj, prefix))
	}
	return keys
}
