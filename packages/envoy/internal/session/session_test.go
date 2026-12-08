package session_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
	session "github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
)

func newTestEnvelope(source, topic, summary string) contracts.Envelope {
	return contracts.Envelope{
		EventID:        "test-event-1",
		Source:         source,
		SourceSession:  "ses_sender",
		SourceEventID:  "test-source-1",
		Topic:          topic,
		DedupeKey:      "test-dedupe-1",
		IssuedAt:       time.Now().UnixMilli(),
		PayloadSummary: summary,
		TraceID:        "test-trace-1",
	}
}

func newSessionRegistry(t *testing.T) *session.SessionRegistry {
	t.Helper()
	client := session.SetupNATS(t)
	sessions, err := session.OpenSessionRegistry(t.Context(), client.Conn, session.WithSessionReplicas(1), session.WithSessionTTL(10*time.Second))
	if err != nil {
		t.Fatalf("failed to open session registry: %v", err)
	}
	return sessions
}

// deliverThroughEntry resolves the way the listener's topic fan-out does: the caller reads the
// target's record (resolvedEntry) and hands it to session.Resolve, which reads no registry of its
// own, under the core path's stream sequence of 0. Every topic these rows resolve is a session's
// agent subject, which the stream captures.
func deliverThroughEntry(t *testing.T, sessions *session.SessionRegistry, item contracts.Envelope, interest store.Interest) error {
	t.Helper()
	return session.Resolve(item, interest.SessionID, resolvedEntry(t, sessions, interest.SessionID), 0, true)
}

func TestDeliver_NoRegistryEntry(t *testing.T) {
	t.Parallel()
	sessions := newSessionRegistry(t)
	interest := store.Interest{SessionID: "ses_ghost", Dir: "/test", MachineID: "m"}
	item := newTestEnvelope("agent", "notifications.agent.ses_ghost", "test message")

	err := deliverThroughEntry(t, sessions, item, interest)
	if err == nil {
		t.Fatal("expected error for missing session, got nil")
	}
}

// An entry the previous build wrote for a self-subscribed session names a session on the core
// path: it holds no consumer of its own, and no subscription of its own takes its messages any
// more. The resolution fails, which the fan-out counts as a failed delivery, rather than making
// the silent skip that rule once made.
func TestDeliver_NoSessionRecord_whenSessionIsOnlySelfSubscribed(t *testing.T) {
	t.Parallel()
	// Given
	sessions := newSessionRegistry(t)
	var entry session.SessionEntry
	if err := json.Unmarshal([]byte(`{"machine_id":"test-machine","self_subscribed":true}`), &entry); err != nil {
		t.Fatalf("decode self-subscribed session entry: %v", err)
	}
	if err := sessions.Put("ses_omp", entry); err != nil {
		t.Fatalf("register self-subscribed session: %v", err)
	}

	// When
	err := deliverThroughEntry(t, sessions,
		newTestEnvelope("agent", "notifications.agent.ses_omp", "test message"),
		store.Interest{SessionID: "ses_omp"},
	)

	// Then
	if !errors.Is(err, session.ErrNoSessionRecord) {
		t.Fatalf("expected ErrNoSessionRecord for a self-subscribed session with no consumer, got %v", err)
	}
}

// A session whose entry records consumer delivery takes every stored message from its own
// consumer, so the resolution succeeds and no other path delivers it.
func TestDeliver_SkipsStoredTopics_whenSessionIsOnConsumerDelivery(t *testing.T) {
	t.Parallel()
	// Given
	sessions := newSessionRegistry(t)
	var entry session.SessionEntry
	if err := json.Unmarshal([]byte(`{"machine_id":"test-machine","delivery":"consumer","epoch":"e1"}`), &entry); err != nil {
		t.Fatalf("decode consumer-delivery session entry: %v", err)
	}
	if err := sessions.Put("ses_consumer", entry); err != nil {
		t.Fatalf("register consumer-delivery session: %v", err)
	}

	// When
	storedErr := session.Resolve(
		newTestEnvelope("agent", "notifications.agent.ses_consumer", "stored message"),
		"ses_consumer",
		resolvedEntry(t, sessions, "ses_consumer"),
		0, true,
	)

	// Then
	if storedErr != nil {
		t.Fatalf("stored message to a consumer-delivery session: error %v; want the session's own consumer to relay it", storedErr)
	}
}

// The capture Resolve judges is the one its caller hands it, the deployed stream's: a topic only a
// newer build's subjects capture (notifications.x.y) is in a consumer-delivery session's own
// consumer, so the resolution is that consumer's relay, and the same topic on a stream that does
// not capture it is in no consumer, so nothing reaches the session on it.
func TestResolve_JudgesTheCaptureItsCallerHandsIt(t *testing.T) {
	t.Parallel()
	sessions := newSessionRegistry(t)
	var entry session.SessionEntry
	if err := json.Unmarshal([]byte(`{"machine_id":"test-machine","delivery":"consumer","epoch":"e1"}`), &entry); err != nil {
		t.Fatalf("decode consumer-delivery session entry: %v", err)
	}
	if err := sessions.Put("ses_deployed", entry); err != nil {
		t.Fatalf("register consumer-delivery session: %v", err)
	}
	item := newTestEnvelope("agent", "notifications.x.y", "a topic only the deployed stream captures")

	if err := session.Resolve(item, "ses_deployed", resolvedEntry(t, sessions, "ses_deployed"), 0, true); err != nil {
		t.Fatalf("captured by the deployed stream: error %v; want the session's own consumer to relay it", err)
	}
	if err := session.Resolve(item, "ses_deployed", resolvedEntry(t, sessions, "ses_deployed"), 0, false); !errors.Is(err, session.ErrNoSessionRecord) {
		t.Fatalf("captured by no stream: error %v, want ErrNoSessionRecord", err)
	}
}
