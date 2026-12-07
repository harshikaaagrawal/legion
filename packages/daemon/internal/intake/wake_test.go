package intake

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The Envoy listener's wake report arrives on one subject of its own, which the daemon's fourth
// durable consumer filters on whole. Its payload names the kind, the role token or the session,
// the topic for a followed report, and the listener's own clock in epoch milliseconds, the shape
// Envelope.KeptAt has. The stream's store time is the NATS server's clock, and the daemon
// measures a wake against its own.
//
// A report of a kind this build has no wake for, one that names neither a role nor a session,
// and one with no time are no fact rather than poison: a listener of a later release can report
// what this daemon cannot act on, and acknowledging it loses nothing. An envelope from another
// source on that subject, and a payload that is not an object, are poison.
func TestDecodeTheListenerWakeReport(t *testing.T) {
	t.Parallel()
	const role = "legion-capture-capture-208-implementer"
	at := time.Date(2026, 11, 2, 9, 0, 0, 0, time.UTC)
	millis := at.UnixMilli()
	for _, tc := range []struct {
		name    string
		source  string
		payload string
		want    Fact
		wantErr string
	}{
		{
			name:    "a role message",
			source:  "envoy",
			payload: `{"kind":"role_message","role":"` + role + `","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeRole, Role: role, At: at, Report: "wake-1"},
		},
		{
			name:    "an agent message",
			source:  "envoy",
			payload: `{"kind":"agent_message","session":"session-1","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeAgent, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a message on a topic a released session follows",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", Topic: "notifications.team.x", At: at, Report: "wake-1"},
		},
		{
			name:    "a plain followed topic with an underscore",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team_x","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", Topic: "notifications.team_x", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a newline",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\nnext","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a space",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x next","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic that is too long",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.` + strings.Repeat("x", 256) + `","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with an empty token",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications..x","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with Unicode whitespace",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\u00a0next","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a control character",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\u001b","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a zero-width space",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\u200b","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a braille blank",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\u2800","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a Unicode tag",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\udb40\udc41","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic with a backtick",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":"notifications.team.x\u0060","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "a followed topic that is not a string",
			source:  "envoy",
			payload: `{"kind":"followed_topic","session":"session-1","topic":42,"at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeFollowed, Session: "session-1", At: at, Report: "wake-1"},
		},
		{
			name:    "the listener's liveness report",
			source:  "envoy",
			payload: `{"kind":"listener_ready","at":` + strconv.FormatInt(millis, 10) + `}`,
			want:    ListenerWake{Kind: ListenerWakeReady, At: at, Report: "wake-1"},
		},
		{name: "a role message naming no role", source: "envoy", payload: `{"kind":"role_message","at":` + strconv.FormatInt(millis, 10) + `}`},
		{name: "an agent message naming no session", source: "envoy", payload: `{"kind":"agent_message","at":` + strconv.FormatInt(millis, 10) + `}`},
		{name: "a followed report naming a role but no session", source: "envoy", payload: `{"kind":"followed_topic","role":"` + role + `","topic":"notifications.team.x","at":` + strconv.FormatInt(millis, 10) + `}`},
		{name: "a kind this build has no wake for", source: "envoy", payload: `{"kind":"something_later","at":` + strconv.FormatInt(millis, 10) + `}`},
		{name: "no time", source: "envoy", payload: `{"kind":"listener_ready"}`},
		{
			name:    "another source",
			source:  "dispatch",
			payload: `{"kind":"listener_ready","at":` + strconv.FormatInt(millis, 10) + `}`,
			wantErr: `the listener wake subject has envelope source "dispatch"`,
		},
		{
			name:    "a payload that is not the report",
			source:  "envoy",
			payload: `["listener_ready"]`,
			wantErr: "decode the listener's wake report",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			decoded, err := decodeMessage(legionWakeSubject, "CAPTURE", capturedRepositories, envelopeJSON(t, "wake-1", tc.source, tc.payload), nil)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("decode = %v, want poison naming %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("decode the wake report: %v", err)
			}
			if !reflect.DeepEqual(decoded.Fact, tc.want) {
				t.Fatalf("decoded fact = %#v, want %#v", decoded.Fact, tc.want)
			}
			if tc.want != nil && (decoded.Source != "envoy" || decoded.EventID != "wake-1") {
				t.Fatalf("decoded = %#v, want it from envoy under its event id", decoded)
			}
		})
	}
}

// The wake subject is a new leaf under notifications.legion.>, which the stream already carries,
// and the fourth durable's name is the project's own, beside the other three.
func TestTheWakeConsumerNamesItsProjectOnItsOwnSubject(t *testing.T) {
	t.Parallel()
	if legionWakeSubject != "notifications.legion.wake" {
		t.Fatalf("the wake subject is %q, want notifications.legion.wake", legionWakeSubject)
	}
	if got := wakeConsumerName("CAPTURE"); got != "legion-go-CAPTURE-wake" {
		t.Fatalf("the wake durable is %q, want legion-go-CAPTURE-wake", got)
	}
	for _, other := range []string{dispatchConsumerName("CAPTURE"), githubConsumerName("CAPTURE")} {
		if other == wakeConsumerName("CAPTURE") {
			t.Fatalf("the wake durable shares the name %q with another consumer", other)
		}
	}
}

// Security[untrusted-input]: the report's clock is the payload's, and the payload is whatever
// reached the subject. The listener refuses a client publish on its own wake subject
// (packages/envoy/cmd/listener/api.go), but a publisher that reaches the stream another way
// chooses every field of the envelope and the payload, the envelope's source among them, so the
// daemon bounds the time it reads to its own: a `listener_ready` dated in the year 9999 would
// otherwise hold R7's release gate open for ever, since the stamp keeps the greatest time it is
// given (store.PodRecords.RecordListenerReady), and released pods would then miss every role
// and agent message while the listener itself said nothing.
func TestAListenerReportDatedInTheFutureIsReadAsNow(t *testing.T) {
	t.Parallel()
	const year9999 = 253370764800000
	before := time.Now().UTC()
	decoded, err := decodeMessage(legionWakeSubject, "CAPTURE", capturedRepositories,
		envelopeJSON(t, "wake-forged", "envoy", `{"kind":"listener_ready","at":`+strconv.FormatInt(year9999, 10)+`}`), nil)
	if err != nil {
		t.Fatalf("decode the forged report: %v", err)
	}
	wake, ok := decoded.Fact.(ListenerWake)
	if !ok {
		t.Fatalf("decoded fact = %#v, want a listener wake", decoded.Fact)
	}
	after := time.Now().UTC()
	if wake.At.Before(before) || wake.At.After(after) {
		t.Fatalf("the report's time = %s, want it bounded to the daemon's own clock between %s and %s",
			wake.At, before, after)
	}
}
