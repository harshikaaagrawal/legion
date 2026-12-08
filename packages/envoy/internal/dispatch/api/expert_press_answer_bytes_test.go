package api

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
)

// The pre-change trace's response_body values, including their final newlines.
// Only the generated UUID and timestamp strings are marked for substitution.
//
//go:embed testdata/expert_press_baseline.json
var expertPressBaselineJSON []byte

var expertPressDropClaimant = flag.Bool("expert-press-drop-claimant", false,
	"negative control: remove claimant from the real cookie-get-ask response before comparing its bytes")

func TestExpertPressAnswerBytesMatchBaseline(t *testing.T) {
	t.Parallel()
	var baseline expertPressWireBaseline
	if err := json.Unmarshal(expertPressBaselineJSON, &baseline); err != nil {
		t.Fatalf("read expert press baseline: %v", err)
	}

	database := storetest.Open(t)
	rig := newExpertPressRig(t, database, agentSessions)
	issueKey, askID := seedSmallExpertPress(t, rig, expertPressBaselineComment)
	reads, writes := smallExpertPressCases(issueKey, askID)
	if len(baseline.Cases) != len(reads)+len(writes)+1 {
		t.Fatalf("baseline has %d cases, want %d", len(baseline.Cases), len(reads)+len(writes)+1)
	}

	var askCreated, followedAt time.Time
	if err := database.Pool.QueryRow(t.Context(), `
		select a.created_at, f.since
		from asks a join ask_followers f on f.ask_id = a.id
		where a.id = $1 and a.issue_key = $2 and f.session_id = $3
	`, askID, issueKey, expertPressSession).Scan(&askCreated, &followedAt); err != nil {
		t.Fatalf("read the fixture ask and follower: %v", err)
	}
	if !followedAt.Equal(askCreated) {
		t.Fatalf("stored follower since = %s, want the ask's creation time %s", followedAt, askCreated)
	}

	for _, tc := range reads {
		t.Run(tc.name, func(t *testing.T) {
			got := rig.request(t, tc).Body.Bytes()
			if tc.name == expertPressColdComments {
				baseline.require(t, tc.name, got, expertPressCommentFields(t, database, issueKey, expertPressBaselineComment, "0.")...)
				return
			}
			if *expertPressDropClaimant && tc.name == "cookie-get-ask" {
				field := []byte(`,"claimant":null`)
				if bytes.Count(got, field) != 1 {
					t.Fatal("negative control requires exactly one claimant:null field")
				}
				got = bytes.Replace(got, field, nil, 1)
			}
			baseline.require(t, tc.name, got,
				expertPressUUID(t, "ask.id", askID),
				expertPressTime(t, "ask.created_at", askCreated),
				expertPressTime(t, "followers.0.since", followedAt),
			)
		})
	}
	for _, tc := range writes {
		t.Run(tc.name, func(t *testing.T) {
			got := rig.request(t, tc).Body.Bytes()
			if tc.name == "cookie-post-comment" {
				baseline.require(t, tc.name, got, expertPressCommentFields(t, database, issueKey, expertPressNewComment, "")...)
				return
			}
			var at string
			if err := database.Pool.QueryRow(t.Context(), `
				select payload #>> '{answer,at}' from events
				where type = 'ask.answered' and issue_key = $1 and payload->>'id' = $2
			`, issueKey, askID).Scan(&at); err != nil {
				t.Fatalf("read the committed answer's time: %v", err)
			}
			answeredAt, err := time.Parse(time.RFC3339Nano, at)
			if err != nil {
				t.Fatalf("parse the committed answer's time: %v", err)
			}
			baseline.require(t, tc.name, got,
				expertPressUUID(t, "id", askID),
				expertPressTime(t, "created_at", askCreated),
				expertPressTime(t, "answer.at", answeredAt),
			)
		})
	}
	t.Run(expertPressSendName, func(t *testing.T) {
		got := rig.send(t, expertPressSession).Body.Bytes()
		var messageID, attemptMessageID string
		var messageCreated, attemptCreated time.Time
		if err := database.Pool.QueryRow(t.Context(), `
			select m.id::text, m.created_at, d.message_id::text, d.created_at
			from messages m join message_deliveries d on d.message_id = m.id and d.attempt = 1
			where m.target = $1 and m.body = $2 and m.author->>'id' = $3
		`, "session:"+expertPressSession, expertPressSendBody, signedInLogin).
			Scan(&messageID, &messageCreated, &attemptMessageID, &attemptCreated); err != nil {
			t.Fatalf("read the committed Send message and its first attempt: %v", err)
		}
		if !attemptCreated.Equal(messageCreated) {
			t.Fatalf("stored attempt created_at = %s, want the message's creation time %s", attemptCreated, messageCreated)
		}
		baseline.require(t, expertPressSendName, got,
			expertPressUUID(t, "id", messageID),
			expertPressTime(t, "created_at", messageCreated),
			expertPressUUID(t, "deliveries.0.message_id", attemptMessageID),
			expertPressTime(t, "deliveries.0.created_at", attemptCreated),
		)
	})
}

func expertPressCommentFields(t *testing.T, database *store.Store, issueKey, body, prefix string) []expertPressGenerated {
	t.Helper()
	var id string
	var created time.Time
	if err := database.Pool.QueryRow(t.Context(), `
		select id::text, created_at from comments where issue_key = $1 and body = $2 and author->>'id' = $3
	`, issueKey, body, signedInLogin).Scan(&id, &created); err != nil {
		t.Fatalf("read the stored comment %q: %v", body, err)
	}
	return []expertPressGenerated{
		expertPressUUID(t, prefix+"id", id),
		expertPressTime(t, prefix+"created_at", created),
	}
}

type expertPressGenerated struct{ field, value string }

func expertPressUUID(t *testing.T, field, value string) expertPressGenerated {
	t.Helper()
	id, err := uuid.Parse(value)
	if err != nil || id.Version() != 4 || id.Variant() != uuid.RFC4122 || id.String() != value {
		t.Fatalf("stored %s = %q, want a canonical v4 UUID", field, value)
	}
	return expertPressGenerated{field, value}
}

func expertPressTime(t *testing.T, field string, value time.Time) expertPressGenerated {
	t.Helper()
	if value.IsZero() || value.Year() < 1 || value.Year() > 9999 {
		t.Fatalf("stored %s = %s, want a nonzero RFC3339 timestamp", field, value)
	}
	return expertPressGenerated{field, value.UTC().Format(time.RFC3339Nano)}
}

type expertPressWireBaseline struct {
	Head  string            `json:"head"`
	Cases map[string]string `json:"cases"`
}

func (baseline expertPressWireBaseline) require(t *testing.T, name string, got []byte, fields ...expertPressGenerated) {
	t.Helper()
	want, found := baseline.Cases[name]
	if !found {
		t.Fatalf("pre-change baseline has no case %q", name)
	}
	// Replace only the captured fixture's named string values. The live body is never
	// decoded or rewritten for the comparison, so aliases, order and escaping all matter.
	var bound strings.Builder
	bound.Grow(len(want))
	for _, field := range fields {
		marker := `"<generated:` + field.field + `>"`
		before, after, found := strings.Cut(want, marker)
		if !found {
			t.Fatalf("baseline is missing %s in capture order", marker)
		}
		bound.WriteString(before)
		bound.WriteByte('"')
		bound.WriteString(field.value)
		bound.WriteByte('"')
		want = after
	}
	bound.WriteString(want)
	want = bound.String()
	if strings.Contains(want, "<generated:") {
		t.Fatal("baseline has an unbound generated field")
	}
	if !bytes.Equal(got, []byte(want)) {
		at := 0
		for at < min(len(got), len(want)) && got[at] == want[at] {
			at++
		}
		start := max(0, at-40)
		t.Errorf("response differs from pre-change %s at byte %d (got %d bytes, want %d)\n got: %.160q\nwant: %.160q",
			baseline.Head, at, len(got), len(want), got[start:], want[start:])
	}
}
