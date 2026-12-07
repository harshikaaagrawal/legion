package legion

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/contracts"
)

const readAdmissionRank = `{"setting":"priority_first","order":["INFRA-2","INFRA-1"],"readAt":"2026-12-01T14:00:00Z","unread":null}`
const firstAdmissionRank = `{"order":[],"readAt":null,"unread":{"reason":"no decision yet","since":"2026-12-01T13:00:00Z"}}`

func TestAdmissionRankSurvivesBothRecordedPaths(t *testing.T) {
	for _, path := range []string{"whole read", "state message"} {
		t.Run(path, func(t *testing.T) {
			daemon := newFakeDaemon(t, "")
			database, setting := configured(t, daemon.URL)
			for index, test := range []struct{ name, rank string }{
				{"current decision", readAdmissionRank},
				{"before the first read", firstAdmissionRank},
				{"old daemon after a new daemon", ""},
			} {
				t.Run(test.name, func(t *testing.T) {
					admission := `{"cap":2}`
					if test.rank != "" {
						admission = `{"cap":2,"rank":` + test.rank + `}`
					}
					ctx := t.Context()
					if path == "whole read" {
						body := stateOf("planning", "planner")
						daemon.serves(strings.TrimSuffix(body, "}") + `,"admission":` + admission + `}`)
						if err := ReadWhole(ctx, database.Pool, setting, ReadReasonStart); err != nil {
							t.Fatal(err)
						}
					} else {
						payload := fmt.Sprintf(`{"project":%q,"stateId":%q,"firstSeq":%[3]d,"seq":%[3]d,"at":%[4]q,"events":[{"seq":%[3]d,"kind":"admission","admission":%[5]s}]}`,
							setting.Project, rigStateID, index+1, time.Now().UTC().Format(time.RFC3339Nano), admission)
						message, err := decodeStateMessage(&contracts.Envelope{Payload: payload}, nil)
						if err != nil {
							t.Fatal(err)
						}
						tx, err := database.Pool.Begin(ctx)
						if err != nil {
							t.Fatal(err)
						}
						defer tx.Rollback(ctx)
						if _, err := recordEvents(ctx, tx, setting.Project, message.At, lastValues(message.Events)); err != nil {
							t.Fatal(err)
						}
						if err := tx.Commit(ctx); err != nil {
							t.Fatal(err)
						}
					}
					current, err := ReadCurrent(ctx, database.Pool, setting.Project)
					if err != nil {
						t.Fatal(err)
					}
					for _, field := range current.Newest {
						if field.IssueKey == AdmissionKey && field.Field == FieldAdmission {
							got := goldenAdmission(t, []byte(`{"admission":`+string(field.Value)+`}`))
							assertAdmissionRankJSON(t, got["rank"], json.RawMessage(test.rank))
							return
						}
					}
					t.Fatal("no stored admission block")
				})
			}
		})
	}
}

func assertAdmissionRankJSON(t *testing.T, got, want json.RawMessage) {
	t.Helper()
	decode := func(raw json.RawMessage) map[string]any {
		if len(raw) == 0 {
			return nil
		}
		var fields map[string]any
		if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
			t.Fatalf("rank is not an object: %s (%v)", raw, err)
		}
		return fields
	}
	if !reflect.DeepEqual(decode(got), decode(want)) {
		t.Fatalf("admission rank = %s, want %s", got, want)
	}
}
