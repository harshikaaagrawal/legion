package record

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/pods"
)

// The mark of the owner's sign-off rides on the merger's start in merging, the start the move
// into merging owes after the sign-off, and on the start a pause owes that merger when it stopped
// the launch that start raised (workflow.PauseWakeRow): the outbox marks the claim a row carrying
// it starts, and its launch waits in the wake pacing's first queue. Each other shape below is a
// row the outbox queues and decodes without the mark: another role's start, the merger's start of
// another phase, a start with no task or no entry, another op, a pause's start of another role or
// one that names a phase, an entry or a task, another wake of the merger. With the mark each is
// refused before it is queued and refused again where a stored row is decoded, so no other start
// can take the first queue by it. The two starts that carry it are queued and decode as they were
// written.
func TestOnlyTheMergersStartInMergingCarriesTheSignOffMark(t *testing.T) {
	now := time.Date(2026, 12, 6, 9, 0, 0, 0, time.UTC)
	for _, marked := range []SuperviseRequest{
		{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger, Generation: 3, Phase: phase.Merging,
			Task: "Merge LEGION-208.", Entry: 4, AfterSignOff: true},
		{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger, Generation: 3, WakeKind: pods.WakePause, Pause: 7,
			AfterSignOff: true},
	} {
		row, err := NewOutboxRow("LEGION-208", marked, now)
		if err != nil {
			t.Fatalf("NewOutboxRow of %+v = %v, want it queued", marked, err)
		}
		if got, err := DecodeOutboxPayload(row); err != nil || !reflect.DeepEqual(got, marked) {
			t.Fatalf("%+v decodes as %#v, %v; want it as written", marked, got, err)
		}
	}
	for _, tc := range []struct {
		name    string
		payload SuperviseRequest
	}{
		{name: "a tester's start in testing", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleTester, Generation: 3,
			Phase: phase.Testing, Task: "Test LEGION-208.", Entry: 2}},
		{name: "an architect's start", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleArchitect, Generation: 3,
			Task: "Sign off LEGION-208."}},
		{name: "the merger's start in the retro", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger, Generation: 3,
			Phase: phase.Retro, Task: "Merge LEGION-208."}},
		{name: "the merger's start of no phase", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger, Generation: 3,
			Task: "Merge LEGION-208."}},
		{name: "the merger's start in merging with no task", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, Phase: phase.Merging}},
		{name: "the merger's start in merging with no entry", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, Phase: phase.Merging, Task: "Merge LEGION-208."}},
		{name: "the merger's suspend in merging", payload: SuperviseRequest{Op: "suspend", Tree: "LEGION-208", Role: claim.RoleMerger, Generation: 3,
			Phase: phase.Merging, Reason: "its pod was released"}},
		{name: "a pause's start of the tester", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleTester, Generation: 3,
			WakeKind: pods.WakePause, Pause: 7}},
		{name: "a pause's start of the merger in merging", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, Phase: phase.Merging, Task: "Merge LEGION-208.", WakeKind: pods.WakePause, Pause: 7}},
		{name: "a pause's start of the merger with a task", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, Task: "Merge LEGION-208.", WakeKind: pods.WakePause, Pause: 7}},
		{name: "a pause's start of the merger with an entry", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, Entry: 4, WakeKind: pods.WakePause, Pause: 7}},
		{name: "a CI settlement's wake of the merger", payload: SuperviseRequest{Op: "start", Tree: "LEGION-208", Role: claim.RoleMerger,
			Generation: 3, WakeKind: pods.WakeChecks, WakeDetail: "head build passed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stored := func(payload SuperviseRequest) OutboxRow {
				t.Helper()
				encoded, err := json.Marshal(payload)
				if err != nil {
					t.Fatal(err)
				}
				return OutboxRow{ID: 7, Kind: OutboxKindSupervise, Issue: "LEGION-208", Payload: encoded}
			}
			if _, err := NewOutboxRow("LEGION-208", tc.payload, now); err != nil {
				t.Fatalf("NewOutboxRow of the row without the mark = %v; want it queued, so the mark alone is refused", err)
			}
			if _, err := DecodeOutboxPayload(stored(tc.payload)); err != nil {
				t.Fatalf("DecodeOutboxPayload of the row without the mark = %v; want it decoded, so the mark alone is refused", err)
			}
			marked := tc.payload
			marked.AfterSignOff = true
			if _, err := NewOutboxRow("LEGION-208", marked, now); err == nil {
				t.Fatalf("NewOutboxRow of %+v queued it; want the mark refused", marked)
			}
			if got, err := DecodeOutboxPayload(stored(marked)); err == nil {
				t.Fatalf("DecodeOutboxPayload of %+v = %#v; want the mark refused", marked, got)
			}
		})
	}
}
