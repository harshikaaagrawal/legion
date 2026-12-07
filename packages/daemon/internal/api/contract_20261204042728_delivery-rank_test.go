package api

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/record"
)

func init() {
	registerEntryTestRows(entryTestRows{
		entry: deliveryRankContract,
		states: func(*testing.T) []State {
			at := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
			boardOnly := AdmissionOf(record.AdmissionBlock{Rank: record.AdmissionRank{
				Setting: record.BoardRankAlone, ReadAt: &at,
			}})
			return []State{{Admission: unreadRankAdmission()}, {Admission: boardOnly}}
		},
	})
}

func unreadRankAdmission() Admission {
	at := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	return AdmissionOf(record.AdmissionBlock{Rank: record.AdmissionRank{
		Unread: &record.RankUnread{Reason: "Dispatch has not answered", Since: at},
	}})
}

func TestDeliveryRankContractServesTheRankAndRetiresRootRank(t *testing.T) {
	state := State{Admission: unreadRankAdmission(), Issues: map[string]Issue{
		"LEGION-10": {WaitingLine: &WaitingLineView{Place: 1, Length: 1, OwnRank: "B", LegacyRootRank: "A", RootKey: "LEGION-1"}},
	}}
	entry := entryNumber(deliveryRankContract)
	handler := stateServer(t, state, nil)
	for _, contract := range []int{entry - 1, entry} {
		var served struct {
			Admission map[string]json.RawMessage
			Issues    map[string]struct{ WaitingLine map[string]json.RawMessage }
		}
		if err := json.Unmarshal(stateStating(t, handler, "192.0.2.1:41000", contract), &served); err != nil {
			t.Fatal(err)
		}
		var rank, rootRank string
		if contract == entry {
			rank = `{"order":[],"readAt":null,"unread":{"reason":"Dispatch has not answered","since":"2026-12-01T14:00:00Z"}}`
		} else {
			rootRank = `"A"`
		}
		if got := string(served.Admission["rank"]); got != rank {
			t.Errorf("contract %d served admission.rank %q, want %q", contract, got, rank)
		}
		if got := string(served.Issues["LEGION-10"].WaitingLine["rootRank"]); got != rootRank {
			t.Errorf("contract %d served waitingLine.rootRank %q, want %q", contract, got, rootRank)
		}
	}
}

// With no current decision the slots reading has no belowFirstWaiting. A caller at this entry is
// served the reading without the key, and a caller at the slots-reading entry, which requires it,
// is served `{"count": 0}`, as that entry's daemon served it. The source's reading stays as it was.
func TestDeliveryRankContractServesNoBelowFirstWaitingWithoutACurrentDecision(t *testing.T) {
	reading := record.SlotsReadingOf(2, nil, nil, nil, nil)
	if reading.BelowFirstWaiting != nil {
		t.Fatalf("the reading with no current decision carries belowFirstWaiting %+v, want none", reading.BelowFirstWaiting)
	}
	admission := unreadRankAdmission()
	admission.Slots = &reading
	handler := stateServer(t, State{Admission: admission}, nil)
	for _, tc := range []struct {
		contract int
		want     string
	}{
		{contract: entryNumber(slotsReadingContract), want: `{"count":0}`},
		{contract: entryNumber(deliveryRankContract)},
	} {
		var served struct {
			Admission struct {
				Slots map[string]json.RawMessage `json:"slots"`
			} `json:"admission"`
		}
		if err := json.Unmarshal(stateStating(t, handler, "192.0.2.1:41000", tc.contract), &served); err != nil {
			t.Fatal(err)
		}
		if served.Admission.Slots == nil {
			t.Fatalf("contract %d was served no admission.slots", tc.contract)
		}
		if got := string(served.Admission.Slots["belowFirstWaiting"]); got != tc.want {
			t.Errorf("contract %d was served admission.slots.belowFirstWaiting %q, want %q", tc.contract, got, tc.want)
		}
	}
	if reading.BelowFirstWaiting != nil {
		t.Errorf("serving the slots-reading contract wrote belowFirstWaiting %+v into the source's reading", reading.BelowFirstWaiting)
	}
}
