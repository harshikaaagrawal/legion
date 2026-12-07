package record

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestCoversReturnedReadsTheReturnedKeysInTheLinesOwnOrder(t *testing.T) {
	line := []LineEntry{
		{Issue: Issue{Key: "A-3"}, Part: PartReturned},
		{Issue: Issue{Key: "A-5"}, Part: PartStarting},
		{Issue: Issue{Key: "A-1"}, Part: PartReturned},
	}
	for _, tc := range []struct {
		name     string
		returned []string
		want     bool
	}{
		{"the line's own order", []string{"A-3", "A-1"}, true},
		{"the two swapped", []string{"A-1", "A-3"}, false},
		{"one missing", []string{"A-3"}, false},
		{"one more", []string{"A-3", "A-1", "A-2"}, false},
		{"none", nil, false},
	} {
		if got := (RankDecision{Returned: tc.returned}).CoversReturned(line); got != tc.want {
			t.Errorf("%s: CoversReturned(%v) = %t, want %t", tc.name, tc.returned, got, tc.want)
		}
	}
	if !(RankDecision{}).CoversReturned(line[1:2]) {
		t.Error("a decision with no returned keys does not cover a line with none")
	}
}

func TestOrderLineKeepsReturnedAgeOrder(t *testing.T) {
	line := []LineEntry{
		{Issue: Issue{Key: "A-3"}, Part: PartReturned},
		{Issue: Issue{Key: "A-2"}, Part: PartReturned},
		{Issue: Issue{Key: "A-1"}, Part: PartReturned},
		{Issue: Issue{Key: "A-4", Priority: P0}, Part: PartStarting},
		{Issue: Issue{Key: "A-5"}, Part: PartStarting},
	}
	for _, tc := range []struct {
		setting RankSetting
		bands   []RankBand
		keys    []string
		labels  []string
		ps      []Priority
		places  []int
	}{
		{PriorityFirst, []RankBand{
			{Band: "P2", Returned: []string{"A-1", "A-3"}, Starting: []string{"A-5", "A-4"}},
			{Band: "none", Returned: []string{"A-2"}},
		}, []string{"A-3", "A-1", "A-5", "A-4", "A-2"}, []string{"P2", "P2", "P2", "P2", "none"},
			[]Priority{P2, P2, P2, P2, NoPriority}, []int{1, 2, 1, 2, 1}},
		{BoardRankAlone, []RankBand{{Band: "all", Returned: []string{"A-1", "A-2", "A-3"}, Starting: []string{"A-5", "A-4"}}},
			[]string{"A-3", "A-2", "A-1", "A-5", "A-4"}, []string{"all", "all", "all", "all", "all"},
			[]Priority{NoPriority, NoPriority, NoPriority, NoPriority, NoPriority}, []int{1, 2, 3, 1, 2}},
	} {
		t.Run(string(tc.setting), func(t *testing.T) {
			got, ok := OrderLine(line, RankDecision{Setting: tc.setting, Bands: tc.bands})
			if !ok || !reflect.DeepEqual(keysOf(WaitingIssues(got)), tc.keys) {
				t.Fatalf("OrderLine = %v, %t, want %v", keysOf(WaitingIssues(got)), ok, tc.keys)
			}
			for i, entry := range got {
				if entry.Band != tc.labels[i] || entry.Priority != tc.ps[i] || entry.PartPlace != tc.places[i] {
					t.Errorf("entry %v: want band %s, priority %v, place %d", entry, tc.labels[i], tc.ps[i], tc.places[i])
				}
			}
			for _, entry := range line {
				if entry.Band != "" || entry.PartPlace != 0 {
					t.Fatalf("OrderLine changed its input: %v", entry)
				}
			}
		})
	}
}

func TestOrderLineRefusesInvalidDecisions(t *testing.T) {
	line := []LineEntry{{Issue: Issue{Key: "A-1"}, Part: PartReturned}, {Issue: Issue{Key: "A-2"}, Part: PartStarting}}
	band := func(label string, returned, starting []string) RankBand { return RankBand{label, returned, starting} }
	r, s := []string{"A-1"}, []string{"A-2"}
	for _, tc := range []struct {
		name    string
		setting RankSetting
		bands   []RankBand
	}{
		{"missing key", PriorityFirst, []RankBand{band("P0", r, nil)}},
		{"extra key", PriorityFirst, []RankBand{band("P0", r, []string{"A-2", "A-3"})}},
		{"key repeated", PriorityFirst, []RankBand{band("P0", r, nil), band("P1", r, s)}},
		{"key repeated across parts", PriorityFirst, []RankBand{band("P0", r, []string{"A-1", "A-2"})}},
		{"wrong part", PriorityFirst, []RankBand{band("P0", s, r)}},
		{"priority bands out of order", PriorityFirst, []RankBand{band("P1", r, nil), band("P0", nil, s)}},
		{"repeated priority band", PriorityFirst, []RankBand{band("P0", r, nil), band("P0", nil, s)}},
		{"unknown priority band", PriorityFirst, []RankBand{band("all", r, s)}},
		{"unknown setting", "unknown", []RankBand{band("P0", r, s)}},
		{"wrong board band", BoardRankAlone, []RankBand{band("P0", r, s)}},
		{"two board bands", BoardRankAlone, []RankBand{band("all", r, nil), band("all", nil, s)}},
		{"missing board band", BoardRankAlone, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, ok := OrderLine(line, RankDecision{Setting: tc.setting, Bands: tc.bands}); ok || got != nil {
				t.Fatalf("OrderLine = %v, %t, want refusal and no line", got, ok)
			}
		})
	}
}

func TestOrderLineAcceptsEmptyLine(t *testing.T) {
	for _, decision := range []RankDecision{
		{Setting: PriorityFirst},
		{Setting: BoardRankAlone},
		{Setting: BoardRankAlone, Bands: []RankBand{{Band: "all"}}},
	} {
		if got, ok := OrderLine(nil, decision); !ok || len(got) != 0 {
			t.Fatalf("OrderLine on empty line with %+v = %v, %t, want a current empty line", decision, got, ok)
		}
	}
}

func TestAdmissionBlockAlwaysEncodesRank(t *testing.T) {
	for _, block := range []AdmissionBlock{{}, {Rank: AdmissionRank{ReadAt: new(time.Time)}}} {
		encoded, err := json.Marshal(block)
		if err != nil {
			t.Fatal(err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(encoded, &got); err != nil {
			t.Fatal(err)
		}
		if want := `{"order":[],"readAt":null,"unread":null}`; string(got["rank"]) != want {
			t.Errorf("rank = %s, want %s", got["rank"], want)
		}
	}
}
