package record

import (
	"fmt"
	"reflect"
	"strings"
	"testing"
)

func TestTheSlotsReadingCountsOnlyHoldersBelowTheFirstWaiterInTheDecision(t *testing.T) {
	holders := []SlotHolder{
		{Issue: Issue{Key: "ACME-4"}, State: HolderWorking},
		{Issue: Issue{Key: "ACME-5"}, State: HolderWorking},
		{Issue: Issue{Key: "ACME-6"}, State: HolderWorking},
	}
	below := []RankHolder{
		{Issue: "ACME-4", BelowFirst: true},
		{Issue: "ACME-5"},
		{Issue: "ACME-7", BelowFirst: true}, // No longer holds a slot.
	}
	for _, tc := range []struct {
		name string
		d    *RankDecision
		want *BelowFirstWaiting
		said string
	}{
		{"stored decision", &RankDecision{First: "ACME-2", Holders: below}, &BelowFirstWaiting{Count: 1, First: "ACME-2"},
			"1 holder ranks below ACME-2, which waits for a slot."},
		{"a decision with no first", &RankDecision{Holders: below}, &BelowFirstWaiting{}, "No issue waits for a slot."},
		{"no current decision", nil, nil,
			"The count of holders below the first waiting issue waits for Dispatch's delivery rank decision."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reading := SlotsReadingOf(4, holders, nil, nil, tc.d)
			if !reflect.DeepEqual(reading.BelowFirstWaiting, tc.want) {
				t.Errorf("belowFirstWaiting = %+v, want %+v", reading.BelowFirstWaiting, tc.want)
			}
			if !strings.HasSuffix(reading.Line, ". "+tc.said) {
				t.Errorf("the slots line is %q, want it to end %q", reading.Line, tc.said)
			}
		})
	}
}

// The slots reading counts its P0 holders with the count `admission.p0Holders` is: HoldersOf adds
// each slot's issue through SlotHolders.Add, which reads Issue.StartsNow, so a holder is P0 by the
// priority Dispatch resolves for it where Dispatch sent one, and by its own priority otherwise,
// and never by its tree root's. The two counts are read over the same holders in each row. Every
// holder is also a slot in use and is counted in one of the five states, a P0 holder too, so the
// slots in use can be more than the cap, and the line says how many of them are P0.
func TestTheSlotsReadingCountsP0HoldersAsAdmissionP0HoldersDoes(t *testing.T) {
	resolved := func(p Priority, from string) Resolved { return Resolved{Priority: p, From: from, Known: true} }
	holder := func(key string, own Priority, dispatch Resolved) SlotHolder {
		return SlotHolder{Issue: Issue{Key: key, Tree: key, Priority: own, Resolved: dispatch}, State: HolderIdle}
	}
	for _, tc := range []struct {
		name    string
		cap     int
		holders []SlotHolder
		want    int
	}{
		{name: "no holder", cap: 2},
		{name: "holders with no P0 priority", cap: 2, holders: []SlotHolder{
			holder("ACME-1", NoPriority, Resolved{}), holder("ACME-2", P3, Resolved{}), holder("ACME-3", NoPriority, resolved(P1, "OTHER-5"))}},
		{name: "a P0 of its own priority, with an older Dispatch that resolves none", cap: 2, want: 1, holders: []SlotHolder{
			holder("ACME-1", P0, Resolved{}), holder("ACME-2", NoPriority, Resolved{})}},
		{name: "a P0 that Dispatch resolves from another issue", cap: 2, want: 1, holders: []SlotHolder{
			holder("ACME-1", NoPriority, resolved(P0, "OTHER-5")), holder("ACME-2", NoPriority, Resolved{})}},
		{name: "an own P0 that Dispatch resolves to P1 or to none is no P0", cap: 2, holders: []SlotHolder{
			holder("ACME-1", P0, resolved(P1, "OTHER-5")), holder("ACME-2", P0, Resolved{Known: true})}},
		{name: "more P0 holders than the cap", cap: 1, want: 3, holders: []SlotHolder{
			holder("ACME-1", NoPriority, Resolved{}), holder("ACME-2", P0, Resolved{}),
			holder("ACME-3", NoPriority, resolved(P0, "OTHER-5")), holder("ACME-4", P0, resolved(P0, ""))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			issues := make([]Issue, len(tc.holders))
			slots := make([]Slot, len(tc.holders))
			for i, held := range tc.holders {
				issues[i], slots[i] = held.Issue, Slot{Issue: held.Issue.Key, Index: i}
			}
			reading := SlotsReadingOf(tc.cap, tc.holders, nil, nil, nil)
			held := HoldersOf(issues, slots)
			if reading.P0 != tc.want || reading.P0 != held.P0 {
				t.Errorf("the reading says %d P0 holders, HoldersOf %d, want %d", reading.P0, held.P0, tc.want)
			}
			if reading.InUse != len(tc.holders) || reading.InUse != held.Total() || reading.Cap != tc.cap {
				t.Errorf("the reading says %d of %d in use, want %d of %d, the holders HoldersOf counts, %d (%+v)",
					reading.InUse, reading.Cap, len(tc.holders), tc.cap, held.Total(), held)
			}
			if states := reading.Working.Count + reading.Stopped.Count + reading.Person.Count + reading.Issue.Count + reading.Idle.Count; states != reading.InUse {
				t.Errorf("the five states count %d holders and the reading %d slots in use", states, reading.InUse)
			}
			if want := fmt.Sprintf("slots: %d of %d in use (%d P0): ", len(tc.holders), tc.cap, tc.want); !strings.HasPrefix(reading.Line, want) {
				t.Errorf("the reading's line is %q, want it to open %q", reading.Line, want)
			}
		})
	}
}
