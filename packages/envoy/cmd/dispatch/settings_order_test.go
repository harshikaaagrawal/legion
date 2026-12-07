package main

import (
	"slices"
	"testing"
)

func TestOrderedSettingsKeepsGroupAndRowOrder(t *testing.T) {
	t.Parallel()
	got := orderedSettings([]settingGroup{
		{Order: 20, Settings: []setting{{Name: "THIRD"}}},
		{Order: 10, Settings: []setting{{Name: "FIRST"}, {Name: "SECOND"}}},
	})
	want := []setting{{Name: "FIRST"}, {Name: "SECOND"}, {Name: "THIRD"}}
	if !slices.Equal(got, want) {
		t.Errorf("orderedSettings = %v, want %v", got, want)
	}
}

// declareSettingGroup refuses a group whose Order a declared group already has, rather than leave
// the two groups' places to the sort.
func TestDeclareSettingGroupRefusesAnOrderAnotherGroupHas(t *testing.T) {
	// Not parallel: it declares a group in the package's settings registry (settingGroups).
	if len(settingGroups) == 0 {
		t.Fatal("no setting group is declared, so the test has no Order to repeat")
	}
	declared := slices.Clone(settingGroups)
	t.Cleanup(func() { settingGroups = declared })
	repeated := declared[0].Order
	defer func() {
		if recovered := recover(); recovered == nil {
			t.Fatalf("declareSettingGroup accepted Order %d, which a declared group already has", repeated)
		}
	}()
	declareSettingGroup(settingGroup{Order: repeated})
}
