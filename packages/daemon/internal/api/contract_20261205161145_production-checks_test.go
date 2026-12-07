package api

import (
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

func init() {
	registerEntryTestRows(entryTestRows{
		entry:  productionChecksContract,
		states: func(*testing.T) []State { return []State{productionChecksState()} },
		carry: func(state State) State {
			fixture := productionChecksState().Issues["LEGION-208"]
			issues := maps.Clone(state.Issues)
			keys := slices.Sorted(maps.Keys(issues))
			if len(keys) > 0 {
				issue := issues[keys[0]]
				issue.Check, issue.ProductionChecks = fixture.Check, fixture.ProductionChecks
				issue.CloseWait = fixture.CloseWait
				issues[keys[0]] = issue
			}
			state.Issues = issues
			return state
		},
	})
}

func productionChecksState() State {
	first := time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)
	second := first.Add(time.Hour)
	wake := second.Add(time.Hour)
	checks := []CheckView{
		{Repo: "acme/widgets", PullRequest: 42, MergeCommit: "merge-first", OpenedAt: first, Role: string(claim.RoleTester),
			Looks: 1, NextWakeAt: wake, LastWake: &CheckWakeView{Kind: "merge", Detail: "merge-first", At: first}},
		{Repo: "acme/widgets", PullRequest: 43, MergeCommit: "merge-second", OpenedAt: second, Role: string(claim.RoleTester),
			Looks: 1, LookOpen: true, NextWakeAt: wake, LastWake: &CheckWakeView{Kind: "merge", Detail: "merge-second", At: second}},
	}
	wait := &CloseWaitView{Since: &first, Production: &CloseWaitProductionView{State: "open", Generation: 2, Merge: "merge-first", Since: first},
		ProductionChecks: []CloseWaitProductionView{
			{State: "not_run", Generation: 2, Merge: "merge-previous", OpenedAt: new(first.Add(-time.Hour)), Outcome: "not_run", Since: first},
			{State: "open", Generation: 2, Merge: "merge-first", OpenedAt: &first, NextLookAt: &wake, Since: first},
			{State: "open", Generation: 2, Merge: "merge-second", OpenedAt: &second, Since: second},
		}}
	return State{
		Daemon: DaemonInfo{Project: "legion", SchemaVersion: 1, Boots: 1, FirstBootAt: first, StartedAt: first},
		Issues: map[string]Issue{
			"LEGION-208": {Key: "LEGION-208", Generation: 2, Phase: phase.Verifying, Status: "testing", Tree: "LEGION-208",
				Repo: "acme/widgets", DefaultBranch: "main", Workers: map[claim.Role]PhaseView{}, Check: &checks[1], ProductionChecks: checks, CloseWait: wait},
		},
	}
}

func TestACallerBelowTheProductionChecksContractGetsTheNewestCheckAlone(t *testing.T) {
	state := productionChecksState()
	const operator = "192.0.2.1:41000"
	contract := entryNumber(productionChecksContract)
	for _, tc := range []struct {
		name, remote string
		claims       []supervise.Claim
		stated       int
		lists, wait  bool
	}{
		{"stated contract below the entry", operator, podClaims(DaemonAPIVersion()), contract - 1, false, true},
		{"legacy pod with no contract header", statePodAddr + ":41000", podClaims(pauseContract), 0, false, false},
		{"stated contract at the entry", operator, podClaims(pauseContract), contract, true, true},
		{"operator without a contract", operator, podClaims(pauseContract), 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handler := stateServer(t, state, tc.claims)
			check := func(issue Issue) {
				t.Helper()
				if issue.Check == nil || issue.Check.PullRequest != 43 {
					t.Fatalf("check = %+v, want the newest open check (#43)", issue.Check)
				}
				wantChecks, wantHolds := 0, 0
				if tc.lists {
					wantChecks, wantHolds = 2, 3
				}
				if len(issue.ProductionChecks) != wantChecks {
					t.Fatalf("productionChecks = %+v, want %d entries", issue.ProductionChecks, wantChecks)
				}
				if !tc.wait {
					if issue.CloseWait != nil {
						t.Fatalf("legacy pod received closeWait: %+v", issue.CloseWait)
					}
					return
				}
				if issue.CloseWait == nil || issue.CloseWait.Production == nil || len(issue.CloseWait.ProductionChecks) != wantHolds {
					t.Fatalf("closeWait = %+v, want the singular term and %d list entries", issue.CloseWait, wantHolds)
				}
			}
			var served State
			if err := json.Unmarshal(stateStating(t, handler, tc.remote, tc.stated), &served); err != nil {
				t.Fatal(err)
			}
			check(served.Issues["LEGION-208"])
			response := asked(t, handler, tc.remote, "/legion/v1/issues/LEGION-208/record", tc.stated)
			if response.Code != http.StatusOK {
				t.Fatalf("record returned %d: %s", response.Code, response.Body)
			}
			var issue Issue
			if err := json.Unmarshal(response.Body.Bytes(), &issue); err != nil {
				t.Fatal(err)
			}
			check(issue)
		})
	}
	if issue := state.Issues["LEGION-208"]; len(issue.ProductionChecks) != 2 || len(issue.CloseWait.ProductionChecks) != 3 {
		t.Fatal("narrowing modified its source")
	}
}
