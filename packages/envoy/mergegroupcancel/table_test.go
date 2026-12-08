//ci:reads .github/merge-group-cancels.cases.json TestEveryCaseOfTheSharedTable the shared cases of merge-group-cancels.sh and this decision

package mergegroupcancel_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/envoy/mergegroupcancel"
	"github.com/sjawhar/envoy/mergegroupcancel/mergegroupcanceltest"
)

func readSharedTable(t *testing.T) []mergegroupcanceltest.Case {
	t.Helper()
	return mergegroupcanceltest.ReadCases(t, "../../../.github/merge-group-cancels.cases.json")
}

func sharedTableModes(cases []mergegroupcanceltest.Case) error {
	names := make(map[string]bool, len(cases))
	var started, removal bool
	for _, tc := range cases {
		if names[tc.Name] {
			return fmt.Errorf("two cases of one name: %q", tc.Name)
		}
		names[tc.Name] = true
		switch tc.Mode {
		case "started":
			started = true
		case "removal":
			removal = true
		default:
			return fmt.Errorf("case %q has unknown mode %q", tc.Name, tc.Mode)
		}
	}
	if !started {
		return fmt.Errorf("no case of the started mode")
	}
	if !removal {
		return fmt.Errorf("no case of the removal mode")
	}
	return nil
}

func TestTheSharedTableHasBothModes(t *testing.T) {
	if err := sharedTableModes(readSharedTable(t)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		cases []mergegroupcanceltest.Case
		want  string
	}{
		{"empty", nil, "no case of the started mode"},
		{"no started", []mergegroupcanceltest.Case{{Name: "removal: only", Mode: "removal"}}, "no case of the started mode"},
		{"no removal", []mergegroupcanceltest.Case{{Name: "started: only", Mode: "started"}}, "no case of the removal mode"},
		{"duplicate name", []mergegroupcanceltest.Case{{Name: "same", Mode: "started"}, {Name: "same", Mode: "removal"}}, "two cases of one name"},
		{"unknown mode", []mergegroupcanceltest.Case{{Name: "typo", Mode: "removed"}}, "unknown mode"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := sharedTableModes(tc.cases)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("sharedTableModes = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestEveryCaseOfTheSharedTable(t *testing.T) {
	cases := readSharedTable(t)
	if err := sharedTableModes(cases); err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			runs := make([]mergegroupcancel.Run, len(tc.Runs))
			for i, run := range tc.Runs {
				runs[i] = mergegroupcancel.Run{
					ID: run.ID, Event: run.Event, HeadBranch: run.HeadBranch, HeadSha: run.HeadSha,
					Status: run.Status, CreatedAt: run.CreatedAt, DisplayTitle: run.DisplayTitle, Actor: run.Actor,
				}
			}
			before := slices.Clone(runs)
			var got mergegroupcancel.Decision
			switch tc.Mode {
			case "started":
				got = mergegroupcancel.DecideStarted(mergegroupcancel.Asking{
					ID: tc.Asking.ID, HeadBranch: tc.Asking.HeadBranch,
				}, runs)
			case "removal":
				if len(tc.Reads) != 2 {
					t.Fatalf("reads has %d entries, want 2", len(tc.Reads))
				}
				removed := mergegroupcancel.Removed{
					Ref: tc.Removed.Ref, HeadSha: tc.Removed.HeadSha, Reason: tc.Removed.Reason,
				}
				var reads [2]mergegroupcancel.Read
				for i, lines := range tc.Reads {
					var err error
					reads[i], err = mergegroupcanceltest.ParseRead(removed.Ref, lines)
					if err != nil {
						t.Fatalf("read %d: %v", i+1, err)
					}
				}
				got = mergegroupcancel.DecideRemoval(removed, runs, reads, tc.Merged)
			default:
				t.Fatalf("unknown mode %q", tc.Mode)
			}
			var cancels []int64
			for _, verdict := range got.Cancels {
				cancels = append(cancels, verdict.Run.ID)
			}
			if !slices.Equal(cancels, tc.Cancels) {
				t.Errorf("cancels = %v, want %v", cancels, tc.Cancels)
			}
			if got.Unknown != tc.Unknown {
				t.Errorf("unknown = %t, want %t", got.Unknown, tc.Unknown)
			}
			if !slices.Equal(runs, before) {
				t.Error("decision changed the input runs")
			}
			judged := make(map[int64]int, len(runs))
			for _, verdicts := range [][]mergegroupcancel.Verdict{got.Cancels, got.Kept} {
				for _, verdict := range verdicts {
					judged[verdict.Run.ID]++
					if verdict.Reason == "" {
						t.Errorf("run %d has no reason", verdict.Run.ID)
					}
				}
			}
			for _, run := range runs {
				if judged[run.ID] != 1 {
					t.Errorf("run %d has %d verdicts, want 1", run.ID, judged[run.ID])
				}
			}
		})
	}
}

// These facts lie outside the shared table's run/time shape. In particular,
// started-mode listings omit Event, and incomplete dispatch metadata is kept.
func TestTypedInputsKeepBashParity(t *testing.T) {
	branch := "gh-readonly-queue/main/pr-42-abcdef0"
	head := strings.Repeat("a", 40)
	created := time.Date(2026, 12, 5, 18, 0, 0, 0, time.UTC)
	original := mergegroupcancel.Run{ID: 1, HeadBranch: branch, HeadSha: head, Status: "waiting", CreatedAt: created}
	asking := mergegroupcancel.Run{ID: 10, HeadBranch: branch, HeadSha: head, Status: "in_progress", CreatedAt: created.Add(time.Minute)}
	title := "CI replacement: run 1, work envoy-go_5, attempt 2, head " + head
	for _, tc := range []struct {
		name, event, actor, title, head string
		want                            []int64
	}{
		{"omitted event", "", "", "", head, []int64{1, 2}},
		{"valid replacement", "workflow_dispatch", "github-actions[bot]", title, head, []int64{1, 2}},
		{"missing actor", "workflow_dispatch", "", title, head, []int64{1}},
		{"missing title", "workflow_dispatch", "github-actions[bot]", "", head, []int64{1}},
		{"missing head", "workflow_dispatch", "github-actions[bot]", title, "", []int64{1}},
		{"final newline", "workflow_dispatch", "github-actions[bot]", title + "\n", head, []int64{1}},
		{"another event", "push", "github-actions[bot]", title, head, []int64{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate := mergegroupcancel.Run{
				ID: 2, HeadBranch: branch, HeadSha: tc.head, Status: "pending", CreatedAt: created.Add(time.Second),
				Event: tc.event, Actor: tc.actor, DisplayTitle: tc.title,
			}
			runs := []mergegroupcancel.Run{asking, candidate, original}
			reads := [2]mergegroupcancel.Read{{BaseTip: head}, {BaseTip: head}}
			for mode, got := range map[string]mergegroupcancel.Decision{
				"started": mergegroupcancel.DecideStarted(mergegroupcancel.Asking{ID: asking.ID, HeadBranch: branch}, runs),
				"removal": mergegroupcancel.DecideRemoval(mergegroupcancel.Removed{Ref: branch}, runs, reads, nil),
			} {
				var ids []int64
				for _, verdict := range got.Cancels {
					ids = append(ids, verdict.Run.ID)
				}
				want := slices.Clone(tc.want)
				if mode == "removal" {
					want = append(want, asking.ID)
				}
				if !slices.Equal(ids, want) || got.Unknown {
					t.Errorf("%s cancels = %v, unknown = %t; want %v, false", mode, ids, got.Unknown, want)
				}
			}
		})
	}
}

func TestTypedTimesUseWholeSecondsAndTextActOrder(t *testing.T) {
	branch := "gh-readonly-queue/main/pr-42-abcdef0"
	created := time.Date(2026, 12, 5, 18, 0, 0, 0, time.UTC)
	var runs []mergegroupcancel.Run
	for _, entry := range []struct {
		id    int64
		after time.Duration
	}{
		{10, 2900 * time.Millisecond},
		{1, 100 * time.Millisecond},
		{3, 0},
		{5, -500 * time.Millisecond},
		{6, 2100 * time.Millisecond},
		{2, 110 * time.Millisecond},
		{4, -500 * time.Millisecond},
	} {
		runs = append(runs, mergegroupcancel.Run{
			ID: entry.id, HeadBranch: branch, Status: "in_progress", CreatedAt: created.Add(entry.after),
		})
	}
	got := mergegroupcancel.DecideStarted(mergegroupcancel.Asking{ID: 10, HeadBranch: branch}, runs)
	var ids []int64
	for _, verdict := range got.Cancels {
		ids = append(ids, verdict.Run.ID)
	}
	if want := []int64{4, 5, 2, 1, 3}; !slices.Equal(ids, want) {
		t.Fatalf("cancels = %v, want %v: same-second runs are kept; act order is UTC text, then ID", ids, want)
	}
}

func TestParseReadUsesExactRefsAndTheFirstMatchingTip(t *testing.T) {
	branch := "gh-readonly-queue/release/next/pr-42-abcdef0"
	lines := "unrelated\trefs/heads/release/next-extra\n" +
		"head\trefs/heads/" + branch + "\n" +
		"later\trefs/heads/" + branch + "\n" +
		"\tbase\t\trefs/heads/release/next\t\n" +
		"later\trefs/heads/release/next"
	got, err := mergegroupcanceltest.ParseRead(branch, lines)
	if err != nil || got != (mergegroupcancel.Read{BranchTip: "head", BaseTip: "base"}) {
		t.Fatalf("ParseRead = %+v, %v; want first exact branch and nested-base tips", got, err)
	}
	if _, err := mergegroupcanceltest.ParseRead("feature/not-a-queue-branch", lines); err == nil {
		t.Fatal("ParseRead accepted a non-queue branch")
	}
}
