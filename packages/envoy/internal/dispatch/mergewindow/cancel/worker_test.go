package cancel_test

//ci:reads .github/merge-group-cancels.cases.json TestMergeGroupCancelCases drives the cancel worker with every shared case of merge-group-cancels.sh and the shared decision (readSharedCases)

import (
	"slices"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/mergewindow/cancel"
	"github.com/sjawhar/envoy/mergegroupcancel"
	"github.com/sjawhar/envoy/mergegroupcancel/mergegroupcanceltest"
)

// traceCase is one row of TestMergeGroupCancelCases: its name and its run on a rig of its own.
type traceCase struct {
	name string
	run  func(t *testing.T, r *rig)
}

// traceRows are every row of TestMergeGroupCancelCases: startedRows are the rows of a
// checks_requested event, removalRows of a destroyed one, and lifeRows of the worker's claims,
// calls and reads.
var traceRows = [][]traceCase{startedRows, removalRows, lifeRows}

func readSharedCases(t *testing.T) []mergegroupcanceltest.Case {
	t.Helper()
	cases := mergegroupcanceltest.ReadCases(t, "../../../../../../.github/merge-group-cancels.cases.json")
	modes := map[string]int{}
	for _, tc := range cases {
		modes[tc.Mode]++
	}
	if modes["started"] == 0 || modes["removal"] == 0 || len(modes) != 2 {
		t.Fatalf("the shared table's modes are %v, want started and removal cases alone", modes)
	}
	return cases
}

// runSharedCase drives the worker with tc's inputs: its runs on the fake, and the event of its
// mode. A started case is the asking group's checks_requested, received at t0. A removal case is
// the destroyed event of its ref and head (its removed head, or where it names none, as CI's act
// does not, the head of the earliest run on the ref), received a minute before the first read, so
// a read that names that head is the 60 s bound's; its two reads are the two snapshots, ten
// seconds apart, and its merged heads are the ones the compare finds in the base. The worker's
// force-cancels are the case's cancels, in order.
func runSharedCase(t *testing.T, r *rig, tc mergegroupcanceltest.Case) {
	for _, run := range tc.Runs {
		r.gh.add(&fakeRun{
			ID: run.ID, Event: run.Event, HeadBranch: run.HeadBranch, HeadSHA: run.HeadSha, Status: run.Status,
			CreatedAt: run.CreatedAt, DisplayTitle: run.DisplayTitle, Actor: run.Actor,
		})
	}
	var d cancel.Delivery
	received := t0
	switch tc.Mode {
	case "started":
		d = startedOf("guid-shared", &fakeRun{HeadBranch: tc.Asking.HeadBranch, HeadSHA: tc.Asking.HeadSha})
	case "removal":
		head := tc.Removed.HeadSha
		if head == "" {
			var earliest time.Time
			for _, run := range tc.Runs {
				if run.HeadBranch == tc.Removed.Ref && (head == "" || run.CreatedAt.Before(earliest)) {
					head, earliest = run.HeadSha, run.CreatedAt
				}
			}
		}
		if len(tc.Reads) != 2 {
			t.Fatalf("the case has %d reads, want 2", len(tc.Reads))
		}
		var reads [2]mergegroupcancel.Read
		for i, lines := range tc.Reads {
			var err error
			if reads[i], err = mergegroupcanceltest.ParseRead(tc.Removed.Ref, lines); err != nil {
				t.Fatalf("read %d: %v", i+1, err)
			}
		}
		second := t0.Add(10 * time.Second)
		r.gh.change(func(f *fakeGitHub) {
			f.refs[tc.Removed.Ref] = until(second, reads[0].BranchTip, reads[1].BranchTip)
			f.refs["main"] = until(second, reads[0].BaseTip, reads[1].BaseTip)
			for _, head := range tc.Merged {
				f.merged[head] = true
			}
		})
		d = destroyedOf("guid-shared", &fakeRun{HeadBranch: tc.Removed.Ref, HeadSHA: head}, tc.Removed.Reason)
		received = t0.Add(-time.Minute)
	default:
		t.Fatalf("unknown mode %q", tc.Mode)
	}
	id := r.recordAt(d, received)
	r.drain(r.worker("shared", r.db.Pool))
	r.requirePosts(tc.Cancels...)
	outcome := decision(t, r.db.Pool, id)
	switch {
	case tc.Unknown && outcome != string(cancel.OutcomeHandedOff):
		t.Fatalf("an unknown decision's event is %q, want handed_off", outcome)
	case len(tc.Cancels) > 0 && outcome != string(cancel.OutcomeCancelled):
		t.Fatalf("the event is %q, want cancelled", outcome)
	case len(tc.Cancels) == 0 && outcome == string(cancel.OutcomeCancelled):
		t.Fatalf("the event is cancelled with no run to cancel")
	}
	var cancelled []int64
	for _, line := range r.lines(decisionLine, "guid-shared") {
		if line["verdict"] == "cancel" {
			cancelled = append(cancelled, int64(line["run_id"].(float64)))
		}
	}
	if !slices.Equal(cancelled, tc.Cancels) {
		t.Fatalf("the decision lines cancel %v, want %v", cancelled, tc.Cancels)
	}
	r.outcome("guid-shared")
}

// TestMergeGroupCancelCases holds the claiming cancel worker to the trace's rows (traceRows) and to
// every case of the shared table, each on a database of its own, a fake GitHub that records every
// request with its identity, and the fake clock. Each row reads the actual requests and the
// worker's decision, outcome and request lines.
func TestMergeGroupCancelCases(t *testing.T) {
	t.Parallel()
	for _, rows := range traceRows {
		for _, row := range rows {
			t.Run(row.name, func(t *testing.T) {
				t.Parallel()
				r := newRig(t)
				row.run(t, r)
				r.requireEveryRequestLogged()
			})
		}
	}
	for _, tc := range readSharedCases(t) {
		t.Run(tc.Name, func(t *testing.T) {
			t.Parallel()
			r := newRig(t)
			runSharedCase(t, r, tc)
			r.requireEveryRequestLogged()
		})
	}
}
