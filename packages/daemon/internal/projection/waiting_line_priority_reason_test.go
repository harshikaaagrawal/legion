package projection

import (
	"testing"

	"github.com/sjawhar/legion/daemon/internal/record"
)

// The band comes from Dispatch's decision. The reason distinguishes priority inherited
// through a parent chain from a higher band inherited as a start prerequisite.
func TestWaitingLineReasonSaysThePriorityThatPlacedTheMember(t *testing.T) {
	for _, tc := range []struct {
		name  string
		entry record.LineEntry
		want  string
	}{
		{
			name: "a prerequisite ranked above its resolved priority",
			entry: record.LineEntry{Issue: record.Issue{Key: "LEGION-11", Tree: "LEGION-10",
				Resolved: record.Resolved{Known: true, Priority: record.P2, From: "LEGION-10"}},
				Kind: record.LineFirstPhase, Band: "P0", Priority: record.P0, Part: record.PartStarting, PartPlace: 1},
			want: "It has not started. It waits at P0, from the rank of an issue it blocks. " +
				"It is 1st of 2 issues at P0 that have not started, in Dispatch's delivery rank, " +
				"and 1 issue at P0 whose work came back stands ahead of all of them.",
		},
		{
			name: "a root with no priority",
			entry: record.LineEntry{Issue: record.Issue{Key: "LEGION-20", Tree: "LEGION-20"},
				Kind: record.LineQueuedRoot, Band: "none", Part: record.PartStarting, PartPlace: 2},
			want: "It has not started. It has no priority, so it waits after every issue at P0 to P3. " +
				"It is 2nd of 2 issues with no priority that have not started, in Dispatch's delivery rank, " +
				"and 1 issue with no priority whose work came back stands ahead of all of them.",
		},
		{
			name: "a returning child at its resolved priority",
			entry: record.LineEntry{Issue: record.Issue{Key: "LEGION-31", Tree: "LEGION-30",
				Resolved: record.Resolved{Known: true, Priority: record.P2, From: "LEGION-30"}},
				Kind: record.LineReturning, Band: "P2", Priority: record.P2, Part: record.PartReturned, PartPlace: 1},
			want: "Its work came back. It waits at P2, the priority of LEGION-30, the nearest issue above it in Dispatch that has one. " +
				"It is 1st of 2 issues at P2 whose work came back, " +
				"and they take the free slots before the issues at P2 that have not started.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := waitingLineReason(tc.entry, 2, 1); got != tc.want {
				t.Fatalf("waitingLineReason = %q, want %q", got, tc.want)
			}
		})
	}
}
