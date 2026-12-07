package blockers

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

func TestJudgeLineUsesOnlyACurrentRankDecision(t *testing.T) {
	pool := migratedPool(t)
	records := record.NewStore()
	now := time.Date(2026, 12, 1, 14, 0, 0, 0, time.UTC)
	const first, second = "LEGION-1", "LEGION-2"
	issues := []record.Issue{
		{Key: first, Tree: first, Project: testProject, Status: "todo", Phase: phase.Admitted, HandedOver: true},
		{Key: second, Tree: second, Project: testProject, Status: "todo", Phase: phase.Admitted, HandedOver: true},
	}
	// Both roots wait for a slot alone: nothing holds them back.
	decision := record.RankDecision{Project: testProject, Setting: record.BoardRankAlone, ReadAt: now.Add(-time.Minute),
		Bands: []record.RankBand{{Band: "all", Starting: []string{second, first}}}, First: second, Waiting: []string{first, second},
		ReadSet: record.RankReadSet{Issues: map[string]int64{first: 17, second: 2}, Projects: map[string]int64{testProject: 1}}}
	unread := record.RankUnread{Reason: "Dispatch refused the rank read.", Since: now.Add(-time.Hour)}
	expired := decision
	expired.HiddenInputs, expired.RequestedAt = true, now.Add(-record.HiddenRankTTL-time.Second)
	atExpiry := decision
	atExpiry.HiddenInputs, atExpiry.RequestedAt = true, now.Add(-record.HiddenRankTTL)
	changed := decision
	changed.Bands = []record.RankBand{{Band: "all", Returned: []string{second}, Starting: []string{first}}}
	foreign := decision
	foreign.Project = "OTHER"
	extraHolder := decision
	extraHolder.Holders = []record.RankHolder{{Issue: "LEGION-3", BelowFirst: true}}
	otherWaiting := decision
	otherWaiting.Waiting = []string{first}
	// since is the start of the wait a judgement reports where no unread state is stored: taken
	// from the stored decision (its deadline once expired, else its read), and zero with none.
	for _, tc := range []struct {
		name   string
		state  record.RankState
		reason string
		since  time.Time
	}{
		{name: "no decision", reason: "since the daemon started"},
		{"current", record.RankState{Decision: &decision}, "", time.Time{}},
		{"stored unread", record.RankState{Decision: &decision, Unread: &unread}, unread.Reason, time.Time{}},
		{"changed part", record.RankState{Decision: &changed}, "line changed", changed.ReadAt},
		{"different project", record.RankState{Decision: &foreign}, "line changed", foreign.ReadAt},
		{"extra holder", record.RankState{Decision: &extraHolder}, record.RankReasonHoldersChanged, extraHolder.ReadAt},
		{"other issues waiting for a slot", record.RankState{Decision: &otherWaiting}, record.RankReasonWaitingChanged, otherWaiting.ReadAt},
		// A decision is expired at its deadline, the judgement's own moment here.
		{"at expiry", record.RankState{Decision: &atExpiry}, "hidden inputs", now},
		{"past expiry", record.RankState{Decision: &expired}, "hidden inputs", now.Add(-time.Second)},
		{"new decision clears unread", record.RankState{Decision: &decision}, "", time.Time{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.state.Decision != nil {
				inTx(t, pool, func(tx pgx.Tx) {
					ctx := record.WithIssueWrites(context.Background())
					if err := records.PutRankState(ctx, tx, testProject, tc.state); err != nil {
						t.Fatal(err)
					}
					if !record.RecordsWritten(ctx) || len(record.IssuesWritten(ctx)) != 0 {
						t.Fatal("rank write should mark the project records, not any issue")
					}
				})
			}
			inTx(t, pool, func(tx pgx.Tx) {
				rows, facts, line, held, err := JudgeLine(context.Background(), tx, records, testProject, issues, nil, record.LineFacts{}, nil, now)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(facts.RankState, tc.state) {
					t.Fatalf("rank state = %+v, want %+v", facts.RankState, tc.state)
				}
				current := tc.reason == ""
				if facts.RankCurrent != current || (current && facts.RankReason != "") || (!current && !strings.Contains(facts.RankReason, tc.reason)) {
					t.Errorf("current = %t, reason = %q, want current %t, reason containing %q", facts.RankCurrent, facts.RankReason, current, tc.reason)
				}
				block := AdmissionOf(issues, nil, rows, facts, line, held, 1).Block
				want := []string{first, second}
				if current {
					want = []string{second, first}
				}
				if !slices.Equal(block.Waiting, want) {
					t.Errorf("waiting = %v, want %v", block.Waiting, want)
				}
				if tc.state.Decision == nil {
					if block.Rank.ReadAt != nil || block.Rank.Setting != "" || !reflect.DeepEqual(block.Rank.Order, []string{}) {
						t.Errorf("rank = %+v before any decision, want no setting or time and an empty order", block.Rank)
					}
				} else if d := tc.state.Decision; block.Rank.Setting != d.Setting || block.Rank.ReadAt == nil || !block.Rank.ReadAt.Equal(d.ReadAt) || !slices.Equal(block.Rank.Order, []string{second, first}) {
					t.Errorf("rank = %+v, want the stored decision, whether current or stale", block.Rank)
				}
				wantUnread := tc.state.Unread
				if !current && wantUnread == nil {
					wantUnread = &record.RankUnread{Reason: facts.RankReason, Since: tc.since}
				}
				if !reflect.DeepEqual(block.Rank.Unread, wantUnread) {
					t.Errorf("rank unread = %v, want %v", block.Rank.Unread, wantUnread)
				}
			})
		})
	}
}
