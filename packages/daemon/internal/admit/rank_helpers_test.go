package admit

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/testrank"
)

// applyRankedFact gives a committed fact the same separate reads as the daemon's reader.
func applyRankedFact(t testing.TB, ctx context.Context, pool store.TxPool, source, id string, fact intake.Fact, handlers ...intake.Handler) (intake.Result, error) {
	t.Helper()
	result, err := intake.ApplyFact(ctx, pool, source, id, fact, handlers...)
	if err == nil && !store.CommitScoped(ctx) {
		for _, h := range handlers {
			if a, ok := h.(*Admission); ok {
				drainRank(t, pool, a)
			}
		}
	}
	return result, err
}

func drainRank(t testing.TB, pool store.TxPool, a *Admission) {
	t.Helper()
	for {
		ask, ok := a.TakeRankAsk()
		if !ok {
			return
		}
		answer := buildTestRank(t, pool, a, ask, record.PriorityFirst)
		applyTestRank(t, pool, a, intake.RankDecisionRead{Ask: ask, Answer: &answer})
		if taken, _ := a.RankDecision(); taken != ask.ID {
			t.Fatalf("fixture's decision for %+v was discarded: %+v", ask, readTestRank(t, pool, a).Unread)
		}
	}
}

func readTestRank(t testing.TB, pool store.TxPool, a *Admission) record.RankState {
	t.Helper()
	state, err := store.ReadOnly(context.Background(), pool, "read rank state", func(ctx context.Context, tx pgx.Tx) (record.RankState, error) {
		return a.store.RankState(ctx, tx, a.project)
	})
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// A restarted fixture can take the same ask ID and reuse the old Admission's address.
// Use a process-wide sequence so those facts have distinct delivery IDs.
var rankFixtureDelivery atomic.Uint64

func applyTestRank(t testing.TB, pool store.TxPool, a *Admission, fact intake.RankDecisionRead) {
	t.Helper()
	id := fmt.Sprintf("%s:%d", a.project, rankFixtureDelivery.Add(1))
	if _, err := intake.ApplyFact(context.Background(), pool, "test-rank", id, fact, a); err != nil {
		t.Fatalf("apply the rank decision: %v", err)
	}
}

// seedFixtureRank gives a test of one particular pass a decision from before that pass.
// It avoids running the separate read's pass and measuring that pass's unrelated repairs.
func seedFixtureRank(t testing.TB, pool store.TxPool, a *Admission) {
	t.Helper()
	ctx := context.Background()
	var ask intake.RankAsk
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		judged, err := a.finalJudgement(ctx, tx)
		if err != nil {
			return err
		}
		ask = rankAskOf(a.project, judged)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	answer := buildTestRank(t, pool, a, ask, record.PriorityFirst)
	if err := store.Transact(ctx, pool, func(ctx context.Context, tx pgx.Tx) error {
		return a.store.PutRankState(ctx, tx, a.project, record.RankState{Decision: &answer})
	}); err != nil {
		t.Fatal(err)
	}
}

func buildTestRank(t testing.TB, pool store.TxPool, a *Admission, ask intake.RankAsk, setting record.RankSetting) record.RankDecision {
	t.Helper()
	answer, err := store.ReadOnly(context.Background(), pool, "build fixture's rank decision", func(ctx context.Context, tx pgx.Tx) (record.RankDecision, error) {
		readAt := a.now()
		byKey := make(map[string]testrank.Issue, len(ask.Returned)+len(ask.Starting)+len(ask.Holding))
		for _, keys := range [][]string{ask.Returned, ask.Starting, ask.Holding} {
			for _, key := range keys {
				if _, known := byKey[key]; known {
					continue
				}
				i, err := a.store.Issue(ctx, tx, key)
				if err != nil {
					return record.RankDecision{}, err
				}
				if i == nil {
					return record.RankDecision{}, fmt.Errorf("no issue %s for the ask", key)
				}
				byKey[key] = testrank.Issue{Rank: i.Rank, Priority: i.AdmissionPriority(), Seq: i.LastDispatchSeq}
			}
		}
		return *testrank.Decision(ask, setting, readAt, func(key string) testrank.Issue { return byKey[key] }), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return answer
}
