package store

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/testwait"
)

// proofFixture is a migrated database of the test's own, the replay store on it, and the
// database's clock read once (databaseNow), so each expiry a row dates, and each instant it names
// for the store to judge at (judgeAt), is dated on that clock rather than this process's.
func proofFixture(t *testing.T) (*DPoPProofs, time.Time) {
	t.Helper()
	database := openMigratedTestStore(t, latestVersion)
	return NewDPoPProofs(database.Pool), databaseNow(t, database.Pool)
}

// windowProofURI is the target URI of the record a window row on the database's clock stages
// (recordEndingAfter) and presents or sweeps.
const windowProofURI = "https://dispatch.test/window"

// recordEndingAfter stages the record of jti against windowProofURI, over any record of that key,
// so it ends span past the database's clock as the staging statement reads it (clock_timestamp()),
// and answers that end as the database holds it: the stage of a window row on the database's clock
// (judgedAroundTheCall).
func recordEndingAfter(t *testing.T, proofs *DPoPProofs, jti string, span time.Duration) time.Time {
	t.Helper()
	var end time.Time
	if err := proofs.pool.QueryRow(context.Background(), `insert into dpop_proofs (jti, htu, expires_at)
		values ($1, $2, clock_timestamp() + make_interval(secs => $3))
		on conflict (jti, htu) do update set expires_at = excluded.expires_at
		returning expires_at`, jti, windowProofURI, span.Seconds()).Scan(&end); err != nil {
		t.Fatalf("stage the record of %s ending %s past the database's clock: %v", jti, span, err)
	}
	return end
}

// The first presentation of a proof is not a replay and the second is, and a proof reusing a
// 'jti' against another target URI is neither: RFC 9449 Section 4.2 requires a 'jti' to be unique
// only in the context of the target URI, so keying on it alone would refuse a conforming client.
// The store judges at the instants the row names (judgeAt): the record of a proof expiring at exp
// stands until exp and jtiRetentionMargin more, so the replay 1 s before that is refused and the
// same presentation 1 s after it is not.
func TestADPoPProofIsUsedOncePerTargetURI(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	proofs, now := proofFixture(t)
	proofs.judgeAt = &now
	exp := now.Add(time.Minute)
	inside, outside := exp.Add(jtiRetentionMargin-time.Second), exp.Add(jtiRetentionMargin+time.Second)

	used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-1", "jkt", "", "GET", "https://dispatch.test/a", exp)
	if err != nil || used {
		t.Fatalf("the first presentation: used = %v, err = %v; want not used", used, err)
	}
	proofs.judgeAt = &inside
	used, err = proofs.CheckAndSetDPoPProofUsed(ctx, "jti-1", "jkt", "", "GET", "https://dispatch.test/a", exp)
	if err != nil || !used {
		t.Fatalf("the replay: used = %v, err = %v; want used", used, err)
	}
	used, err = proofs.CheckAndSetDPoPProofUsed(ctx, "jti-1", "jkt", "", "GET", "https://dispatch.test/b", exp)
	if err != nil || used {
		t.Fatalf("the same jti against another target URI: used = %v, err = %v; want not used", used, err)
	}
	proofs.judgeAt = &outside
	used, err = proofs.CheckAndSetDPoPProofUsed(ctx, "jti-1", "jkt", "", "GET", "https://dispatch.test/a", exp)
	if err != nil || used {
		t.Fatalf("the presentation 1 s after its record ended: used = %v, err = %v; want not used", used, err)
	}
}

// Two requests presenting one proof at the same moment cannot both see it unused: the check and
// the store are one statement, so exactly one of them is told it is a replay. The store judges
// them 1 s before the record the first one writes ends (judgeAt), at exp and jtiRetentionMargin
// more, as a checker whose clock ran nearly the margin behind the database's would present them;
// and 1 s after that record ends, exactly one of a later proof's presentations at once takes it
// over.
func TestTwoPresentationsOfOneProofAtOnceLeaveExactlyOneUnused(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	proofs, now := proofFixture(t)
	exp := now.Add(time.Minute)
	inside, outside := exp.Add(jtiRetentionMargin-time.Second), exp.Add(jtiRetentionMargin+time.Second)

	const presentations = 8
	// presentAtOnce presents the proof expiring at expiry presentations times at once and answers
	// how many of them saw it unused.
	presentAtOnce := func(expiry time.Time) int {
		t.Helper()
		outcomes := make([]bool, presentations)
		failures := make([]error, presentations)
		var start sync.WaitGroup
		var done sync.WaitGroup
		start.Add(1)
		for i := range presentations {
			done.Add(1)
			go func() {
				defer done.Done()
				start.Wait()
				outcomes[i], failures[i] = proofs.CheckAndSetDPoPProofUsed(ctx, "jti-at-once", "jkt", "", "GET", "https://dispatch.test/a", expiry)
			}()
		}
		start.Done()
		testwait.Returns(t, fmt.Sprintf("the %d presentations of one proof to be answered", presentations), done.Wait)

		unused := 0
		for i, err := range failures {
			if err != nil {
				t.Fatalf("presentation %d: %v", i, err)
			}
			if !outcomes[i] {
				unused++
			}
		}
		return unused
	}

	proofs.judgeAt = &inside
	if unused := presentAtOnce(exp); unused != 1 {
		t.Fatalf("%d of %d presentations saw the proof unused, want exactly 1", unused, presentations)
	}
	proofs.judgeAt = &outside
	if unused := presentAtOnce(outside.Add(time.Minute)); unused != 1 {
		t.Fatalf("%d of %d presentations of a later proof 1 s after the record ended saw it unused, want exactly 1 to take it over", unused, presentations)
	}
}

// A record whose proof can no longer be presented is taken over by the next proof of the same
// key, so a 'jti' a client reuses long after its proof expired is not refused as a replay. On the
// database's clock (judgeAt nil, as every deployment runs) a record past its end by a margin is
// taken over. At the instants the row names (judgeAt), the record of the fresh proof that took it
// over, which stands until fresh and jtiRetentionMargin more, refuses a later proof of its key 1 s
// before that and is taken over by it 1 s after. On the database's clock again, judged around
// each call (judgedAroundTheCall), a record of a key of its own, staged afresh to end a span past
// that clock, refuses a later proof of its key where the clock read just after the call is still
// before that end, and is taken over by it where the clock read just before the call is at or
// past it.
//
// Control: the check-and-set judging its record's end at now() + interval '1 minute', or '1 hour',
// and the row around the call fails naming the later proof not used where the bracket ends before
// the record does; at now() - interval '1 minute', it fails naming the proof used where the
// bracket begins at the record's end or past it.
func TestAnExpiredRecordIsTakenOver(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	proofs, now := proofFixture(t)

	// Past by more than jtiRetentionMargin, which the record's own expiry adds.
	expired := now.Add(-2 * jtiRetentionMargin)
	if used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-expired", "jkt", "", "GET", "https://dispatch.test/a", expired); err != nil || used {
		t.Fatalf("the expired proof's own presentation: used = %v, err = %v", used, err)
	}
	fresh := now.Add(time.Minute)
	used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-expired", "jkt", "", "GET", "https://dispatch.test/a", fresh)
	if err != nil || used {
		t.Fatalf("a fresh proof of an expired record's key: used = %v, err = %v; want not used", used, err)
	}

	inside, outside := fresh.Add(jtiRetentionMargin-time.Second), fresh.Add(jtiRetentionMargin+time.Second)
	later := outside.Add(time.Minute)
	proofs.judgeAt = &inside
	if used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-expired", "jkt", "", "GET", "https://dispatch.test/a", later); err != nil || !used {
		t.Fatalf("a later proof of the key 1 s before the fresh proof's record ends: used = %v, err = %v; want used", used, err)
	}
	proofs.judgeAt = &outside
	if used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-expired", "jkt", "", "GET", "https://dispatch.test/a", later); err != nil || used {
		t.Fatalf("a later proof of the key 1 s after the fresh proof's record ended: used = %v, err = %v; want not used", used, err)
	}

	proofs.judgeAt = nil
	judgedAroundTheCall(t, proofs.pool, "CheckAndSetDPoPProofUsed on the database's clock", func(span time.Duration) time.Time {
		return recordEndingAfter(t, proofs, "jti-window", span)
	}, func() string {
		used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-window", "jkt", "", "GET", windowProofURI, later)
		if err != nil {
			t.Fatalf("a later proof of the staged record's key: %v", err)
		}
		if used {
			return "used"
		}
		return "not used"
	}, "used", "not used")
}

// The sweep deletes what can no longer be presented and keeps what can, so the table holds the
// last few minutes of proofs rather than every proof ever presented. At an instant the row names
// (judgeAt), 1 s after two records end, it deletes them and keeps a third that ends 1 s later; 1 s
// after that one ends, it deletes it too. On the database's clock (judgeAt nil, as every deployment
// runs) it deletes records a margin past their end; and judged around each call
// (judgedAroundTheCall), with the table emptied and one record staged afresh to end a span past
// that clock, it keeps the record where the clock read just after the call is still before that
// end, and deletes it where the clock read just before the call is at or past it.
//
// Control: the sweep judging at now() + interval '1 minute', or '1 hour', and the row around the
// call fails naming the record deleted where the bracket ends before the record does; at now() -
// interval '1 minute', it fails naming the record kept where the bracket begins at the record's
// end or past it.
func TestSweepDeletesOnlyTheRecordsThatCanNoLongerBePresented(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	proofs, now := proofFixture(t)
	proofs.judgeAt = &now
	gone := now.Add(time.Minute)
	live := gone.Add(2 * time.Second)

	for _, jti := range []string{"jti-gone-1", "jti-gone-2"} {
		if _, err := proofs.CheckAndSetDPoPProofUsed(ctx, jti, "jkt", "", "GET", "https://dispatch.test/a", gone); err != nil {
			t.Fatalf("record %s: %v", jti, err)
		}
	}
	if _, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-live", "jkt", "", "GET", "https://dispatch.test/a", live); err != nil {
		t.Fatalf("record the live proof: %v", err)
	}

	// 1 s after the two records end, 1 s before the live one does.
	sweptAt := gone.Add(jtiRetentionMargin + time.Second)
	proofs.judgeAt = &sweptAt
	deleted, err := proofs.Sweep(ctx)
	if err != nil {
		t.Fatalf("Sweep: %v", err)
	}
	if deleted != 2 {
		t.Fatalf("Sweep deleted %d records, want the 2 that had expired", deleted)
	}
	if used, err := proofs.CheckAndSetDPoPProofUsed(ctx, "jti-live", "jkt", "", "GET", "https://dispatch.test/a", live); err != nil || !used {
		t.Fatalf("after the sweep the live record: used = %v, err = %v; want used", used, err)
	}
	liveEnded := live.Add(jtiRetentionMargin + time.Second)
	proofs.judgeAt = &liveEnded
	if deleted, err := proofs.Sweep(ctx); err != nil || deleted != 1 {
		t.Fatalf("Sweep 1 s after the live record ended deleted %d records, %v; want that 1", deleted, err)
	}

	proofs.judgeAt = nil
	for _, jti := range []string{"jti-aged-1", "jti-aged-2"} {
		if _, err := proofs.CheckAndSetDPoPProofUsed(ctx, jti, "jkt", "", "GET", "https://dispatch.test/a", now.Add(-2*jtiRetentionMargin)); err != nil {
			t.Fatalf("record %s: %v", jti, err)
		}
	}
	if deleted, err := proofs.Sweep(ctx); err != nil || deleted != 2 {
		t.Fatalf("Sweep on the database's clock deleted %d records, %v; want the 2 a margin past their end", deleted, err)
	}
	judgedAroundTheCall(t, proofs.pool, "Sweep on the database's clock", func(span time.Duration) time.Time {
		if _, err := proofs.pool.Exec(ctx, `delete from dpop_proofs`); err != nil {
			t.Fatalf("empty the table before staging a record: %v", err)
		}
		return recordEndingAfter(t, proofs, "jti-window", span)
	}, func() string {
		deleted, err := proofs.Sweep(ctx)
		if err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		switch deleted {
		case 0:
			return "kept the record"
		case 1:
			return "deleted the record"
		}
		return fmt.Sprintf("deleted %d records of a table holding one", deleted)
	}, "kept the record", "deleted the record")
}
