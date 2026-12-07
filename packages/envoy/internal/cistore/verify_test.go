package cistore

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// verifyHead is the head every test below writes (record_runs_test.go's) as the verify calls name
// it, and verifyRecordKey its record's key.
var (
	verifyHead      = contracts.CIHead{Owner: recordRunsOwner, Repo: recordRunsRepo, Number: recordRunsNumber, SHA: recordRunsSHA}
	verifyRecordKey = Key(recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA)
)

// verifyFake is the fake clock a verifying row's stores stamp on (stampsOn), standing until the
// row moves it. Each pass of the row runs at a moment of it, so a claim's window (claimLive), a
// request's timeout (verifyTimeout, at its production value) and a record's debounce are judged on
// moments the row sets, never the wall clock's, and a row that needs one of them past moves the
// fake past it rather than shortening it. The stores' waits run on the real clock (stampsOn), where
// each bounds a call answered at once in a correct run, and the budget of a write that lost a
// compare-and-swap is read on the fake, which stands through the call.
func verifyFake() *clocktest.Fake {
	return clocktest.New(time.Date(2026, 11, 22, 1, 0, 0, 0, time.UTC))
}

// openVerifyingStore is openStore with ENVOY_CI_VERIFY on, stamping on fake (stampsOn).
func openVerifyingStore(t *testing.T, conn *natsgo.Conn, fake *clocktest.Fake) *Store {
	t.Helper()
	return openVerifyingStoreWithTTL(t, conn, fake, time.Hour)
}

// openVerifyingStoreWithTTL is openVerifyingStore with the bucket's expiry ttl.
func openVerifyingStoreWithTTL(t *testing.T, conn *natsgo.Conn, fake *clocktest.Fake, ttl time.Duration) *Store {
	t.Helper()
	return openStore(t, conn, WithTTL(ttl), WithVerify(true), WithClock(stampsOn(fake)))
}

// newVerifyWatch is a process's watch of the verify requests (NewVerifyWatch) for a test, which the
// test's end ends, within the shared wait's bound (testwait.Context): its context is made first, so
// its cancel runs after the End.
func newVerifyWatch(t *testing.T) *VerifyWatch {
	t.Helper()
	requests := NewVerifyWatch(logging.New("writer"))
	ended := testwait.Context(t)
	t.Cleanup(func() { requests.End(ended) })
	return requests
}

// writeVerifyRequest writes a verify request of the head sha through s, as the listener's summary
// loop does (Store.requestVerify), and answers the state it names.
func writeVerifyRequest(t *testing.T, s *Store, sha string) State {
	t.Helper()
	st := State{Owner: "verify", Repo: "requests", Number: "1", SHA: sha}
	if _, err := s.requestVerify(t.Context(), st.head(), 1); err != nil {
		t.Fatalf("write a verify request: %v", err)
	}
	return st
}

// dispatchWriter is a writer of the bucket as Dispatch's CI reconcile binds one: a store of its
// own, with no cache, and a watch of the verify requests of its own (VerifyWatch), which the test's
// end ends. Its legacy JetStream context waits as long as testnats.MaxWait says, not nats.go's five
// seconds, so a KV call of the writer's that takes no context (a write's read and
// compare-and-swap, DoneVerifying's delete) is answered late on a loaded machine rather than
// failed. Its store's waits run on the real clock, where each bounds a call answered at once in a
// correct run; a row whose answer loses a compare-and-swap puts the writer's store on a fake it
// moves through each backoff the write arms (onBackoffFake, drive). opts are OpenWriter's, a clock
// of the row's own among them (WithWriterClock).
func dispatchWriter(t *testing.T, conn *natsgo.Conn, opts ...WriterOption) *Writer {
	t.Helper()
	js, err := conn.JetStream(testnats.MaxWait(t))
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	writer, err := OpenWriter(conn, js, logging.New("writer"), newVerifyWatch(t), opts...)
	if err != nil {
		t.Fatalf("open a writer: %v", err)
	}
	return writer
}

// readyHead records one finished check of recordRunsHead through s and waits until every store
// given holds it in its cache, so a summary pass of any of them finds the head ready.
func readyHead(t *testing.T, s *Store, caches ...*Store) {
	t.Helper()
	if err := s.Record(context.Background(), recordRunsCheck("ci-ok", 1, "completed", "success", "2026-11-22T00:05:00Z")); err != nil {
		t.Fatalf("record: %v", err)
	}
	for _, cache := range append([]*Store{s}, caches...) {
		waitCacheChecks(t, cache, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 1)
	}
}

// waiting is the verify wait z holds for recordRunsHead, and whether it holds one.
func waiting(z *summarizer) (verifyWait, bool) {
	z.mu.Lock()
	defer z.mu.Unlock()
	wait, ok := z.verifying[verifyRecordKey]
	return wait, ok
}

// asked is the revision of the verify request z's wait for recordRunsHead carries, which must
// have been written.
func asked(t *testing.T, z *summarizer) uint64 {
	t.Helper()
	wait, ok := waiting(z)
	if !ok || wait.requested == 0 {
		t.Fatalf("the summary loop holds no written verify request of the head: %+v (held %v)", wait, ok)
	}
	return wait.requested
}

// storedRequest is the revision the bucket holds recordRunsHead's verify request at, read through
// the bucket's jetstream handle, whose Get takes the test's deadline as its context; a bucket that
// holds no such request fails t.
func storedRequest(t *testing.T, s *Store) uint64 {
	t.Helper()
	entry, err := s.watcher.KV().WatchHandle().Get(testnats.Context(t), verifyKeyPrefix+"."+verifyRecordKey)
	if err != nil {
		t.Fatalf("read the head's verify request: %v", err)
	}
	return entry.Revision()
}

// answer writes revision as the head's VerifiedRev through writer, as the reconcile does once it
// has read the head, in the stream the bucket is held in now, and waits until each store's cache
// holds the answer.
func answer(t *testing.T, writer *Writer, revision uint64, caches ...*Store) {
	t.Helper()
	if _, err := writer.MarkVerified(context.Background(), verifyHead, revision, streamOf(t, writer)); err != nil {
		t.Fatalf("mark verified at %d: %v", revision, err)
	}
	waitHeadCached(t, func(st State) bool { return st.VerifiedRev >= revision }, caches...)
}

// streamOf is the identity of the stream the bucket writer writes is held in now, read under the
// test's context (testnats.Context). The read is the product's own (bus.KeyValue.ReadStreamState),
// which also ends at the bus's RequestTimeout, a bound of the product that no test sets.
func streamOf(t *testing.T, writer *Writer) int64 {
	t.Helper()
	stream, err := streamIdentity(testnats.Context(t), writer.store.kv())
	if err != nil {
		t.Fatalf("read the bucket's stream: %v", err)
	}
	return stream
}

// waitHeadCached waits until each store's cached record of recordRunsHead is one done holds of.
// The give-up names the record the cache held last, or the zero State when it held none.
func waitHeadCached(t *testing.T, done func(State) bool, caches ...*Store) {
	t.Helper()
	for _, cache := range caches {
		testwait.Until(t, "the store's cache to hold the record of the head wanted", func() (State, bool) {
			st, ok := cache.cachedState(verifyRecordKey)
			return st, ok && done(st)
		})
	}
}

// A verify read that began before the request -- the reconcile read the request's key at a
// revision below the listener's request -- authorizes nothing, though the record is unchanged. An
// answer at the request's own revision publishes.
//
// This row and the rows below run their stores on a fake (verifyFake, stampsOn) and each pass
// at a moment of it, which the store stamps its claims and records at: the loop looks at an
// unanswered request again at verifyTimeout (two minutes) and a claim authorizes nothing in its
// last claimMargin, three and a half minutes after it was taken, so a row reaches either only by
// moving the fake past it.
func TestAVerifyReadThatBeganBeforeTheRequestAuthorizesNothing(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	now := fake.Now().UnixMilli()

	z.pass(pub, logging.New("test"), now)
	requested := asked(t, z)
	if pub.count() != 0 {
		t.Fatalf("published %d settlements before any answer", pub.count())
	}

	answer(t, writer, requested-1, s)
	z.pass(pub, logging.New("test"), now)
	if pub.count() != 0 {
		t.Fatalf("an answer read at revision %d, before the request at %d, published %d settlements", requested-1, requested, pub.count())
	}

	answer(t, writer, requested, s)
	z.pass(pub, logging.New("test"), now)
	if pub.count() != 1 {
		t.Fatalf("an answer at the request's revision published %d settlements, want 1", pub.count())
	}
}

// The reconcile read the claim's request at its revision; its answer's compare-and-swap then lost
// to the listener's claim refresh at the request's timeout. Another listener, or an older deployed
// writer, then rewrites the request under the same claim generation before the answer retries.
// The local wait keeps its original request, and the retry must keep the revision the reconcile
// read, not the newer revision now stored in the bucket. That original answer still publishes
// under the unchanged live claim. The answer's retry backs off and reads its budget on a fake the
// row moves to each backoff the write arms (onBackoffFake, drive), so it is within the budget on
// that fake however long the writes in between take.
func TestARetriedAnswerKeepsTheRevisionItReadFirst(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	writerClock, steps, start := onBackoffFake(writer.store)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
	read := asked(t, z)

	var once sync.Once
	attempts := 0
	// The hook runs inside MarkVerified on drive's goroutine, where a call of t that ends the test
	// would leave drive waiting until the binary's deadline, so it records each failure here for
	// the test to read once drive returns.
	var dropped bool
	var rewritten error
	writer.store.casHook = func(string) {
		attempts++
		once.Do(func() {
			// The listener refreshes its claim without rewriting its request, making the answer's
			// first compare-and-swap lose. A different writer then rewrites the request before the
			// answer retries, but the listener's wait still needs only its original revision.
			fake.Advance(verifyTimeout)
			z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
			wait, held := waiting(z)
			if !held {
				dropped = true
				return
			}
			_, rewritten = s.requestVerify(t.Context(), verifyHead, wait.generation)
		})
	}
	stream := streamOf(t, writer)
	var marked error
	drive(t, writerClock, steps, start, func() {
		_, marked = writer.MarkVerified(context.Background(), verifyHead, read, stream)
	})
	if dropped {
		t.Fatal("the claim refresh dropped the verify wait")
	}
	if rewritten != nil {
		t.Fatalf("rewrite the request under the same claim: %v", rewritten)
	}
	if marked != nil {
		t.Fatalf("mark verified: %v", marked)
	}
	writer.store.casHook = nil
	if attempts < 2 {
		t.Fatalf("the answer was written in %d attempts; the test needs its first to lose", attempts)
	}
	if again, stored := asked(t, z), storedRequest(t, s); again != read || stored <= read {
		t.Fatalf("after the interleaved rewrite the listener waits at %d and the bucket's request is at %d, want the original wait at %d and a newer stored request", again, stored, read)
	}
	st, _ := recordRunsStored(t, s)
	if st.VerifiedRev != read {
		t.Fatalf("the retried answer wrote VerifiedRev %d, want the revision read, %d", st.VerifiedRev, read)
	}

	// The pass below runs at the request's timeout, where its claim was refreshed.
	later := fake.Now().UnixMilli()
	waitHeadCached(t, func(st State) bool { return st.VerifiedRev == read && st.Claim != nil }, s)
	z.pass(pub, logging.New("test"), later)
	if pub.count() != 1 {
		t.Fatalf("the retried answer, at the claim's request %d, published %d settlements after the request's timeout, want 1", read, pub.count())
	}
}

// Dispatch answers the claim's one verify request only after three verifyTimeouts, as it does when
// its reads of heads are slow, and the summary loop, which looked at the unanswered request at each
// of them, wrote no request in between: its wait and the bucket keep the request's revision. The
// answer lands within the same claim, on the record the claim was taken on, and settles the head,
// whose newest run is the merge window's own `merge-window` check run, whether that run succeeded
// or failed: the settlement names both runs, each with GitHub's conclusion of it. The loop neither
// settles nor claims a head with a run still in progress when the same late answer lands, and asks
// Dispatch nothing about it.
func TestALateAnswerToTheClaimsFirstRequestSettlesAHeadWhoseNewestRunIsTheMergeWindow(t *testing.T) {
	for _, tc := range []struct {
		name        string
		mergeWindow string // merge-window's conclusion
		inProgress  bool   // a run still in progress is recorded before the late answer lands
		want        int
		failed      []string
	}{
		{"merge-window succeeded", "success", false, 1, nil},
		{"merge-window failed", "failure", false, 1, []string{"merge-window"}},
		{"a run still in progress", "success", true, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			fake := verifyFake()
			s := openVerifyingStore(t, conn, fake)
			writer := dispatchWriter(t, conn)
			mergeWindow := recordRunsCheck("merge-window", 2, "completed", tc.mergeWindow, "2026-11-22T00:06:00Z")
			mergeWindow.AppID = "5341305"
			for _, run := range []contracts.CIObservation{
				recordRunsCheck("changes", 1, "completed", "success", "2026-11-22T00:05:00Z"),
				mergeWindow,
			} {
				if err := s.Record(context.Background(), run); err != nil {
					t.Fatalf("record %s: %v", run.CheckName, err)
				}
			}
			waitCacheChecks(t, s, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 2)
			z, pub := testSummarizer(s, 0), &recPub{}

			z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
			first := asked(t, z)
			if pub.count() != 0 {
				t.Fatalf("published %d settlements before any answer", pub.count())
			}

			for timeouts := 1; timeouts <= 3; timeouts++ {
				fake.Advance(verifyTimeout)
				z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
				// A request written again fails the row, which goes on to show what the late answer
				// then publishes.
				if again, stored := asked(t, z), storedRequest(t, s); again != first || stored != first {
					t.Errorf("%v after the claim's request, the loop's request is at %d and the bucket's at %d, want the one request at %d",
						time.Duration(timeouts)*verifyTimeout, again, stored, first)
				}
				if pub.count() != 0 {
					t.Fatalf("published %d settlements at verifyTimeout %d, before any answer", pub.count(), timeouts)
				}
			}

			if tc.inProgress {
				if err := s.Record(context.Background(), recordRunsCheck("lint", 3, "in_progress", "", "2026-11-22T00:07:00Z")); err != nil {
					t.Fatalf("record lint: %v", err)
				}
				waitCacheChecks(t, s, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 3)
			}
			answer(t, writer, first, s)
			z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
			if pub.count() != tc.want {
				t.Fatalf("%s: Dispatch's answer to the claim's one request, at %d, landing three verifyTimeouts after it, published %d settlements, want %d",
					tc.name, first, pub.count(), tc.want)
			}
			if tc.inProgress {
				// The record holds a run in progress, so the loop claims nothing and asks Dispatch
				// nothing. A loop that would settle it reclaims the old claim at the pass above, a
				// write that moves the record's generation under its own claim of it, so the loop
				// passes again once the store's cache holds the record as the bucket does now. A
				// verify wait it then holds for the head is a claim it took: its request is answered
				// as Dispatch would, and the loop passes again, so the failure also says whether that
				// claim would publish.
				_, revision := recordRunsStored(t, s)
				testwait.Until(t, "the store's cache to hold the record of the head as the bucket does", func() (cachedRecord, bool) {
					row, ok := s.cached(verifyRecordKey)
					return row, ok && row.Revision >= revision
				})
				z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
				if wait, held := waiting(z); held {
					if wait.requested != 0 {
						answer(t, writer, wait.requested, s)
					}
					z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
					t.Fatalf("%s: the loop claimed a head with a run in progress and holds a verify wait of claim generation %d at request %d; answered as Dispatch would, it published %d settlements, want no claim and no settlement",
						tc.name, wait.generation, wait.requested, pub.count())
				}
			}
			if tc.want == 0 {
				return
			}

			var sum Summary
			if err := json.Unmarshal([]byte(pub.last().Payload), &sum); err != nil {
				t.Fatalf("decode the settlement: %v", err)
			}
			wantRuns := []CheckRunRef{{Name: "changes", ID: 1, Conclusion: "success"}, {Name: "merge-window", ID: 2, Conclusion: tc.mergeWindow}}
			if !slices.Equal(sum.CheckRuns, wantRuns) {
				t.Fatalf("the settlement names the check runs %+v, want %+v", sum.CheckRuns, wantRuns)
			}
			if sum.Failed.Count != len(tc.failed) || !slices.Equal(sum.Failed.Checks, tc.failed) {
				t.Fatalf("the settlement's failed group is %+v, want %v", sum.Failed, tc.failed)
			}
		})
	}
}

// The reconcile deletes a request it answered only where the key still holds it at the revision it
// answered: a newer request written while it read GitHub stays for its next read.
func TestDoneVerifyingLeavesANewerRequest(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	s := openVerifyingStore(t, conn, verifyFake())
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	st, _ := recordRunsStored(t, s)
	answered, err := s.requestVerify(context.Background(), st.head(), st.Generation)
	if err != nil {
		t.Fatalf("write the request: %v", err)
	}
	newer, err := s.requestVerify(context.Background(), st.head(), st.Generation)
	if err != nil {
		t.Fatalf("write the newer request: %v", err)
	}

	if err := writer.DoneVerifying(context.Background(), verifyHead, answered); err != nil {
		t.Fatalf("done verifying the answered request: %v", err)
	}
	requests, err := writer.VerifyRequests(context.Background())
	if err != nil {
		t.Fatalf("list the requests: %v", err)
	}
	if len(requests) != 1 || requests[0].Revision != newer || requests[0].Head != verifyHead {
		t.Fatalf("the requests after the answered one's delete are %+v, want the newer one at %d", requests, newer)
	}

	if err := writer.DoneVerifying(context.Background(), verifyHead, newer); err != nil {
		t.Fatalf("done verifying the newer request: %v", err)
	}
	if requests, err = writer.VerifyRequests(context.Background()); err != nil || len(requests) != 0 {
		t.Fatalf("the requests after both were answered are %+v (%v), want none", requests, err)
	}
}

// An answer that arrives for a claim another replica has reclaimed publishes nothing: neither from
// its former holder, listener A, whose wait then finds the record carrying B's claim of the same
// snapshot under a later generation, nor from the episode B's claim starts, whose request the old
// answer does not reach. Nor does that episode publish when B looks at its unanswered request again
// a verifyTimeout on, where it writes no request again: the old answer is still below the claim's
// one request. An answer to that request publishes, from B alone. Both listeners stamp on one fake.
func TestAnAnswerForAReclaimedClaimPublishesNothing(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	a, b := openVerifyingStore(t, conn, fake), openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, a, b)
	za, pubA := testSummarizer(a, 0), &recPub{}
	zb, pubB := testSummarizer(b, 0), &recPub{}
	now := fake.Now()
	za.pass(pubA, logging.New("a"), now.UnixMilli())
	old := asked(t, za)
	claimed, _ := recordRunsStored(t, a)

	// B reclaims A's claim, as a replica does once it judges the claim stale, and claims the head
	// anew at its next pass, under the snapshot A claimed.
	if reclaimed, err := b.ReclaimSettlement(verifyRecordKey, claimed.Claim.Generation, now.Add(time.Hour).UnixMilli()); err != nil || !reclaimed {
		t.Fatalf("reclaim the claim = %v, %v; want reclaimed", reclaimed, err)
	}
	waitHeadCached(t, func(st State) bool { return st.Claim == nil }, b)
	zb.pass(pubB, logging.New("b"), now.UnixMilli())
	renewed := asked(t, zb)
	if renewed <= old {
		t.Fatalf("the record's next claim asked at %d, not past the old request at %d", renewed, old)
	}
	if st, _ := recordRunsStored(t, b); st.Claim == nil || st.Claim.Generation == claimed.Claim.Generation || st.Claim.Hash != claimed.Claim.Hash {
		t.Fatalf("the record holds claim %+v, want B's claim of snapshot %s past generation %d", st.Claim, claimed.Claim.Hash, claimed.Claim.Generation)
	}

	answer(t, writer, old, a, b)
	za.pass(pubA, logging.New("a"), now.UnixMilli())
	zb.pass(pubB, logging.New("b"), now.UnixMilli())
	if pubA.count() != 0 || pubB.count() != 0 {
		t.Fatalf("the answer for the reclaimed claim's request %d published %d settlements from A and %d from B", old, pubA.count(), pubB.count())
	}

	// B's request goes unanswered for its timeout: B looks at its wait again, with the record still
	// holding the old claim's answer, and writes no request again.
	fake.Advance(verifyTimeout)
	za.pass(pubA, logging.New("a"), fake.Now().UnixMilli())
	zb.pass(pubB, logging.New("b"), fake.Now().UnixMilli())
	if pubA.count() != 0 || pubB.count() != 0 {
		t.Fatalf("the answer for the reclaimed claim's request %d published %d settlements from A and %d from B at the timeout of B's request %d", old, pubA.count(), pubB.count(), renewed)
	}
	if again, stored := asked(t, zb), storedRequest(t, b); again != renewed || stored != renewed {
		t.Fatalf("at its timeout B's request is at %d and the bucket's at %d, want the claim's one request at %d", again, stored, renewed)
	}

	answer(t, writer, renewed, a, b)
	za.pass(pubA, logging.New("a"), fake.Now().UnixMilli())
	zb.pass(pubB, logging.New("b"), fake.Now().UnixMilli())
	if pubA.count() != 0 || pubB.count() != 1 {
		t.Fatalf("an answer to the new claim's request, at %d, published %d settlements from A and %d from B after its timeout, want B's alone, once", renewed, pubA.count(), pubB.count())
	}
}

// Two listeners ask for one head: listener A claims and asks; A's claim outlives its window, so B
// reclaims the head, claims it and asks. One read, at B's newer request, serves both requests, and
// only B, whose claim the record carries, publishes. Both listeners stamp on one fake, which the
// row moves past A's claim window before B's passes.
func TestTwoListenersShareOneReadAndOnlyTheClaimHolderPublishes(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	a, b := openVerifyingStore(t, conn, fake), openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, a, b)
	za, pubA := testSummarizer(a, 0), &recPub{}
	zb, pubB := testSummarizer(b, 0), &recPub{}

	za.pass(pubA, logging.New("a"), fake.Now().UnixMilli())
	requestA := asked(t, za)
	waitHeadCached(t, func(st State) bool { return st.Claim != nil }, b)

	// Past A's claim window, read from the moment A's store stamped the claim, B reclaims the
	// claim, and at its next pass claims the head itself, stamping its claim there.
	claimedA, _ := recordRunsStored(t, a)
	later := time.UnixMilli(claimedA.Claim.ClaimedAt).Add(verifyClaimWindow + time.Minute)
	fake.Set(later)
	zb.pass(pubB, logging.New("b"), later.UnixMilli())
	waitHeadCached(t, func(st State) bool { return st.Claim == nil }, b)
	zb.pass(pubB, logging.New("b"), later.UnixMilli())
	requestB := asked(t, zb)
	if requestB <= requestA {
		t.Fatalf("B asked at %d, not past A's request at %d", requestB, requestA)
	}

	answer(t, writer, requestB, a, b)
	za.pass(pubA, logging.New("a"), later.UnixMilli())
	zb.pass(pubB, logging.New("b"), later.UnixMilli())

	if pubA.count() != 0 || pubB.count() != 1 {
		t.Fatalf("A published %d and B %d settlements; want B alone, under its own claim, once", pubA.count(), pubB.count())
	}
}

// With verify on and no reconcile answering, nothing is published, and the loop holds its claim
// with its one request, logging a WARN at each verifyTimeout. Once Dispatch gives its read up and
// deletes the request unanswered, the episode is given up at the request's next timeout, with one
// ERROR naming the head and why, the claim let go and a backoff set. The head is not announced
// then, even when an answer to the episode's request lands, and a new observation of it starts
// another episode at once, within the backoff, whose answer publishes. The passes run a
// verifyTimeout apart on the store's fake, each where the store refreshes the claim it holds.
func TestAGivenUpEpisodeIsNotAnnouncedAndANewObservationAsksAgainAtOnce(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	logs := &logtest.Buffer{}
	logger := logging.NewWithWriter("test", logs)

	start := fake.Now()
	z.pass(pub, logger, start.UnixMilli())
	requested := asked(t, z)
	for i := 1; i <= 3; i++ {
		if i == 3 {
			// Dispatch gives its read of the head up, as for a failure no later read mends
			// (cireconcile's permanentVerifyFailure), and deletes the request at the revision it
			// read, with no answer.
			if err := writer.DoneVerifying(context.Background(), verifyHead, requested); err != nil {
				t.Fatalf("delete the request unanswered: %v", err)
			}
		}
		fake.Set(start.Add(time.Duration(i) * verifyTimeout))
		z.pass(pub, logger, fake.Now().UnixMilli())
		if pub.count() != 0 {
			t.Fatalf("published %d settlements at verifyTimeout %d with no answer", pub.count(), i)
		}
	}
	const unanswered = "checks verify request unanswered; the head is not announced until Dispatch answers"
	lines := logtest.JSONLines(t, logs.String())
	warns, errorsLogged := 0, 0
	for _, line := range lines {
		switch line["msg"] {
		case unanswered:
			warns++
			if line["level"] != "WARN" {
				t.Fatalf("the unanswered request logged at %v, want WARN: %+v", line["level"], line)
			}
		case verifyGaveUp:
			errorsLogged++
		}
	}
	giveUp, found := logtest.LineWhere(lines, func(line map[string]any) bool { return line["msg"] == verifyGaveUp })
	if warns != 2 || errorsLogged != 1 || !found || giveUp["level"] != "ERROR" || giveUp["reason"] != "Dispatch deleted the verify request unanswered" {
		t.Fatalf("the episode logged %d WARN lines and %d give-ups, want 2, one at each timeout before Dispatch deleted the request, and 1 ERROR naming that delete:\n%s", warns, errorsLogged, logs.String())
	}
	if _, ok := waiting(z); ok {
		t.Fatal("the summary loop still waits on an episode it gave up")
	}
	// The passes below run at the moment of the give-up, inside its backoff.
	then := fake.Now().UnixMilli()
	if st, _ := recordRunsStored(t, s); st.Claim != nil || st.VerifyStopped != st.Hash() || st.VerifyStops != 1 || st.VerifyRetryAt <= then {
		t.Fatalf("the record after the give-up is %+v, want no claim and the episode marked stopped, once, with its backoff ahead", st)
	}

	answer(t, writer, requested, s)
	z.pass(pub, logger, then)
	if pub.count() != 0 {
		t.Fatalf("an answer to the given-up episode's request published %d settlements", pub.count())
	}
	if wait, ok := waiting(z); ok {
		t.Fatalf("the summary loop claimed the given-up episode again and waits on request %d", wait.requested)
	}
	if st, _ := recordRunsStored(t, s); st.Claim != nil {
		t.Fatalf("the given-up episode was claimed again: %+v", st.Claim)
	}

	// A new observation of the head starts a new episode: a new claim, a new request, and its
	// answer publishes. The store stamps the observation at the fake's moment, where its passes
	// run.
	if err := s.Record(context.Background(), recordRunsCheck("lint", 2, "completed", "success", "2026-11-22T00:06:00Z")); err != nil {
		t.Fatalf("record: %v", err)
	}
	waitCacheChecks(t, s, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 2)
	observed := fake.Now().UnixMilli()
	z.pass(pub, logger, observed)
	renewed := asked(t, z)
	if renewed <= requested {
		t.Fatalf("the new episode asked at %d, not past the given-up one's request at %d", renewed, requested)
	}
	answer(t, writer, renewed, s)
	z.pass(pub, logger, observed)
	if pub.count() != 1 {
		t.Fatalf("the new episode's answer published %d settlements, want 1", pub.count())
	}
}

// A wait whose read failed before it published, with its claim still held, is kept and looked at
// again after authorizationRetry rather than at its request's timeout. Nothing is published, and
// the claim is kept, so no replica's claim is lost to it. The read is the one from the stream leader
// the settlement is built from (ClaimStillHeld), which the listener's own connection closing after
// the answer reached its cache fails.
func TestAFailedAuthorizationReadKeepsTheWaitDueWithinASecond(t *testing.T) {
	fake := verifyFake()
	s, storeConn, z, pub, _ := answeredVerifyWait(t, fake)
	storeConn.Close()
	now := fake.Now().UnixMilli()
	z.pass(pub, logging.New("test"), now)
	if pub.count() != 0 {
		t.Fatalf("published %d settlements on a read that failed", pub.count())
	}
	wait, ok := waiting(z)
	if !ok {
		t.Fatal("the summary loop dropped its wait on a read that failed")
	}
	if want := now + authorizationRetry.Milliseconds(); wait.retryAt != want || wait.dueAt() != want {
		t.Fatalf("the wait is due at %d (retry %d), want %d, a second after the failed read", wait.dueAt(), wait.retryAt, want)
	}
	if st, cached := s.cached(verifyRecordKey); !cached || st.Claim == nil {
		t.Fatalf("the claim is gone after a read that failed: %+v", st)
	}
}

// answeredVerifyWait opens a verifying store on a connection of its own, stamping on fake
// (openVerifyingStore), readies the head, claims it with a summary pass at fake's moment and answers
// its verify request, and returns the store, its connection, the summarizer, its publisher, and the
// store that wrote the answer, on a connection of its own.
func answeredVerifyWait(t *testing.T, fake *clocktest.Fake) (*Store, *natsgo.Conn, *summarizer, *recPub, *Store) {
	t.Helper()
	url := testnats.URL(t)
	writerConn := testnats.Connect(t, url)
	t.Cleanup(writerConn.Close)
	storeConn := testnats.Connect(t, url)
	t.Cleanup(storeConn.Close)
	s := openVerifyingStore(t, storeConn, fake)
	writer := dispatchWriter(t, writerConn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
	answer(t, writer, asked(t, z), s)
	return s, storeConn, z, pub, writer.store
}

// A record's VerifiedRev compares only with revisions of the stream of the bucket it was read in.
// A verify pass lists a request in the old bucket, at a revision past the requests the new bucket
// will number; the bucket is deleted and created again, the head recorded and claimed again, and
// the listener asks at a small revision. The old pass's answer is refused (MarkVerified's stream
// check). Two stamps that land anyway -- a recreate between an answer's stream read and its write
// -- are each refused at the authorization point by one guard alone: the old bucket's revision
// under the new bucket's identity by its revision past the record's own, and the new request's
// revision under the old bucket's identity by its stream. At the request's timeout the listener
// publishes nothing and writes no request again, and an answer to its request read in the new
// bucket publishes.
func TestAStampReadInABucketSinceCreatedAgainAuthorizesNothing(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	ctx := context.Background()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	for i := range 40 {
		// Another head, its run still queued, so it never becomes ready and asks for nothing:
		// its writes only move the old bucket's revisions on.
		other := recordRunsCheck("lint", uint64(i+1), "queued", "", "2026-11-22T00:05:00Z")
		other.SHA = "1111111111111111111111111111111111111111"
		if err := s.Record(ctx, other); err != nil {
			t.Fatalf("record another head: %v", err)
		}
	}
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	logger := logging.New("test")
	z.pass(pub, logger, fake.Now().UnixMilli())
	requests, err := writer.VerifyRequests(ctx)
	if err != nil || len(requests) != 1 {
		t.Fatalf("the old bucket's requests are %+v (%v), want the head's one", requests, err)
	}
	stale := requests[0]

	// The bucket is deleted through the jetstream package, whose call takes the test's deadline as
	// its context. testnats.RecreateKeyValue takes nats.go's older context, whose CreateKeyValue
	// takes none, so that context waits as long as testnats.MaxWait says rather than nats.go's
	// five seconds.
	if err := s.watcher.KV().Streams().DeleteKeyValue(testnats.Context(t), bus.CIStateBucket); err != nil {
		t.Fatalf("delete the bucket: %v", err)
	}
	js, err := conn.JetStream(testnats.MaxWait(t))
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	testnats.RecreateKeyValue(t, js, &natsgo.KeyValueConfig{Bucket: bus.CIStateBucket, Replicas: 1, Storage: natsgo.FileStorage, TTL: time.Hour})
	if err := s.Rewatch(ctx, conn); err != nil {
		t.Fatalf("rewatch: %v", err)
	}
	readyHead(t, s)
	// The copy keeps the old bucket's record, claimed, until the new read delivers the new one,
	// which carries no claim: the pass must see the new record and the read's reset together.
	waitHeadCached(t, func(st State) bool { return st.Claim == nil }, s)
	// The passes from here run at the moment the store stamped the new bucket's observation at.
	now := fake.Now()
	z.pass(pub, logger, now.UnixMilli())
	fresh := asked(t, z)
	if stale.Revision <= fresh {
		t.Fatalf("the old bucket's request is at %d, not past the new bucket's at %d: the test needs it past", stale.Revision, fresh)
	}
	current := streamOf(t, writer)
	if current == stale.Stream {
		t.Fatalf("the recreated bucket kept the old stream's identity %d", current)
	}

	if _, err := writer.MarkVerified(ctx, verifyHead, stale.Revision, stale.Stream); err == nil {
		t.Fatalf("an answer read at %d in the old bucket was written into the new one", stale.Revision)
	}
	if st, _ := recordRunsStored(t, s); st.VerifiedRev != 0 {
		t.Fatalf("the new bucket's record holds VerifiedRev %d after a refused answer", st.VerifiedRev)
	}

	for _, stamp := range []struct {
		name     string
		revision uint64
		stream   int64
	}{
		{name: "the old bucket's revision under the new bucket's identity", revision: stale.Revision, stream: current},
		{name: "the new request's revision under the old bucket's identity", revision: fresh, stream: stale.Stream},
	} {
		if _, err := s.update(ctx, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, "", func(st *State) bool {
			st.VerifiedRev, st.VerifiedStream = stamp.revision, stamp.stream
			return true
		}); err != nil {
			t.Fatalf("%s: land the stamp: %v", stamp.name, err)
		}
		waitHeadCached(t, func(st State) bool { return st.VerifiedRev == stamp.revision && st.VerifiedStream == stamp.stream }, s)
		stamped, _ := recordRunsStored(t, s)
		if _, held, err := s.ClaimStillHeld(verifyRecordKey, stamped.Generation, stamped.Hash(), fresh, now.UnixMilli(), 0); err != nil || held {
			t.Fatalf("%s: the authorization point accepted request %d on stamp %d of stream %d: %v, %v", stamp.name, fresh, stamp.revision, stamp.stream, held, err)
		}
	}
	// Unanswered for its timeout, on stamps the authorization point refuses, the request is looked
	// at again and not written again.
	fake.Advance(verifyTimeout)
	z.pass(pub, logger, fake.Now().UnixMilli())
	if pub.count() != 0 {
		t.Fatalf("a stamp of the old bucket published %d settlements for request %d", pub.count(), fresh)
	}
	if again, stored := asked(t, z), storedRequest(t, s); again != fresh || stored != fresh {
		t.Fatalf("at its timeout the listener's request is at %d and the bucket's at %d, want its one request at %d", again, stored, fresh)
	}

	answer(t, writer, fresh, s)
	z.pass(pub, logger, fake.Now().UnixMilli())
	if pub.count() != 1 {
		t.Fatalf("an answer read in the new bucket published %d settlements, want 1", pub.count())
	}
}

// A batch of a head's runs that loses its compare-and-swap to a write landing between its read
// and its write applies every rule again to the record it reads anew: a newer run of a name that
// landed meanwhile is not replaced by the batch's older one, and the batch's other runs land. The
// batch's retry backs off and reads its budget on a fake the row moves to each backoff the write
// arms (onBackoffFake, drive), so it is within the budget on that fake however long the write in
// between takes.
func TestRecordRunsAppliesEveryRuleAgainAfterLosingItsCompareAndSwap(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	ctx := context.Background()
	s := openStore(t, conn)
	writer := dispatchWriter(t, conn)
	writerClock, steps, start := onBackoffFake(writer.store)
	if err := s.Record(ctx, recordRunsCheck("ci-ok", 5, "completed", "failure", "2026-11-22T00:05:00Z")); err != nil {
		t.Fatalf("record: %v", err)
	}
	attempts := 0
	writer.store.casHook = func(string) {
		attempts++
		if attempts == 1 {
			if err := s.Record(ctx, recordRunsCheck("ci-ok", 9, "completed", "success", "2026-11-22T00:09:00Z")); err != nil {
				t.Errorf("the write that lands between the batch's read and its write: %v", err)
			}
		}
	}
	var err error
	drive(t, writerClock, steps, start, func() {
		_, err = writer.RecordRuns(ctx, []contracts.CIObservation{
			recordRunsCheck("ci-ok", 7, "queued", "", "2026-11-22T00:07:00Z"),
			recordRunsCheck("lint", 11, "completed", "success", "2026-11-22T00:07:30Z"),
		})
	})
	writer.store.casHook = nil
	if err != nil || attempts < 2 {
		t.Fatalf("RecordRuns = %v in %d attempts; want it written after losing its first compare-and-swap", err, attempts)
	}
	st, _ := recordRunsStored(t, s)
	if got := st.Checks["ci-ok"]; got.CheckRunID != 9 || got.Status != "completed" {
		t.Fatalf("ci-ok is %+v, want run 9 completed: the retried batch's older run replaced the newer one", got)
	}
	if got := st.Checks["lint"]; got.CheckRunID != 11 {
		t.Fatalf("lint is %+v, want run 11: the retried batch lost a run", got)
	}
}

// A claim that has run out its life, which no replica has reclaimed yet, publishes nothing on the
// answer to its old request: the listener claimed and asked, stopped past the claim's window,
// the answer landed meanwhile, and the listener resumed before anything reclaimed the claim.
// The authorization point refuses the same claim and answer that it accepts while the claim is
// live (the control), and an answer to the request of the record's next claim publishes. The
// listener resumes on its store's fake, moved past the claim's window, and claims anew there.
func TestAnExpiredClaimIsNotPublishedOnTheAnswerToItsOldRequest(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	now := fake.Now()
	z.pass(pub, logging.New("test"), now.UnixMilli())
	old := asked(t, z)
	answer(t, writer, old, s)
	claimed, _ := recordRunsStored(t, s)
	// Past the claim's window from the moment its store stamped it.
	resumed := time.UnixMilli(claimed.Claim.ClaimedAt).Add(verifyClaimWindow + time.Minute)

	if _, held, err := s.ClaimStillHeld(verifyRecordKey, claimed.Generation, claimed.Hash(), old, now.UnixMilli(), 0); err != nil || !held {
		t.Fatalf("the authorization point refused a live claim with its answer: %v, %v", held, err)
	}
	if _, held, err := s.ClaimStillHeld(verifyRecordKey, claimed.Generation, claimed.Hash(), old, resumed.UnixMilli(), 0); err != nil || held {
		t.Fatalf("the authorization point accepted a claim past its window: %v, %v", held, err)
	}

	fake.Set(resumed)
	z.pass(pub, logging.New("test"), resumed.UnixMilli())
	if pub.count() != 0 {
		t.Fatalf("an expired claim published %d settlements on old request %d without a new request", pub.count(), old)
	}

	// The pass that found the claim past its window reclaimed it; the next claims the head anew,
	// stamping its claim at the moment the listener resumed.
	waitHeadCached(t, func(st State) bool { return st.Claim == nil }, s)
	z.pass(pub, logging.New("test"), resumed.UnixMilli())
	renewed := asked(t, z)
	if renewed <= old || pub.count() != 0 {
		t.Fatalf("after the expiry the head asked at %d (old %d) and published %d settlements; want a new request and none", renewed, old, pub.count())
	}
	answer(t, writer, renewed, s)
	z.pass(pub, logging.New("test"), resumed.UnixMilli())
	if pub.count() != 1 {
		t.Fatalf("an answer to the new request published %d settlements, want 1", pub.count())
	}
}

// verifyGaveUp is the summary loop's ERROR line when it gives an episode up (giveUp), and
// verifyDeletedUnanswered the reason that line gives for an episode whose request Dispatch deleted
// unanswered. verifyStillUnanswered is its ERROR line at each verifyTimeoutsPerError timeouts a
// wait goes unanswered, which keeps the claim.
const (
	verifyGaveUp            = "checks verify gave up; the head is not announced until Dispatch answers a later episode"
	verifyDeletedUnanswered = `"reason":"Dispatch deleted the verify request unanswered"`
	verifyStillUnanswered   = "checks verify still unanswered; the listener keeps the head's claim until Dispatch answers"
)

// verifyRun drives a summary loop of a store on the fake the store stamps its claims and records
// on (openVerifyingStore, stampsOn), which the run moves, so a test runs the loop at the
// production timeouts and backoffs without waiting them out. It notes the fake's offset from start
// at each pass that started an episode (a wait under a claim generation it had not seen) and at
// each that gave one up (one more verifyGaveUp line). With dispatch set, Dispatch gives its read
// of each of the run's first giveUps episodes up as the episode begins: it deletes the episode's
// request unanswered (Writer.DoneVerifying), as it does for a failure no later read mends
// (cireconcile's permanentVerifyFailure).
type verifyRun struct {
	t             *testing.T
	z             *summarizer
	pub           *recPub
	logs          *logtest.Buffer
	logger        *logging.Logger
	fake          *clocktest.Fake
	start         time.Time
	seen          map[uint64]bool
	claims, stops []time.Duration
	dispatch      *Writer
	giveUps       int
}

// newVerifyRun is a run of s's summary loop on fake, the fake s stamps on, from the moment fake
// stands at.
func newVerifyRun(t *testing.T, s *Store, fake *clocktest.Fake) *verifyRun {
	run := &verifyRun{t: t, z: testSummarizer(s, 0), pub: &recPub{}, logs: &logtest.Buffer{}, fake: fake, start: fake.Now(), seen: map[uint64]bool{}}
	run.logger = logging.NewWithWriter("test", run.logs)
	return run
}

// until runs a pass every 30 seconds of the fake, up to offset past start, and fails the test at
// any publication.
func (run *verifyRun) until(offset time.Duration) {
	run.t.Helper()
	for ; run.fake.Now().Sub(run.start) <= offset; run.fake.Advance(30 * time.Second) {
		at := run.fake.Now()
		stops := strings.Count(run.logs.String(), verifyGaveUp)
		run.z.pass(run.pub, run.logger, at.UnixMilli())
		if run.pub.count() != 0 {
			run.t.Fatalf("published %d settlements at %v with no answer", run.pub.count(), at.Sub(run.start))
		}
		if wait, ok := waiting(run.z); ok && !run.seen[wait.generation] {
			run.seen[wait.generation] = true
			run.claims = append(run.claims, at.Sub(run.start))
			if run.dispatch != nil && len(run.claims) <= run.giveUps {
				if err := run.dispatch.DoneVerifying(context.Background(), verifyHead, asked(run.t, run.z)); err != nil {
					run.t.Fatalf("delete the request of the episode that began at %v unanswered: %v", at.Sub(run.start), err)
				}
			}
		}
		if strings.Count(run.logs.String(), verifyGaveUp) > stops {
			run.stops = append(run.stops, at.Sub(run.start))
		}
	}
}

// A head whose read Dispatch gives up at each of five episodes, deleting each request unanswered,
// is asked again with no new observation of it once each give-up's backoff runs out, and published
// once Dispatch answers. At the production timeouts (verifyRun), each episode is given up at the
// first verifyTimeout of its request, two minutes after it began; the head is claimed again once
// the give-up's backoff runs out, which doubles at each give-up of the same snapshot up to its cap
// (5, 10, 20, 30, 30 minutes), so episodes begin at 0, 7, 19, 41, 73 and 105 minutes. Dispatch
// answers the request of the sixth, which publishes the head.
func TestAHeadWhoseReadDispatchGivesUpIsAskedAgainAfterADoublingBackoffAndPublished(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	// A bucket TTL past the run, so no give-up in it is for good (stopVerify).
	fake := verifyFake()
	s := openVerifyingStoreWithTTL(t, conn, fake, 24*time.Hour)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	run := newVerifyRun(t, s, fake)
	run.dispatch, run.giveUps = writer, 5

	run.until(106 * time.Minute)

	const minute = time.Minute
	wantClaims := []time.Duration{0, 7 * minute, 19 * minute, 41 * minute, 73 * minute, 105 * minute}
	wantStops := []time.Duration{2 * minute, 9 * minute, 21 * minute, 43 * minute, 75 * minute}
	if !slices.Equal(run.claims, wantClaims) || !slices.Equal(run.stops, wantStops) {
		t.Fatalf("with Dispatch giving five reads up, episodes began at %v and were given up at %v; want %v and %v", run.claims, run.stops, wantClaims, wantStops)
	}
	if gaveUp := strings.Count(run.logs.String(), verifyDeletedUnanswered); gaveUp != len(wantStops) {
		t.Fatalf("%d give-ups named Dispatch's delete of the request, want %d:\n%s", gaveUp, len(wantStops), run.logs.String())
	}
	answer(t, writer, asked(t, run.z), s)
	run.z.pass(run.pub, run.logger, fake.Now().UnixMilli())
	if run.pub.count() != 1 {
		t.Fatalf("the answer to the episode that began at %v published %d settlements, want 1", run.claims[len(run.claims)-1], run.pub.count())
	}
}

// A head whose last observation is the bucket's TTL old is given up for good at its request's
// first verifyTimeout, though Dispatch still holds the request, so its record is left to expire: no
// listener claims it again, however long past every backoff the clock runs, until a new
// observation of it starts an episode at once, whose answer publishes.
func TestAHeadGivenUpOnceItsRecordIsATTLOldWaitsForANewObservation(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	// The bucket's TTL is an hour: the run begins an hour after the head's last observation, which
	// the store stamped at the fake's moment.
	fake.Advance(time.Hour)
	run := newVerifyRun(t, s, fake)

	run.until(130 * time.Minute)

	if !slices.Equal(run.claims, []time.Duration{0}) || !slices.Equal(run.stops, []time.Duration{verifyTimeout}) {
		t.Fatalf("an hour after the head's last observation, episodes began at %v and were given up at %v; want one, given up for good at %v", run.claims, run.stops, verifyTimeout)
	}
	if !strings.Contains(run.logs.String(), `"reason":"the head's last observation is the bucket's TTL old"`) {
		t.Fatalf("the give-up does not name the bucket's TTL:\n%s", run.logs.String())
	}
	if st, _ := recordRunsStored(t, s); st.Claim != nil || st.VerifyStopped != st.Hash() || st.VerifyRetryAt != 0 {
		t.Fatalf("the record after a give-up an hour after its last observation is %+v, want no claim and the episode stopped for good", st)
	}
	if _, err := s.watcher.KV().WatchHandle().Get(testnats.Context(t), verifyKeyPrefix+"."+verifyRecordKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("the verify request after the TTL give-up: %v, want key not found", err)
	}

	if err := s.Record(context.Background(), recordRunsCheck("lint", 2, "completed", "success", "2026-11-22T00:06:00Z")); err != nil {
		t.Fatalf("record: %v", err)
	}
	waitCacheChecks(t, s, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 2)
	run.z.pass(run.pub, run.logger, fake.Now().UnixMilli())
	answer(t, writer, asked(t, run.z), s)
	run.z.pass(run.pub, run.logger, fake.Now().UnixMilli())
	if run.pub.count() != 1 {
		t.Fatalf("the new observation's episode published %d settlements on its answer, want 1", run.pub.count())
	}
}

// Dispatch answers the claim's one request 30 minutes after it was written. Through the wait the
// summary loop, passing every 30 seconds, holds the claim it waited with at that request, and logs
// its ERROR at 10, 20 and 30 minutes; on the answer it publishes the head once. A change of the
// record during the wait takes the claim away, and the answer to the old request then publishes
// nothing: an observation that adds a check run, and a commit status of the head that goes
// success, failure, success. The status is written as Dispatch's read writes it
// (Writer.RecordStatus), on a clock of its own standing at the moment the head was first
// observed, so each of its writes is stamped at that one millisecond, and the record's snapshot and
// LastEventAt come back to their values at the claim: only its Generation, which rearm moved and
// which never moves back, says the record changed. Each change lands after the loop's pass at 30
// minutes, which refreshed the claim, so the claim is live when the answer lands.
func TestAnAnswerAfterThirtyMinutesSettlesTheHeadOnTheClaimItWaitedWith(t *testing.T) {
	h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
	const statusAt = "2026-11-22T00:05:30Z"
	for _, tc := range []struct {
		name string
		// change changes the head's record during the wait, through the listener's store or
		// Dispatch's writer of statuses; nil changes nothing.
		change func(t *testing.T, s *Store, statuses *Writer)
		// back says the change leaves the record's snapshot and LastEventAt as they were at the
		// claim.
		back bool
		want int
	}{
		{name: "no observation in between", want: 1},
		{name: "an observation adds a check run", change: func(t *testing.T, s *Store, _ *Writer) {
			if err := s.Record(context.Background(), recordRunsCheck("lint", 2, "completed", "success", "2026-11-22T00:06:00Z")); err != nil {
				t.Fatalf("record lint: %v", err)
			}
		}},
		{name: "a status goes failure and back to success", back: true, change: func(t *testing.T, _ *Store, statuses *Writer) {
			for _, state := range []string{"failure", "success"} {
				if changed, err := recordStatus(t, statuses.store, h.status("ci/build", state, statusAt)); err != nil || !changed {
					t.Fatalf("record the status %s: changed %v, %v", state, changed, err)
				}
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			fake := verifyFake()
			s := openVerifyingStore(t, conn, fake)
			writer := dispatchWriter(t, conn)
			statuses := dispatchWriter(t, conn, WithWriterClock(stampsOn(clocktest.New(fake.Now()))))
			readyHead(t, s)
			if changed, err := recordStatus(t, statuses.store, h.status("ci/build", "success", statusAt)); err != nil || !changed {
				t.Fatalf("record the status: changed %v, %v", changed, err)
			}
			waitHeadCached(t, func(st State) bool { return len(st.Statuses) == 1 }, s)
			z, pub := testSummarizer(s, 0), &recPub{}
			logs := &logtest.Buffer{}
			logger := logging.NewWithWriter("test", logs)

			start := fake.Now()
			z.pass(pub, logger, start.UnixMilli())
			requested := asked(t, z)
			claimed, _ := recordRunsStored(t, s)
			if claimed.Claim == nil {
				t.Fatalf("the first pass claimed nothing: %+v", claimed)
			}
			var errorsAt []time.Duration
			for fake.Now().Sub(start) < 30*time.Minute {
				fake.Advance(30 * time.Second)
				at := fake.Now().Sub(start)
				logged := len(logtest.JSONLines(t, logs.String()))
				z.pass(pub, logger, fake.Now().UnixMilli())
				if pub.count() != 0 {
					t.Fatalf("published %d settlements at %v with no answer", pub.count(), at)
				}
				if wait, held := waiting(z); !held || wait.generation != claimed.Claim.Generation || wait.requested != requested {
					t.Fatalf("at %v the loop holds wait %+v (held %v), want the claim of generation %d it waited with, at its request %d", at, wait, held, claimed.Claim.Generation, requested)
				}
				lines := logtest.JSONLines(t, logs.String())
				if line, found := logtest.LineWhere(lines[logged:], func(line map[string]any) bool { return line["msg"] == verifyStillUnanswered }); found {
					if line["level"] != "ERROR" {
						t.Fatalf("at %v the still-unanswered request logged at %v, want ERROR: %+v", at, line["level"], line)
					}
					errorsAt = append(errorsAt, at)
				}
			}
			if want := []time.Duration{10 * time.Minute, 20 * time.Minute, 30 * time.Minute}; !slices.Equal(errorsAt, want) {
				t.Fatalf("the wait logged its ERROR at %v, want %v:\n%s", errorsAt, want, logs.String())
			}
			if st, _ := recordRunsStored(t, s); st.Claim == nil || st.Claim.Generation != claimed.Claim.Generation || st.Claim.ClaimedAt != fake.Now().UnixMilli() {
				t.Fatalf("after 30 minutes the record holds claim %+v, want the claim of generation %d refreshed at the last timeout", st.Claim, claimed.Claim.Generation)
			}

			if tc.change != nil {
				tc.change(t, s, statuses)
				changed, revision := recordRunsStored(t, s)
				if tc.back && (changed.Hash() != claimed.Hash() || changed.LastEventAt != claimed.LastEventAt || changed.Generation == claimed.Generation) {
					t.Fatalf("after the status came back the record has snapshot %s, last event %d and generation %d; the test needs the claim's snapshot %s and last event %d, and another generation than %d",
						changed.Hash(), changed.LastEventAt, changed.Generation, claimed.Hash(), claimed.LastEventAt, claimed.Generation)
				}
				testwait.Until(t, "the store's cache to hold the changed record", func() (cachedRecord, bool) {
					row, ok := s.cached(verifyRecordKey)
					return row, ok && row.Revision >= revision
				})
			}
			answer(t, writer, requested, s)
			// The pass after the answer looks at the wait, and the next at anything the first let
			// go of: a claim dropped there is claimed again here, with a request of its own.
			z.pass(pub, logger, fake.Now().UnixMilli())
			z.pass(pub, logger, fake.Now().UnixMilli())
			if pub.count() != tc.want {
				t.Fatalf("%s: Dispatch's answer to the claim's request %d, 30 minutes after it, published %d settlements, want %d", tc.name, requested, pub.count(), tc.want)
			}
		})
	}
}

// Dispatch answers nothing for longer than ten minutes: the summary loop looks at its unanswered
// request at each verifyTimeout and writes it again at none, so the bucket holds it at the
// revision of its one write throughout, read through the bucket at each pass, and the wait still
// holds the claim at the end, refreshed at the last timeout.
func TestAnUnansweredRequestIsWrittenOnceInAnEpisode(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	start := fake.Now()
	z.pass(pub, logging.New("test"), start.UnixMilli())
	written := storedRequest(t, s)
	if requested := asked(t, z); requested != written {
		t.Fatalf("the loop's request is at %d and the bucket's at %d", requested, written)
	}
	claimed, _ := recordRunsStored(t, s)

	for fake.Now().Sub(start) < 12*time.Minute {
		fake.Advance(30 * time.Second)
		z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
		if stored := storedRequest(t, s); stored != written {
			t.Fatalf("%v into the wait the bucket holds the head's request at %d, want its one write at %d", fake.Now().Sub(start), stored, written)
		}
	}
	wait, held := waiting(z)
	st, _ := recordRunsStored(t, s)
	if !held || wait.generation != claimed.Claim.Generation || wait.requested != written || st.Claim == nil || st.Claim.Generation != wait.generation || st.Claim.ClaimedAt != fake.Now().UnixMilli() {
		t.Fatalf("after 12 minutes unanswered the loop holds wait %+v (held %v) and the record claim %+v; want the claim of generation %d at request %d, refreshed at the last timeout", wait, held, st.Claim, claimed.Claim.Generation, written)
	}
	if pub.count() != 0 {
		t.Fatalf("published %d settlements with no answer", pub.count())
	}
}

// Dispatch gives its read of the head up and deletes the request at the revision it read, with no
// answer (Writer.DoneVerifying), as it does for a failure no later read mends. At the request's
// next verifyTimeout the loop finds the bucket holds it no more, reads the record fresh, finds no
// answer there, and gives the episode up: one ERROR naming the head and why, the claim let go and
// the record marked stopped, once, with the first backoff. No pass claims the head within the
// backoff; the pass at its end does, with a request of its own.
func TestARequestDispatchGaveUpGivesTheEpisodeUp(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	logs := &logtest.Buffer{}
	logger := logging.NewWithWriter("test", logs)
	start := fake.Now()
	z.pass(pub, logger, start.UnixMilli())
	requested := asked(t, z)
	claimed, _ := recordRunsStored(t, s)
	if err := writer.DoneVerifying(context.Background(), verifyHead, requested); err != nil {
		t.Fatalf("delete the request unanswered: %v", err)
	}

	fake.Set(start.Add(verifyTimeout))
	z.pass(pub, logger, fake.Now().UnixMilli())
	if n := strings.Count(logs.String(), `"msg":"`+verifyGaveUp+`"`); n != 1 || !strings.Contains(logs.String(), verifyDeletedUnanswered) {
		t.Fatalf("the loop logged %d give-ups at the timeout of a request Dispatch deleted unanswered, want 1 naming that delete:\n%s", n, logs.String())
	}
	if wait, held := waiting(z); held {
		t.Fatalf("the loop still waits on the given-up episode at request %d", wait.requested)
	}
	then := fake.Now()
	if st, _ := recordRunsStored(t, s); st.Claim != nil || st.VerifyStopped != st.Hash() || st.VerifyStops != 1 || st.VerifyRetryAt != then.Add(verifyBackoff).UnixMilli() {
		t.Fatalf("the record after the give-up is %+v, want no claim and the episode marked stopped, once, until %d", st, then.Add(verifyBackoff).UnixMilli())
	}

	fake.Set(then.Add(verifyBackoff - time.Second))
	z.pass(pub, logger, fake.Now().UnixMilli())
	if wait, held := waiting(z); held {
		t.Fatalf("the loop claimed the head within the give-up's backoff, at request %d", wait.requested)
	}
	fake.Set(then.Add(verifyBackoff))
	z.pass(pub, logger, fake.Now().UnixMilli())
	wait, held := waiting(z)
	if !held || wait.generation <= claimed.Claim.Generation || wait.requested <= requested {
		t.Fatalf("at the end of the backoff the loop holds wait %+v (held %v), want a new claim past generation %d with a request past %d", wait, held, claimed.Claim.Generation, requested)
	}
	if pub.count() != 0 {
		t.Fatalf("published %d settlements with no answer", pub.count())
	}
}

// Dispatch answers and deletes the request while the listener's cache still holds the unanswered
// claim. At verifyTimeout the missing request must trigger fresh authorization: the leader's
// answer settles the head, rather than the stale cache making the listener give the episode up.
func TestADeletedAnsweredRequestPublishesWhileTheCacheLags(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn)
	readyHead(t, s)
	z, pub := testSummarizer(s, 0), &recPub{}
	logger := logging.New("test")
	z.pass(pub, logger, fake.Now().UnixMilli())
	requested := asked(t, z)
	wait, _ := waiting(z)
	waitHeadCached(t, func(st State) bool {
		return st.Claim != nil && st.Claim.Generation == wait.generation
	}, s)
	s.StopWatch()

	stream := streamOf(t, writer)
	if changed, err := writer.MarkVerified(t.Context(), verifyHead, requested, stream); err != nil || !changed {
		t.Fatalf("answer the request while the cache is stopped: changed %v, %v", changed, err)
	}
	if err := writer.DoneVerifying(t.Context(), verifyHead, requested); err != nil {
		t.Fatalf("delete the answered request: %v", err)
	}
	if cached, ok := s.cached(verifyRecordKey); !ok || cached.VerifiedRev >= requested {
		t.Fatalf("the stopped cache holds %+v (held %v), want VerifiedRev below request %d", cached, ok, requested)
	}
	if st, _ := recordRunsStored(t, s); st.VerifiedRev != requested || st.VerifiedStream != stream || st.Claim == nil || st.Claim.Generation != wait.generation {
		t.Fatalf("the leader holds %+v, want the answer at request %d under the unchanged claim of generation %d", st, requested, wait.generation)
	}
	if _, err := s.watcher.KV().WatchHandle().Get(testnats.Context(t), verifyKeyPrefix+"."+verifyRecordKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("the answered verify request: %v, want key not found", err)
	}

	fake.Advance(verifyTimeout)
	z.pass(pub, logger, fake.Now().UnixMilli())
	if pub.count() != 1 {
		t.Fatalf("the deleted answered request published %d settlements with the cache behind, want 1", pub.count())
	}
}
