package cistore

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// rewriteAsEarlierRelease drops exactly the fields an earlier release loses when it decodes and
// encodes a record. The compare-and-swap keeps it from overwriting an intervening write, and the
// cache fence makes the next listener step read the rewrite rather than its previous record.
func rewriteAsEarlierRelease(t *testing.T, s *Store) {
	t.Helper()
	kv := s.watcher.KV().WatchHandle()
	entry, err := kv.Get(testnats.Context(t), verifyRecordKey)
	if err != nil {
		t.Fatalf("read the record to rewrite: %v", err)
	}
	var wire map[string]json.RawMessage
	if err := json.Unmarshal(entry.Value(), &wire); err != nil {
		t.Fatalf("decode the record to rewrite: %v", err)
	}
	var checks map[string]map[string]json.RawMessage
	if err := json.Unmarshal(wire["checks"], &checks); err != nil {
		t.Fatalf("decode the checks to rewrite: %v", err)
	}
	for _, check := range checks {
		delete(check, "app_id")
		delete(check, "merge_window")
	}
	wire["checks"], err = json.Marshal(checks)
	if err != nil {
		t.Fatalf("encode the rewritten checks: %v", err)
	}
	if raw, ok := wire["claim"]; ok {
		var claim map[string]json.RawMessage
		if err := json.Unmarshal(raw, &claim); err != nil {
			t.Fatalf("decode the claim to rewrite: %v", err)
		}
		delete(claim, "id")
		wire["claim"], err = json.Marshal(claim)
		if err != nil {
			t.Fatalf("encode the rewritten claim: %v", err)
		}
	}
	delete(wire, "settled_hash")
	raw, err := json.Marshal(wire)
	if err != nil {
		t.Fatalf("encode the rewritten record: %v", err)
	}
	revision, err := kv.Update(testnats.Context(t), verifyRecordKey, raw, entry.Revision())
	if err != nil {
		t.Fatalf("rewrite the record as the earlier release: %v", err)
	}
	waitRecordFieldsRevision(t, s, revision)
}

// waitRecordFieldsRevision waits on the revision itself: these fields are not all in cachedRecord,
// and an unchanged hash alone cannot show that the watcher has taken the write.
func waitRecordFieldsRevision(t *testing.T, s *Store, revision uint64) {
	t.Helper()
	testwait.Until(t, "the cache to hold the record fields' revision", func() (cachedRecord, bool) {
		row, ok := s.cached(verifyRecordKey)
		return row, ok && row.Revision >= revision
	})
}

// recordFieldsRequests counts successful request puts, including a redundant put within one pass.
// Reads, claim writes and deletes still go through the real bucket.
type recordFieldsRequests struct {
	natsgo.KeyValue
	puts atomic.Int64
}

func (kv *recordFieldsRequests) Put(key string, value []byte) (uint64, error) {
	revision, err := kv.KeyValue.Put(key, value)
	if err == nil && key == verifyKeyPrefix+"."+verifyRecordKey {
		kv.puts.Add(1)
	}
	return revision, err
}

// Every listener/Dispatch pairing must finish a claim on one answer. Each earlier release's step
// is followed by its lossy rewrite, including a listener pass that claims, refreshes or settles.
func TestEachPairOfReleasesSettlesAHeadOnOneAnswer(t *testing.T) {
	for _, pair := range []struct {
		name                   string
		listenerOld, writerOld bool
	}{
		{"earlier listener and earlier Dispatch", true, true},
		{"earlier listener and this Dispatch", true, false},
		{"this listener and earlier Dispatch", false, true},
		{"this listener and this Dispatch", false, false},
	} {
		t.Run(pair.name, func(t *testing.T) {
			for _, scenario := range []string{
				"unchanged runs settle on one answer",
				"a merge-window run read by Dispatch re-arms once",
				"a merge-window webhook re-arms once",
				"a status returning to success needs one more answer",
			} {
				t.Run(scenario, func(t *testing.T) {
					conn, cleanup := connectNATS(t)
					defer cleanup()
					fake := verifyFake()
					s := openVerifyingStore(t, conn, fake)
					requests := &recordFieldsRequests{KeyValue: s.watcher.KV().Legacy()}
					useKV(t, s, requests)
					writer := dispatchWriter(t, conn, WithWriterClock(stampsOn(fake)))
					listenerStep := func(run contracts.CIObservation) {
						t.Helper()
						if err := s.Record(t.Context(), run); err != nil {
							t.Fatalf("record %s: %v", run.CheckName, err)
						}
						if pair.listenerOld {
							rewriteAsEarlierRelease(t, s)
						}
					}
					afterWriter := func() {
						t.Helper()
						if pair.writerOld {
							rewriteAsEarlierRelease(t, s)
						} else {
							_, revision := recordRunsStored(t, s)
							waitRecordFieldsRevision(t, s, revision)
						}
					}
					readRuns := func(runs []contracts.CIObservation) {
						t.Helper()
						if _, err := writer.RecordRuns(t.Context(), runs); err != nil {
							t.Fatalf("Dispatch records the runs: %v", err)
						}
						afterWriter()
					}
					h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
					status := func(state, at string) {
						t.Helper()
						if changed, err := writer.RecordStatus(t.Context(), h.status("ci/x", state, at)); err != nil || !changed {
							t.Fatalf("Dispatch records status %s: changed %v, %v", state, changed, err)
						}
						afterWriter()
					}
					runs := []contracts.CIObservation{
						recordRunsCheck("build", 1, "completed", "success", "2026-11-22T00:05:00Z"),
						recordRunsCheck("test", 2, "completed", "success", "2026-11-22T00:05:00Z"),
					}
					for i := range runs {
						runs[i].AppID = "15368"
						listenerStep(runs[i])
					}
					waitCacheChecks(t, s, recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA, 2)
					if scenario == "a status returning to success needs one more answer" {
						status("success", "2026-11-22T00:05:00Z")
					}
					z, pub := testSummarizer(s, 0), &recPub{}
					pass := func() {
						z.pass(pub, logging.New("test"), fake.Now().UnixMilli())
						if pair.listenerOld {
							rewriteAsEarlierRelease(t, s)
						}
					}
					pass()
					first := asked(t, z)
					if storedRequest(t, s) != first || requests.puts.Load() != 1 || pub.count() != 0 {
						t.Fatalf("first claim: requests %d, settlements %d; want one unanswered request", requests.puts.Load(), pub.count())
					}
					claimed, _ := recordRunsStored(t, s)
					if claimed.Claim == nil || claimed.Claim.ID != "" {
						t.Fatalf("this build must claim without minting an ID: %+v", claimed.Claim)
					}
					fake.Advance(time.Second)
					readRuns(runs)
					after, _ := recordRunsStored(t, s)
					if after.Generation != claimed.Generation || !reflect.DeepEqual(after.Claim, claimed.Claim) || after.LastEventAt != claimed.LastEventAt {
						t.Fatalf("Dispatch's unchanged runs moved the claim or quiet period: before %+v, after %+v", claimed, after)
					}
					finish := func(request uint64, settlements int, asks int64) {
						t.Helper()
						answer(t, writer, request, s)
						afterWriter()
						pass()
						pass()
						if pub.count() != settlements || requests.puts.Load() != asks {
							t.Fatalf("one answer: settlements %d, requests %d; want %d, %d", pub.count(), requests.puts.Load(), settlements, asks)
						}
						if wait, held := waiting(z); held {
							t.Fatalf("a settled head still waits: %+v", wait)
						}
						st, _ := recordRunsStored(t, s)
						if !st.SettledEmitted || st.EmittedCount != uint64(settlements) {
							t.Fatalf("the settlement was not marked exactly once: %+v", st)
						}
						if st.SettledHash != "" {
							t.Fatalf("this build must settle without setting settled_hash: %q", st.SettledHash)
						}
					}
					switch scenario {
					case "unchanged runs settle on one answer":
						pass()
						if asked(t, z) != first || storedRequest(t, s) != first {
							t.Fatal("unchanged runs replaced the claim's request")
						}
						finish(first, 1, 1)
					case "a status returning to success needs one more answer":
						finish(first, 1, 1)
						settled, _ := recordRunsStored(t, s)
						putRecord(t, s, h, func(st *State) { *st = settled; st.SettledHash = settled.Hash() })
						_, revision := recordRunsStored(t, s)
						waitRecordFieldsRevision(t, s, revision)
						for i, state := range []string{"failure", "success"} {
							fake.Advance(time.Second)
							at := fake.Now().Add(time.Duration(i) * time.Second).Format(time.RFC3339)
							// Check before the lossy rewrite too: it must be the writer that clears it.
							if changed, err := writer.RecordStatus(t.Context(), h.status("ci/x", state, at)); err != nil || !changed {
								t.Fatalf("record %s: changed %v, %v", state, changed, err)
							}
							st, _ := recordRunsStored(t, s)
							if st.SettledHash != "" {
								t.Fatalf("status %s kept settled_hash %q", state, st.SettledHash)
							}
							afterWriter()
						}
						pass()
						second := asked(t, z)
						if second == first || requests.puts.Load() != 2 || pub.count() != 1 {
							t.Fatalf("returning to success: request %d, asks %d, settlements %d", second, requests.puts.Load(), pub.count())
						}
						finish(second, 2, 2)
						sum, _ := lastSettlement(t, pub)
						if len(sum.Statuses) != 1 || sum.Statuses[0].State != "success" {
							t.Fatalf("the second settlement lost the returned success: %+v", sum.Statuses)
						}
					case "a merge-window run read by Dispatch re-arms once", "a merge-window webhook re-arms once":
						merge := recordRunsCheck("merge-window", 3, "completed", "success", "2026-11-22T00:06:00Z")
						merge.AppID = "5341305"
						if scenario == "a merge-window webhook re-arms once" {
							listenerStep(merge)
						} else {
							readRuns(append(runs, merge))
						}
						st, revision := recordRunsStored(t, s)
						waitRecordFieldsRevision(t, s, revision)
						if st.Generation != claimed.Generation+1 || st.Checks["merge-window"].MergeWindow {
							t.Fatalf("the ordinary merge-window run must re-arm once and stay unmarked: %+v", st)
						}
						// Dropping the invalidated wait and reclaiming its old claim may take distinct
						// passes; no pass may add another request under the new claim.
						for range 3 {
							pass()
						}
						second := asked(t, z)
						if second == first || storedRequest(t, s) != second || requests.puts.Load() != 2 || pub.count() != 0 {
							t.Fatalf("late run: request %d, asks %d, settlements %d; want exactly a second request", second, requests.puts.Load(), pub.count())
						}
						finish(second, 1, 2)
						sum, _ := lastSettlement(t, pub)
						want := []CheckRunRef{{Name: "build", ID: 1, Conclusion: "success"}, {Name: "merge-window", ID: 3, Conclusion: "success"}, {Name: "test", ID: 2, Conclusion: "success"}}
						if !slices.Equal(sum.CheckRuns, want) {
							t.Fatalf("settlement check runs %+v, want %+v", sum.CheckRuns, want)
						}
					default:
						t.Fatalf("unknown scenario %q", scenario)
					}
				})
			}
		})
	}
}

// The fields are seeded as a later listener writes them; each operation uses the real bucket,
// including the listener's claim-refresh CAS, rather than testing JSON marshaling alone.
func TestThisBuildKeepsTheFourRecordFields(t *testing.T) {
	for _, operation := range []string{"a verify answer", "a newer status in the same state", "a listener claim refresh"} {
		t.Run(operation, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			fake := verifyFake()
			s := openVerifyingStore(t, conn, fake)
			writer := dispatchWriter(t, conn, WithWriterClock(stampsOn(fake)))
			h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
			run := recordRunsCheck("merge-window", 2, "completed", "success", "2026-11-22T00:05:00Z")
			run.AppID = "5341305"
			putRecord(t, s, h, func(st *State) {
				st.Checks = map[string]Check{"merge-window": {Name: run.CheckName, CheckRunID: 2, AppID: run.AppID, MergeWindow: true, URL: run.URL, Status: run.Status, Conclusion: run.Conclusion, ObservedAt: run.ObservedAt}}
				st.Suites = nil
				st.Statuses = map[string]Status{"ci/x": {Context: "ci/x", State: "success", CreatedAt: "2026-11-22T00:05:00Z"}}
				st.LastEventAt = fake.Now().Add(-time.Minute).UnixMilli()
				st.SettledHash = st.Hash()
				st.Claim = &SettlementClaim{ID: "holder-identity", Hash: st.Hash(), Generation: st.Generation, ClaimedAt: fake.Now().UnixMilli(), Verify: true}
			})
			before, revision := recordRunsStored(t, s)
			waitRecordFieldsRevision(t, s, revision)
			fake.Advance(time.Second)
			switch operation {
			case "a verify answer":
				answer(t, writer, 1, s)
			case "a newer status in the same state":
				if changed, err := writer.RecordStatus(t.Context(), h.status("ci/x", "success", "2026-11-22T00:06:00Z")); err != nil || !changed {
					t.Fatalf("newer status: changed %v, %v", changed, err)
				}
			case "a listener claim refresh":
				if refreshed, err := s.refreshClaim(verifyRecordKey, before.Generation, before.Hash()); err != nil || !refreshed {
					t.Fatalf("refresh the claim: %v, %v", refreshed, err)
				}
			}
			after, written := recordRunsStored(t, s)
			if written <= revision {
				t.Fatal("the preservation row made no write")
			}
			check := after.Checks["merge-window"]
			if check.AppID != run.AppID || !check.MergeWindow || after.Claim == nil || after.Claim.ID != "holder-identity" || after.SettledHash != before.SettledHash {
				t.Fatalf("the write lost a later listener's fields: before %+v, after %+v", before, after)
			}
			if after.Generation != before.Generation || after.LastEventAt != before.LastEventAt {
				t.Fatalf("a preservation write moved the generation or quiet period: before %+v, after %+v", before, after)
			}
			entry, err := s.watcher.KV().WatchHandle().Get(testnats.Context(t), verifyRecordKey)
			if err != nil {
				t.Fatalf("read the durable preservation write: %v", err)
			}
			var wire map[string]json.RawMessage
			if err := json.Unmarshal(entry.Value(), &wire); err != nil {
				t.Fatalf("decode the durable preservation write: %v", err)
			}
			var checks map[string]map[string]any
			if err := json.Unmarshal(wire["checks"], &checks); err != nil {
				t.Fatalf("decode the durable checks: %v", err)
			}
			var claim map[string]any
			if err := json.Unmarshal(wire["claim"], &claim); err != nil {
				t.Fatalf("decode the durable claim: %v", err)
			}
			var settledHash string
			if err := json.Unmarshal(wire["settled_hash"], &settledHash); err != nil {
				t.Fatalf("decode the durable settled_hash: %v", err)
			}
			if checks["merge-window"]["app_id"] != run.AppID || checks["merge-window"]["merge_window"] != true ||
				claim["id"] != "holder-identity" || settledHash != before.SettledHash {
				t.Fatalf("the durable write lost compatible wire fields: %s", entry.Value())
			}
		})
	}
}

func TestARunsMergeWindowMarkFollowsItsCheckRunID(t *testing.T) {
	for _, tc := range []struct {
		name   string
		id     uint64
		marked bool
	}{
		{"a later observation of run 2 keeps the mark", 2, true},
		{"a new run 3 of the same name is unmarked", 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			s := openVerifyingStore(t, conn, verifyFake())
			h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
			putRecord(t, s, h, func(st *State) {
				st.Checks = map[string]Check{"merge-window": {Name: "merge-window", CheckRunID: 2, AppID: "5341305", MergeWindow: true, Status: "in_progress", ObservedAt: "2026-11-22T00:05:00Z"}}
			})
			run := recordRunsCheck("merge-window", tc.id, "completed", "success", "2026-11-22T00:06:00Z")
			run.AppID = "5341305"
			if err := s.Record(t.Context(), run); err != nil {
				t.Fatalf("record the later observation: %v", err)
			}
			st, _ := recordRunsStored(t, s)
			if check := st.Checks["merge-window"]; uint64(check.CheckRunID) != tc.id || check.MergeWindow != tc.marked {
				t.Fatalf("later observation left %+v; want run %d marked %v", check, tc.id, tc.marked)
			}
		})
	}
}

func TestARunsAppAloneMovesNeitherSettlementNorQuietPeriod(t *testing.T) {
	conn, cleanup := connectNATS(t)
	defer cleanup()
	fake := verifyFake()
	s := openVerifyingStore(t, conn, fake)
	writer := dispatchWriter(t, conn, WithWriterClock(stampsOn(fake)))
	run := recordRunsCheck("build", 1, "completed", "success", "2026-11-22T00:05:00Z")
	if err := s.Record(t.Context(), run); err != nil {
		t.Fatalf("record the run: %v", err)
	}
	st, _ := recordRunsStored(t, s)
	claimed, ok, err := s.ClaimSettlement(verifyRecordKey, st.Hash(), st.Generation, fake.Now().UnixMilli(), 0)
	if err != nil || !ok {
		t.Fatalf("claim the head: %v, %v", ok, err)
	}
	h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
	putRecord(t, s, h, func(st *State) {
		*st = claimed
		st.Claim.ID = "holder-identity"
		st.SettledHash = st.Hash()
	})
	before, revision := recordRunsStored(t, s)
	fake.Advance(time.Minute)
	run.AppID = "15368"
	if changed, err := writer.RecordRuns(t.Context(), []contracts.CIObservation{run}); err != nil || !changed {
		t.Fatalf("restore the App: changed %v, %v", changed, err)
	}
	after, written := recordRunsStored(t, s)
	if written <= revision || after.Checks["build"].AppID != run.AppID {
		t.Fatalf("the App was not written: revision %d -> %d, check %+v", revision, written, after.Checks["build"])
	}
	if after.Generation != before.Generation || !reflect.DeepEqual(after.Claim, before.Claim) || after.LastEventAt != before.LastEventAt || after.SettledHash != before.SettledHash || after.Hash() != before.Hash() {
		t.Fatalf("restoring the App moved settlement or quiet period: before %+v, after %+v", before, after)
	}
}

func TestOnlyRearmingChangesClearTheSettledHash(t *testing.T) {
	for _, tc := range []struct {
		name   string
		clears bool
	}{
		{"a new check run", true},
		{"a changed check run", true},
		{"a check run newer in the same state", true},
		{"a suite in a new state", true},
		{"a suite newer in the same state", true},
		{"a status in a new state", true},
		{"a new status context", true},
		{"a suite listing alone", false},
		{"a status newer in the same state", false},
		{"a runs App alone", false},
		{"a verify answer", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			fake := verifyFake()
			s := openVerifyingStore(t, conn, fake)
			writer := dispatchWriter(t, conn, WithWriterClock(stampsOn(fake)))
			h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
			run := recordRunsCheck("build", 1, "completed", "success", "2026-11-22T00:05:00Z")
			putRecord(t, s, h, func(st *State) {
				st.Checks = map[string]Check{"build": {Name: run.CheckName, CheckRunID: 1, URL: run.URL, Status: run.Status, Conclusion: run.Conclusion, ObservedAt: run.ObservedAt}}
				st.Suites = map[string]Suite{"suite": {ID: "suite", AppID: "15368", Status: "completed", Conclusion: "success", ObservedAt: "2026-11-22T00:05:00Z"}}
				st.Statuses = map[string]Status{"ci/x": {Context: "ci/x", State: "success", CreatedAt: "2026-11-22T00:05:00Z"}}
				st.LastEventAt = fake.Now().UnixMilli()
				st.SettledEmitted = true
				st.SettledHash = st.Hash()
			})
			before, _ := recordRunsStored(t, s)
			fake.Advance(time.Second)
			suite := suiteObservation(h, "suite", "15368", "completed", "success", "2026-11-22T00:05:00Z")
			switch tc.name {
			case "a new check run", "a changed check run", "a check run newer in the same state", "a runs App alone":
				switch tc.name {
				case "a new check run":
					run = recordRunsCheck("lint", 2, "completed", "success", "2026-11-22T00:06:00Z")
				case "a changed check run":
					run.Conclusion = "failure"
				case "a check run newer in the same state":
					run.ObservedAt = "2026-11-22T00:06:00Z"
				case "a runs App alone":
					run.AppID = "15368"
				}
				if changed, err := writer.RecordRuns(t.Context(), []contracts.CIObservation{run}); err != nil || !changed {
					t.Fatalf("record the run: changed %v, %v", changed, err)
				}
			case "a suite in a new state", "a suite newer in the same state", "a suite listing alone":
				switch tc.name {
				case "a suite in a new state":
					suite.Conclusion = "failure"
				case "a suite newer in the same state":
					suite.ObservedAt = "2026-11-22T00:06:00Z"
				case "a suite listing alone":
					suite.SuiteListsNoPullRequest = true
				}
				if changed, err := writer.RecordSuite(t.Context(), suite); err != nil || !changed {
					t.Fatalf("record the suite: changed %v, %v", changed, err)
				}
			case "a status in a new state", "a new status context", "a status newer in the same state":
				status := h.status("ci/x", "success", "2026-11-22T00:06:00Z")
				if tc.name == "a status in a new state" {
					status.State = "failure"
				} else if tc.name == "a new status context" {
					status.Context = "ci/y"
				}
				if changed, err := writer.RecordStatus(t.Context(), status); err != nil || !changed {
					t.Fatalf("record the status: changed %v, %v", changed, err)
				}
			case "a verify answer":
				answer(t, writer, 1, s)
			default:
				t.Fatalf("unknown row %q", tc.name)
			}
			after, _ := recordRunsStored(t, s)
			if tc.clears {
				if after.SettledHash != "" || after.SettledEmitted || after.Generation != before.Generation+1 || after.LastEventAt != fake.Now().UnixMilli() {
					t.Fatalf("the change did not re-arm and clear settled_hash: before %+v, after %+v", before, after)
				}
			} else if after.SettledHash != before.SettledHash || !after.SettledEmitted || after.Generation != before.Generation || after.LastEventAt != before.LastEventAt {
				t.Fatalf("the non-rearming write moved settlement or quiet period: before %+v, after %+v", before, after)
			}
		})
	}
}

// A coalesced failure and success restore the snapshot before sealRecord compares it with the
// stored hash. Each observation must clear SettledHash even when that final comparison sees no
// change. The held write restores only an ordinary run's App, so it cannot clear the hash first.
func TestACoalescedReturnToTheSameSnapshotClearsTheSettledHash(t *testing.T) {
	for _, kind := range []string{"a check conclusion", "a suite conclusion", "a commit status"} {
		t.Run(kind, func(t *testing.T) {
			conn, cleanup := connectNATS(t)
			defer cleanup()
			s, kv := wrapStore(t, conn, 0)
			onStandingFake(s)
			h := head{recordRunsOwner, recordRunsRepo, recordRunsNumber, recordRunsSHA}
			run := recordRunsCheck("build", 1, "completed", "success", "2026-11-22T00:05:00Z")
			suite := suiteObservation(h, "suite", "15368", "completed", "success", run.ObservedAt)
			putRecord(t, s, h, func(st *State) {
				st.Checks = map[string]Check{"build": {Name: run.CheckName, CheckRunID: 1, URL: run.URL, Status: run.Status, Conclusion: run.Conclusion, ObservedAt: run.ObservedAt}}
				st.Suites = map[string]Suite{"suite": {ID: suite.SuiteID, AppID: suite.AppID, Status: suite.Status, Conclusion: suite.Conclusion, ObservedAt: suite.ObservedAt}}
				st.Statuses = map[string]Status{"ci/x": {Context: "ci/x", State: "success", CreatedAt: run.ObservedAt}}
				st.LastEventAt = s.clock.Now().Add(-time.Minute).UnixMilli()
				st.SettledEmitted = true
				st.SettledHash = st.Hash()
			})
			before := getRecord(t, s, h.key())
			if !before.state.SettledEmitted || before.state.SettledHash != before.state.Hash() {
				t.Fatalf("the seed must be settled at its snapshot: %+v", before.state)
			}
			run.AppID = "15368"
			entered, release := kv.holdNextWrite()
			batch := newCalls(t, s, kv, h.key(), 3, func(i int) error {
				if i == 0 {
					_, err := s.recordRuns(t.Context(), []contracts.CIObservation{run})
					return err
				}
				conclusion := []string{"failure", "success"}[i-1]
				switch kind {
				case "a check conclusion":
					observation := run
					observation.Conclusion = conclusion
					return s.Record(t.Context(), observation)
				case "a suite conclusion":
					observation := suite
					observation.Conclusion = conclusion
					return s.RecordSuite(t.Context(), observation)
				case "a commit status":
					at := []string{"2026-11-22T00:06:00Z", "2026-11-22T00:07:00Z"}[i-1]
					_, err := s.recordStatus(t.Context(), h.status("ci/x", conclusion, at))
					return err
				default:
					return fmt.Errorf("unknown coalesced kind %q", kind)
				}
			})
			batch.behind(entered, 3)
			release()
			requireNoErrors(t, "the held App restoration and coalesced return", batch.wait("the held App restoration and coalesced return"))
			writes := kv.states(h.key())
			if len(writes) != 2 {
				t.Fatalf("got %d writes, want the App restoration followed by one coalesced failure and success", len(writes))
			}
			restored := writes[0]
			if restored.Checks["build"].AppID != run.AppID || restored.Hash() != before.state.Hash() ||
				restored.SettledHash != before.state.SettledHash || !restored.SettledEmitted ||
				restored.Generation != before.state.Generation || restored.LastEventAt != before.state.LastEventAt {
				t.Fatalf("the held App-only write moved settlement or quiet period: before %+v, restored %+v", before.state, restored)
			}
			after := getRecord(t, s, h.key())
			if after.revision <= before.revision || after.state.Hash() != before.state.Hash() || after.state.Checks["build"].AppID != run.AppID {
				t.Fatalf("the durable record did not restore the original snapshot with its App: before %+v, after %+v", before, after)
			}
			if after.state.SettledHash != "" || after.state.SettledEmitted ||
				after.state.Generation != before.state.Generation+1 || after.state.LastEventAt != s.clock.Now().UnixMilli() {
				t.Fatalf("the coalesced return did not re-arm and clear settled_hash: before %+v, after %+v", before.state, after.state)
			}
		})
	}
}

func TestSealRecordClearsSettledHashWhenAnExistingSnapshotMoves(t *testing.T) {
	for _, tc := range []struct {
		name                             string
		existing, moved, generationMoved bool
	}{
		{"a moved snapshot advances the generation", true, true, false},
		{"a moved snapshot keeps an already advanced generation", true, true, true},
		{"an unchanged snapshot keeps its settled hash", true, false, false},
		{"a new record keeps its fields", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := State{Owner: recordRunsOwner, Repo: recordRunsRepo, Number: recordRunsNumber, SHA: recordRunsSHA, Generation: 7, Checks: map[string]Check{"build": {Name: "build", CheckRunID: 1, Status: "completed", Conclusion: "success"}}}
			hash := st.Hash()
			st.SettledHash = hash
			if tc.moved {
				delete(st.Checks, "build")
			}
			if tc.generationMoved {
				st.Generation++
			}
			raw, err := sealRecord(verifyRecordKey, &st, tc.existing, hash, 7)
			if err != nil {
				t.Fatalf("seal the record: %v", err)
			}
			var written State
			if err := json.Unmarshal(raw, &written); err != nil {
				t.Fatalf("decode the sealed record: %v", err)
			}
			wantHash, wantGeneration := hash, uint64(7)
			if tc.existing && tc.moved {
				wantHash, wantGeneration = "", 8
			}
			if written.SettledHash != wantHash || written.Generation != wantGeneration {
				t.Fatalf("sealed hash %q, generation %d; want %q, %d", written.SettledHash, written.Generation, wantHash, wantGeneration)
			}
		})
	}
}

func TestRecordFieldsLeaveEveryRunInTheSnapshot(t *testing.T) {
	st := State{Checks: map[string]Check{
		"build":        {Name: "build", CheckRunID: 1, Status: "completed", Conclusion: "success"},
		"merge-window": {Name: "merge-window", CheckRunID: 2, Status: "completed", Conclusion: "failure"},
	}}
	before := st.Hash()
	for name, check := range st.Checks {
		check.AppID, check.MergeWindow = "5341305", true
		st.Checks[name] = check
	}
	st.Claim = &SettlementClaim{ID: "holder-identity"}
	st.SettledHash = before
	if st.Hash() != before {
		t.Fatal("the new record fields moved the snapshot")
	}
	delete(st.Checks, "merge-window")
	if st.Hash() == before {
		t.Fatal("the snapshot left a marked merge-window run out")
	}
}
