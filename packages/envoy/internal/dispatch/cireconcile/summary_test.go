package cireconcile

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/testwait"
)

var errUnexpectedSettlement = errors.New("unexpected settlement")

type scheduledRecord struct {
	revision uint64
	kind     string
	pass     uint64
}

// summaryWitness receives actual scheduling decisions from the real summary loop. Publish still
// goes through the real bus.
type summaryWitness struct {
	mu        sync.Mutex
	records   map[string]scheduledRecord
	completed uint64
	// ended is closed by the end of the summary loop's pass running now, or of the next one to run
	// when none is, and is then replaced by the next pass's (passEnd): what driveLoop waits on.
	ended chan struct{}
}

var _ cistore.SummaryObserver = (*summaryWitness)(nil)

func (p *summaryWitness) SummaryScheduled(key string, revision uint64, kind string) {
	p.mu.Lock()
	p.records[key] = scheduledRecord{revision: revision, kind: kind, pass: p.completed + 1}
	p.mu.Unlock()
}

func (p *summaryWitness) SummaryPassEnded() {
	p.mu.Lock()
	p.completed++
	close(p.ended)
	p.ended = make(chan struct{})
	p.mu.Unlock()
}

// passEnd is the channel the end of the summary loop's pass running now closes, or, when none is
// running, the end of the next pass to run.
func (p *summaryWitness) passEnd() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ended
}

func (p *summaryWitness) record(key string) (scheduledRecord, bool, uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.records[key]
	return r, ok, p.completed
}

// decidedOn reports whether note, the summary loop's last decision on a key, was made on the
// record the bucket holds at revision, by a pass that has completed (completed is the witness's
// count of them): the decision names the revision of the row the loop decided on, and a decision
// on an earlier revision, or one whose pass is still running, says nothing of what the loop does
// with the record the bucket holds.
func decidedOn(note scheduledRecord, completed, revision uint64) bool {
	return note.revision == revision && completed >= note.pass
}

// noSettlementAt covers every durable SHA on the pull request's subject, as the subscription
// does. It waits for completed, matching decisions and rejects transient debounce/claim waits.
// An acknowledged key listing witnesses an empty subject. Transport errors are failures.
func (h *harness) noSettlementAt(sub *nats.Subscription, why, owner, repo, number string) {
	h.t.Helper()
	if _, err := h.waitForNoSettlement(sub, why, owner, repo, number); err != nil {
		h.t.Fatal(err)
	}
}

// subjectRecords is every CI record the bucket holds under one pull request's subject, with its
// value, read through bus.KeyValue.HeldEntries on the harness's one handle on the bucket (ci): the
// keys come from the stream's own list of its subjects, which names a key another client writes
// again while the list is read, where nats.go's Keys can leave it out, and a key left out is a key
// the witness never judges; a key whose newest message is a delete or purge marker holds no
// record, and the answer leaves it out. It is the witness's one source of keys.
func (h *harness) subjectRecords(owner, repo, number string) ([]nats.KeyValueEntry, error) {
	h.t.Helper()
	keys := cistore.Key(owner, repo, number, "") + ">"
	_, records, err := h.ci.HeldEntries(h.giveUp, keys)
	if err != nil {
		return nil, fmt.Errorf("list the CI records %s: %w", keys, err)
	}
	return records, nil
}

// waitForNoSettlement returns the keys whose matching, completed decisions it judged. The
// regression test checks this evidence even if an unwanted settlement is already queued. It
// judges the subject's records (judgeSubject) again at once after each move of the summary loop's
// clock, and at the shared wait's pace after a move that found nothing to move: each reading that
// is not decisive moves that clock on to the next moment the loop arms within a debounce and a
// tick (drivenUntil), since the loop runs a pass only when its clock is moved, so a record still
// in its debounce, or one the loop has not looked at since it changed, is decided only once the
// witness moves it.
func (h *harness) waitForNoSettlement(sub *nats.Subscription, why, owner, repo, number string) ([]string, error) {
	h.t.Helper()
	prefix := cistore.Key(owner, repo, number, "")
	var judged []string
	var failure error
	drivenUntil(h, why+": decisive passes of the summary loop for "+prefix, func() (string, bool) {
		var keys []string
		var decisive bool
		judged, keys, decisive, failure = h.judgeSubject(why, owner, repo, number)
		if failure != nil {
			return failure.Error(), true
		}
		if decisive {
			failure = h.queuedSettlementError(sub, why)
			return fmt.Sprintf("decisive decisions of %v", judged), true
		}
		return fmt.Sprintf("no decisive passes; keys %v, judged %v", keys, judged), false
	})
	return judged, failure
}

// judgeSubject reads every record under the pull request's subject once (subjectRecords) and the
// summary loop's last decision of each, and returns the keys whose matching, completed decisions
// it judged, every key it read, and whether those decisions are decisive: every key has one, from
// a pass that has completed, made on the record at the revision the bucket holds, and none of them
// a transient debounce or claim wait. A judged attempt is an unexpected settlement, and a
// transport or decode failure or an unknown decision is an error.
func (h *harness) judgeSubject(why, owner, repo, number string) (judged, keys []string, decisive bool, err error) {
	h.t.Helper()
	records, err := h.subjectRecords(owner, repo, number)
	if err != nil {
		return nil, nil, false, fmt.Errorf("%s: %w", why, err)
	}
	decisive = true
	for _, entry := range records {
		key := entry.Key()
		keys = append(keys, key)
		note, reported, completed := h.summary.record(key)
		if !reported {
			decisive = false
			continue
		}
		var durable cistore.State
		if err := json.Unmarshal(entry.Value(), &durable); err != nil {
			return judged, keys, false, fmt.Errorf("%s: decode CI record %s: %w", why, key, err)
		}
		if !decidedOn(note, completed, entry.Revision()) {
			decisive = false
			continue
		}
		judged = append(judged, key)
		switch note.kind {
		case "attempt":
			return judged, keys, false, fmt.Errorf("%s: the summary loop scheduled a settlement of the durable record: %+v: %w", why, durable, errUnexpectedSettlement)
		case "debounce", "claim":
			decisive = false
		case "verify", "idle", "not-ready", "retry", "held", "stuck":
			// A matching decision from a completed pass cannot publish without new evidence.
		default:
			return judged, keys, false, fmt.Errorf("%s: unknown scheduler verdict %q", why, note.kind)
		}
	}
	return judged, keys, decisive, nil
}

// queuedSettlementError is the absence witness's last reading, made once the summary loop's
// decisions are decisive: an error where a settlement waits on sub once the bus has delivered
// every message published before the flush, and nil where none does.
func (h *harness) queuedSettlementError(sub *nats.Subscription, why string) error {
	h.t.Helper()
	if err := h.bus.Conn.FlushWithContext(h.natsGiveUp); err != nil {
		return fmt.Errorf("%s: flush the settlement subscription: %w", why, err)
	}
	pending, _, err := sub.Pending()
	if err != nil {
		return fmt.Errorf("%s: read pending settlements: %w", why, err)
	}
	if pending != 0 {
		return fmt.Errorf("%s: %d settlements were published, want none: %w", why, pending, errUnexpectedSettlement)
	}
	return nil
}

func TestTheAbsenceWitnessRejectsAnotherSHAOnTheSamePullRequestSubject(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	settlements := h.subscribe()
	first := checkRun(1, "first-ci", "completed", "success", otherApp, "2026-11-05T03:01:00Z")
	h.post("check_run", webhookFor("check_run", first, 7), "subject-first")
	if got := h.settlement(settlements, "the original SHA"); got.SHA != headSHA {
		t.Fatalf("original settlement SHA=%s, want %s", got.SHA, headSHA)
	}
	h.settledRecord()

	other := head(8)
	second := runAt(other, 2, "second-ci", "completed", "success", "2026-11-05T03:02:00Z")
	h.post("check_run", webhookFor("check_run", second, 7), "subject-second")
	if state, _ := h.recordAt(gitHubRepository, 7, other.sha); state == nil {
		t.Fatal("the webhook did not create the second durable SHA on the same pull request")
	}
	// The second SHA's settlement waits on the subscription before the witness reads the subject,
	// so only the judged-key evidence tells a witness of the whole subject from one that judges one
	// commit. The summary loop publishes it only as its clock moves, so each try that finds none
	// moves it on.
	drivenUntil(h, "the second SHA's queued settlement before the absence assertion", func() (int, bool) {
		pending, _, err := settlements.Pending()
		if err != nil {
			t.Fatal(err)
		}
		return pending, pending > 0
	})
	judged, err := h.waitForNoSettlement(settlements, "the whole PR subject", gitHubOwner, gitHubName, pullNumber)
	if key := cistore.Key(gitHubOwner, gitHubName, pullNumber, other.sha); !slices.Contains(judged, key) {
		t.Fatalf("the subject-wide assertion judged keys %v and returned %v, want it to include the second SHA %s", judged, err, key)
	}
	if !errors.Is(err, errUnexpectedSettlement) {
		t.Fatalf("the subject-wide assertion returned %v, want the second SHA's unexpected settlement", err)
	}
	if got := h.settlement(settlements, "the second SHA detected by the witness"); got.SHA != other.sha {
		t.Fatalf("detected settlement SHA=%s, want %s", got.SHA, other.sha)
	}
}

// whileWrittenAgain runs reads while another client writes key of the CI bucket again, with the
// bytes the bucket holds for it, in a loop on a goroutine of its own: the writes under which
// nats.go's Keys can leave a key out of a listing. The writes stop once reads returns or ends the
// test, and their goroutine's end is waited for. It fails the test where a write failed, and where
// no write landed while reads ran, since those reads then raced nothing.
func (h *harness) whileWrittenAgain(key string, reads func()) {
	h.t.Helper()
	stored, err := h.ci.Get(key)
	if err != nil {
		h.t.Fatalf("read %s: %v", key, err)
	}
	value := stored.Value()
	stop := make(chan struct{})
	ended := make(chan error, 1)
	var landed atomic.Uint64
	go func() {
		for {
			select {
			case <-stop:
				ended <- nil
				return
			default:
			}
			if _, err := h.ci.Put(key, value); err != nil {
				ended <- fmt.Errorf("write %s again after %d writes: %w", key, landed.Load(), err)
				return
			}
			landed.Add(1)
		}
	}()
	defer func() {
		close(stop)
		if err := testwait.Receive(h.t, "the end of the writes of "+key, ended); err != nil {
			h.t.Error(err)
		}
	}()
	before := landed.Load()
	reads()
	if landed.Load() == before {
		h.t.Fatalf("no write of %s landed while the reads ran", key)
	}
}

// The witness lists every record under the pull request's subject while another client writes one
// of them again, as the summary loop does as it settles a record: nats.go's Keys can leave such a
// key out, and the witness judges no key it does not list. Both records are settled first, and the
// record is written again with the bytes the bucket holds for it, so the summary loop finds nothing
// changed and writes nothing of its own beside the test's writes.
func TestTheWitnessListsAKeyWrittenAgainWhileItLists(t *testing.T) {
	t.Parallel()
	h := newHarness(t, verdictAppID)
	first := checkRun(1, "first-ci", "completed", "success", otherApp, "2026-11-05T03:01:00Z")
	h.post("check_run", webhookFor("check_run", first, 7), "subject-first")
	other := head(8)
	second := runAt(other, 2, "second-ci", "completed", "success", "2026-11-05T03:02:00Z")
	h.post("check_run", webhookFor("check_run", second, 7), "subject-second")
	for _, sha := range []string{headSHA, other.sha} {
		// The summary loop settles a record only as its clock moves, so each read that finds the
		// record unsettled moves it on.
		drivenUntil(h, "the settled CI record of "+sha, func() (*cistore.State, bool) {
			state, _ := h.recordAt(gitHubRepository, 7, sha)
			return state, state != nil && state.SettledEmitted && state.Claim == nil
		})
	}
	rewritten := cistore.Key(gitHubOwner, gitHubName, pullNumber, other.sha)
	want := []string{cistore.Key(gitHubOwner, gitHubName, pullNumber, headSHA), rewritten}

	h.whileWrittenAgain(rewritten, func() {
		for call := range 100 {
			records, err := h.subjectRecords(gitHubOwner, gitHubName, pullNumber)
			if err != nil {
				t.Fatalf("call %d of the witness's listing: %v", call, err)
			}
			listed := make([]string, 0, len(records))
			for _, entry := range records {
				listed = append(listed, entry.Key())
			}
			for _, key := range want {
				if !slices.Contains(listed, key) {
					t.Fatalf("call %d of the witness's listing left out %s, a record the bucket holds: it listed %v", call, key, listed)
				}
			}
		}
	})
}
