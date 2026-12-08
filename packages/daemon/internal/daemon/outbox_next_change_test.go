package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// Each kind of status row makes its write through one client call, and only the todo that starts a
// next change goes on the marked route (dispatch.Client.SetStatusMarked), which stores the row's
// UUID on the write's own event: every other kind writes on PATCH (SetStatusAt), and the hand-over
// through its own write (HandOver). The kinds are read from record.StatusRowKinds, so a kind added
// there is asked too, and is held to PATCH until this test says otherwise.
func TestOnlyANextChangesTodoGoesOnTheMarkedRoute(t *testing.T) {
	t.Parallel()
	for _, kind := range record.StatusRowKinds {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			client, _ := runStatusRowOfKind(t, kind)

			type calls struct{ marked, patched, handedOver int }
			want := calls{patched: 1}
			switch kind {
			case record.NextChangeStatusRow:
				want = calls{marked: 1}
			case record.HandOverStatusRow:
				want = calls{handedOver: 1}
			}
			if got := (calls{len(client.markedWrites), len(client.statuses), len(client.handOvers)}); got != want {
				t.Fatalf("the write of a %q row made %d marked writes, %d PATCH writes and %d hand-overs, want %d, %d and %d",
					kind, got.marked, got.patched, got.handedOver, want.marked, want.patched, want.handedOver)
			}
		})
	}
}

// runStatusRowOfKind runs, through execute, one row of kind as its constructor builds it, set up so
// that its run writes: an ordinary move; a person's handover whose label stands; a re-assert of a
// session's write that no event followed; a hand-over of a child whose tree's linger stands; a close
// of no generation; and a next change's todo of an issue recorded on its next change. A kind it does
// not name runs as a row of that kind and a status pair. It answers the stand-in Dispatch the run
// wrote to, which answers one marked write as landed and refuses any other, and the run's store.
func runStatusRowOfKind(t *testing.T, kind record.StatusRowKind) (*outboxDispatch, *store.Pool) {
	t.Helper()
	const root, key = "LEGION-207", "LEGION-208"
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	member := record.Issue{Key: key, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: "LEGION",
		Tree: key, Title: key, Phase: phase.Implementing, Generation: 1, Status: "in_progress"}
	shown := dispatch.Issue{Key: key, Status: "in_progress", LastSeq: 4}
	payload := record.StatusWrite{Kind: kind, Status: "testing", ObservedStatus: "in_progress"}
	var fence *record.Handover
	switch kind {
	case record.OrdinaryStatusRow:
		payload = record.OrdinaryStatusWrite("testing", "in_progress", "")
	case record.PersonHandoverStatusRow:
		payload = record.PersonHandoverStatusWrite("todo", "triage")
		shown.Status, shown.Labels, shown.HandedOver = "triage", []string{dispatch.LegionLabel}, true
	case record.ReassertStatusRow:
		payload = record.ReassertStatusWrite("in_progress", "done", shown.LastSeq)
		shown.Status = "done"
	case record.HandOverStatusRow:
		until := time.Now().Add(time.Hour)
		parent := root
		member.Tree, member.Parent = root, &parent
		putOutboxIssue(t, pool, records, record.Issue{Key: root, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets",
			Project: "LEGION", Tree: root, Title: root, Phase: phase.Done, Generation: 3, Status: "done", LingerUntil: &until})
		// The fence names the child, so it is kept once the child's record is (below).
		fence = &record.Handover{Issue: key, Tree: root, Generation: 3}
		payload = record.HandOverStatusWrite("todo", "in_progress", root, 3)
		shown.Labels = []string{"repo:x"}
	case record.CloseStatusRow:
		payload = record.CloseStatusWrite("done", "in_progress", "", 0)
	case record.NextChangeStatusRow:
		payload = record.NextChangeStatusWrite("todo", "testing")
		shown.Status = "testing"
		member.Phase, member.Generation, member.NextChange, member.Status = phase.Admitted, 2, 2, "todo"
	}
	putOutboxIssue(t, pool, records, member)
	if fence != nil {
		if err := store.Transact(context.Background(), pool, func(ctx context.Context, tx pgx.Tx) error {
			return records.PutHandover(ctx, tx, *fence)
		}); err != nil {
			t.Fatalf("keep the hand-over's fence: %v", err)
		}
	}
	client := &outboxDispatch{issue: shown, eventLog: []json.RawMessage{}, markedAnswers: []markedAnswer{{landed: true}}}
	runner := &outbox{pool: pool, records: records, dispatch: client, log: quietLogger(), now: time.Now}
	row := leasedOutboxRow(t, pool, records, mustOutboxRow(t, key, payload, time.Now()))
	if err := runner.execute(context.Background(), row); err != nil {
		t.Fatalf("run the %q row: %v", kind, err)
	}
	return client, pool
}

// The todo that starts a next change settles every answer its marked write can meet, one subtest
// for each state the row can run in and each answer: no identity is kept for a write never sent,
// each request's identity is committed before it goes, the row's UUID is made once and goes on
// every request, a request after one whose outcome is unknown goes only once the events after that
// request's sequence settled it, an answer that settles nothing goes back as an error that carries
// no Dispatch code (so the permanent-refusal rule retries it), the router's 404 is written on PATCH
// at once, and the outbox deletes no identity.
func TestANextChangesTodoSettlesEachAnswerOfItsMarkedWrite(t *testing.T) {
	t.Parallel()
	lost := errors.New("call Dispatch POST /api/v2/issues/LEGION-208/status-writes: read tcp: connection reset by peer")
	refused := func(status int, code string) error {
		return &dispatch.Error{Status: status, Code: code, Message: "refused " + code, Echoed: true}
	}
	issueChanged := refused(http.StatusConflict, "ISSUE_CHANGED")
	keyCommitted := refused(http.StatusConflict, dispatch.IdempotencyKeyCommitted)
	notServed := routerNotFound(t)

	t.Run("O1 no identity, the write lands", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{landed: true})
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7})
		r.wantIdentity(7, 0)
		r.wantPatches()
		r.wantAfters()
	})

	t.Run("O2 no identity, an answer that settles nothing", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "no answer", err: lost},
			{name: "a 5xx", err: &dispatch.Error{Status: http.StatusBadGateway, Message: "bad gateway"}},
			{name: "a 2xx that names no key", err: &dispatch.Error{Status: http.StatusOK,
				Message: "Dispatch's 200 OK answer named no key back, so it is no answer of the keyed layer"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				r := newNextChangeRig(t, markedAnswer{err: tc.err})
				r.wantRetried(r.run())
				r.wantMarked(requestAt{seq: 7})
				r.wantIdentity(7, 0)
				r.wantPatches()
			})
		}
	})

	t.Run("O3 an identity whose write landed, no request", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost, landed: true})
		r.wantRetried(r.run())
		// A person sets the issue back to the status the row observed after its todo landed, so
		// only the row's identity says that its write is done.
		r.personWrites("testing")
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7})
		r.wantAfters(7)
		r.wantPatches()
		r.wantIdentity(7, 0)
		r.wantLogged(nextChangeLandedLine, 1)
	})

	t.Run("O4 an open identity, the request again at its sequence under its key", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{landed: true})
		r.wantRetried(r.run())
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7}, requestAt{seq: 7})
		r.wantAfters(7)
		r.wantPatches()
		r.wantIdentity(7, 0)
	})

	t.Run("O5 a dead identity with Dispatch at todo, no request", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost})
		r.wantRetried(r.run())
		r.personWrites("todo")
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7})
		r.wantAfters()
		r.wantPatches()
		r.wantIdentity(7, 0)
		r.wantLogged(outboxAlreadyAtLine, 1)
	})

	t.Run("O6 a dead identity still wanted, the request at the fresh read", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{landed: true})
		r.wantRetried(r.run())
		r.personComments()
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7}, requestAt{seq: 8})
		r.wantAfters(7)
		r.wantPatches()
		r.wantIdentity(8, 0)
	})

	t.Run("O7 ISSUE_CHANGED", func(t *testing.T) {
		t.Parallel()
		t.Run("the row's earlier request landed", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{err: issueChanged})
			r.wantRetried(r.run())
			r.retry()
			// The first request, which got no answer, commits while the second goes, which
			// Dispatch then refuses at the sequence the first moved.
			r.atMarked = func(n int) {
				if n == 2 {
					r.rowsWriteLands()
				}
			}
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7}, requestAt{seq: 7})
			r.wantAfters(7, 7)
			r.wantPatches()
			r.wantLogged(nextChangeLandedLine, 1)
		})
		t.Run("another writer's event and the write still wanted, the next request at the read after it", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: issueChanged}, markedAnswer{landed: true})
			r.atMarked = func(n int) {
				if n == 1 {
					r.personComments()
				}
			}
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7}, requestAt{seq: 8})
			r.wantAfters(7)
			r.wantPatches()
			r.wantIdentity(8, 0)
		})
		t.Run("a person's todo", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: issueChanged})
			r.atMarked = func(int) { r.personWrites("todo") }
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches()
			r.wantLogged("outbox status write found Dispatch already at its status after the issue changed under it", 1)
		})
		t.Run("a person's move", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: issueChanged})
			r.atMarked = func(int) { r.personWrites("backlog") }
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches()
			r.wantLogged("outbox status write finished without writing: its issue was moved to another status after the row read it", 1)
		})
		t.Run("a change under each of the row's reads", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: issueChanged}, markedAnswer{err: issueChanged}, markedAnswer{err: issueChanged})
			r.atMarked = func(int) { r.personComments() }
			r.wantRetried(r.run())
			r.wantMarked(requestAt{seq: 7}, requestAt{seq: 8}, requestAt{seq: 9})
			r.wantAfters(7, 8, 9)
			r.wantPatches()
			r.wantIdentity(9, 0)
		})
	})

	t.Run("O8 KEY_IN_FLIGHT, an error with no code and the next run reads the events first", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: refused(http.StatusConflict, dispatch.IdempotencyKeyInFlight)})
		r.wantRetried(r.run())
		// The request in flight commits, and a person sets the issue back to testing after it.
		r.rowsWriteLands()
		r.personWrites("testing")
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7})
		r.wantAfters(7)
		r.wantPatches()
		r.wantIdentity(7, 0)
	})

	t.Run("O9 KEY_COMMITTED", func(t *testing.T) {
		t.Parallel()
		t.Run("the write landed", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: keyCommitted, landed: true})
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches()
			r.wantLogged(nextChangeLandedLine, 1)
		})
		t.Run("events after its sequence, none the row's", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: keyCommitted}, markedAnswer{landed: true})
			r.atMarked = func(n int) {
				if n == 1 {
					r.personComments()
				}
			}
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7}, requestAt{seq: 8})
			r.wantAfters(7)
			r.wantPatches()
			r.wantIdentity(8, 0)
		})
		t.Run("no event after its sequence", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: keyCommitted})
			r.wantRetried(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches()
			r.wantIdentity(7, 0)
		})
	})

	t.Run("O10 the router's 404", func(t *testing.T) {
		t.Parallel()
		t.Run("no event after its sequence, PATCH at it", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: notServed})
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches(7)
			r.wantIdentity(7, 0)
			r.wantLogged(outboxRouterNotFoundLine, 1)
		})
		t.Run("the row's earlier request landed", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{err: notServed})
			r.wantRetried(r.run())
			r.retry()
			// The first request commits on a build that serves the route while the second meets
			// one that does not, as two builds serve one database during a rolling deploy.
			r.atMarked = func(n int) {
				if n == 2 {
					r.rowsWriteLands()
				}
			}
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7}, requestAt{seq: 7})
			r.wantAfters(7, 7)
			r.wantPatches()
			r.wantLogged(nextChangeLandedLine, 1)
		})
		t.Run("another writer's event, PATCH at the read after it", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: notServed})
			r.atMarked = func(int) { r.personComments() }
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(7)
			r.wantPatches(8)
			r.wantLogged(outboxRouterNotFoundLine, 1)
		})
	})

	t.Run("O11 an unanswered request, then the router's 404 and no event after it, PATCH at its sequence with no wait", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{err: notServed})
		r.wantRetried(r.run())
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7}, requestAt{seq: 7})
		r.wantAfters(7, 7)
		r.wantPatches(7)
		r.wantIdentity(7, 0)
	})

	t.Run("O12 a permanent refusal, finished refused with the architect told and the identity kept", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: refused(http.StatusConflict, "ISSUE_CLOSED")})
		err := r.run()
		if err == nil || !permanentRefusal(r.row, err) {
			t.Fatalf("the run = %v, want Dispatch's permanent refusal, which the outbox finishes refused", err)
		}
		if r.rowLeft() {
			t.Fatalf("outbox row %d stands, want it finished refused", r.row.ID)
		}
		if told := r.notices(); len(told) != 1 || told[0].Kind != "message-refused" || told[0].Role != claim.RoleArchitect {
			t.Fatalf("notices = %+v, want the architect's one message-refused notice", told)
		}
		r.wantMarked(requestAt{seq: 7})
		r.wantPatches()
		r.wantIdentity(7, 0)
	})

	t.Run("O13 the row dropped or leased by another lane before its write, no request", func(t *testing.T) {
		t.Parallel()
		for _, tc := range []struct{ name, change string }{
			{name: "dropped", change: "delete from outbox where id = $1"},
			{name: "leased by another lane", change: "update outbox set lease_token = 'another-lane' where id = $1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				r := newNextChangeRig(t)
				// The change comes after the row read its lease under the issue's lock and before
				// its write: the issue read between them.
				r.client.issueRead = func() {
					if _, err := r.pool.Exec(context.Background(), tc.change, r.row.ID); err != nil {
						t.Errorf("change outbox row %d: %v", r.row.ID, err)
					}
				}
				if err := r.run(); err != nil {
					t.Fatalf("the run = %v, want the row finished with no request", err)
				}
				r.wantMarked()
				r.wantPatches()
				if id := r.identity(); id != nil {
					t.Fatalf("the row kept %+v, want no identity for a write never sent", id)
				}
				r.wantLogged("outbox next change's todo finished without writing: its row was dropped, or another lane leased it, before its marked write", 1)
			})
		}
	})

	t.Run("O14 every other kind writes as it did, keeping no identity", func(t *testing.T) {
		t.Parallel()
		for _, kind := range record.StatusRowKinds {
			if kind == record.NextChangeStatusRow {
				continue
			}
			t.Run(string(kind), func(t *testing.T) {
				t.Parallel()
				client, pool := runStatusRowOfKind(t, kind)
				if len(client.markedWrites) != 0 || len(client.afters) != 0 {
					t.Fatalf("a %q row made marked writes %+v and read the events after %v, want neither", kind, client.markedWrites, client.afters)
				}
				var kept int
				if err := pool.QueryRow(context.Background(), "select count(*) from status_write_ids").Scan(&kept); err != nil {
					t.Fatalf("count the identities: %v", err)
				}
				if kept != 0 {
					t.Fatalf("a %q row kept %d identities, want none", kind, kept)
				}
				switch {
				case kind == record.HandOverStatusRow && (len(client.handOvers) != 1 || len(client.statuses) != 0):
					t.Fatalf("the hand-over made hand-overs %v and PATCH writes %v, want its one hand-over", client.handOvers, client.statuses)
				case kind != record.HandOverStatusRow && !slices.Equal(client.statusSeqs, []int64{4}):
					t.Fatalf("a %q row wrote on PATCH at sequences %v, want once, at its read's 4", kind, client.statusSeqs)
				}
			})
		}
	})

	t.Run("O15 Dispatch already at todo on the first read, no request and no identity", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t)
		r.client.issue.Status = "todo"
		r.wantFinished(r.run())
		r.wantMarked()
		r.wantPatches()
		r.wantAfters()
		if id := r.identity(); id != nil {
			t.Fatalf("the row kept %+v, want no identity for a write never sent", id)
		}
		r.wantLogged(outboxAlreadyAtLine, 1)
	})

	t.Run("O16 a lost reply of a write the consumer matched, no second write", func(t *testing.T) {
		t.Parallel()
		r := newNextChangeRig(t, markedAnswer{err: lost, landed: true})
		r.wantRetried(r.run())
		// The consumer meets the write's event and matches it; a person sets the issue back to
		// testing after it, and the event log cannot be read, so only the match can settle it.
		if err := store.Transact(context.Background(), r.pool, func(ctx context.Context, tx pgx.Tx) error {
			return r.records.MatchStatusWrite(ctx, tx, r.writeID(), nextChangeSeq+1)
		}); err != nil {
			t.Fatalf("match the write's event: %v", err)
		}
		r.personWrites("testing")
		r.client.eventsErr = errors.New("Dispatch's event log is not served")
		r.retry()
		r.wantFinished(r.run())
		r.wantMarked(requestAt{seq: 7})
		r.wantAfters()
		r.wantPatches()
		if id := r.identity(); id == nil || id.MatchedSeq != nextChangeSeq+1 {
			t.Fatalf("the identity = %+v, want it kept, matched at %d", id, nextChangeSeq+1)
		}
	})

	t.Run("O17 an attempt settled after an earlier run's PATCH, as the log says, the identity kept", func(t *testing.T) {
		t.Parallel()
		// Each case's first run sends a request that gets no answer; its second meets the
		// router's 404, finds no event after the sequence, and writes on PATCH, whose answer is
		// lost too. Both requests are fenced at that sequence, so at most one of them lands, and
		// the third run's read of the events says which.
		for _, tc := range []struct {
			name string
			// landed is the event the write that landed left at Dispatch's next sequence.
			landed func(*nextChangeRig)
			marked []requestAt
			seq    int64
		}{
			{name: "the marked request landed", landed: (*nextChangeRig).rowsWriteLands,
				marked: []requestAt{{seq: 7}, {seq: 7}}, seq: 7},
			{name: "the PATCH landed", landed: func(r *nextChangeRig) { r.writes("todo", "") },
				marked: []requestAt{{seq: 7}, {seq: 7}, {seq: 9}}, seq: 9},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				r := newNextChangeRig(t, markedAnswer{err: lost}, markedAnswer{err: notServed}, markedAnswer{landed: true})
				r.wantRetried(r.run())
				r.retry()
				r.client.statusErr = lost
				r.wantRetried(r.run())
				r.client.statusErr = nil
				tc.landed(r)
				r.personWrites("testing")
				r.retry()
				r.wantFinished(r.run())
				r.wantMarked(tc.marked...)
				r.wantPatches(7)
				r.wantAfters(7, 7, 7)
				r.wantIdentity(tc.seq, 0)
			})
		}
	})

	t.Run("O18 a refusal that wrote nothing and is not permanent, the retry under the key's next round", func(t *testing.T) {
		t.Parallel()
		for _, refusal := range []error{
			refused(http.StatusForbidden, "LEGION_STATUS_SCOPE_REQUIRED"),
			refused(http.StatusConflict, dispatch.ParentContended),
		} {
			t.Run(refusal.(*dispatch.Error).Code, func(t *testing.T) {
				t.Parallel()
				r := newNextChangeRig(t, markedAnswer{err: refusal}, markedAnswer{landed: true})
				r.wantRetried(r.run())
				r.wantIdentity(7, 1)
				r.retry()
				r.wantFinished(r.run())
				r.wantMarked(requestAt{seq: 7}, requestAt{seq: 7, round: 1})
				r.wantAfters(7)
				r.wantPatches()
				r.wantIdentity(7, 1)
			})
		}
	})

	t.Run("O19 WRITE_ID_TAKEN", func(t *testing.T) {
		t.Parallel()
		writeIDTaken := refused(http.StatusConflict, dispatch.WriteIDTaken)
		t.Run("the event that carries the UUID at or below the request's sequence, the row finishes with no second write", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: writeIDTaken})
			// Dispatch took the row's write at the sequence before the one the row read, and a
			// person's move set the issue back at the read's own. Dispatch judges a request's fence
			// before it finds the UUID taken, so the event that carries the UUID stands at or below
			// the request's sequence, where the events after that sequence do not reach.
			r.atMarked = func(int) {
				r.client.eventLog = append(r.client.eventLog,
					markedStatusEvent(nextChangeKey, nextChangeSeq-1, "todo", r.writeID()),
					issueEvent(nextChangeKey, nextChangeSeq, "issue.updated", nextChangePerson,
						map[string]any{"key": nextChangeKey, "status": "testing", "changed": []string{"status"}, "last_seq": nextChangeSeq}))
			}
			r.wantFinished(r.run())
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(0)
			r.wantPatches()
			r.wantIdentity(7, 0)
			r.wantLogged(nextChangeLandedLine, 1)
			if told := r.notices(); len(told) != 0 {
				t.Fatalf("notices = %+v, want none: the row's write landed", told)
			}
		})
		t.Run("no event of the issue carries the UUID, finished refused with the architect told", func(t *testing.T) {
			t.Parallel()
			r := newNextChangeRig(t, markedAnswer{err: writeIDTaken})
			// Another row's marked write of the issue, under a UUID of its own.
			r.client.eventLog = append(r.client.eventLog, markedStatusEvent(nextChangeKey, nextChangeSeq-1, "todo", uuid.NewString()))
			err := r.run()
			var refusal *dispatch.Error
			if err == nil || !permanentRefusal(r.row, err) || !errors.As(err, &refusal) || refusal.Code != dispatch.WriteIDTaken {
				t.Fatalf("the run = %v, want Dispatch's WRITE_ID_TAKEN as a permanent refusal, which the outbox finishes refused", err)
			}
			if r.rowLeft() {
				t.Fatalf("outbox row %d stands, want it finished refused", r.row.ID)
			}
			if told := r.notices(); len(told) != 1 || told[0].Kind != "message-refused" || told[0].Role != claim.RoleArchitect {
				t.Fatalf("notices = %+v, want the architect's one message-refused notice", told)
			}
			r.wantMarked(requestAt{seq: 7})
			r.wantAfters(0)
			r.wantPatches()
			r.wantIdentity(7, 0)
			r.wantLogged(nextChangeLandedLine, 0)
		})
	})
}

// The line the outbox logs that the subtests above count beside outboxAlreadyAtLine and
// outboxRouterNotFoundLine.
const nextChangeLandedLine = "outbox next change's todo found its marked write landed and writes nothing more"

// The issue whose next change's todo the subtests above write, and the sequence Dispatch shows it at
// when the row first reads it.
const (
	nextChangeKey = "LEGION-208"
	nextChangeSeq = int64(7)
)

// routerNotFoundBody is the router's 404 that a Dispatch which does not serve the marked status
// write answers it with, as production Dispatch answered it
// (internal/dispatch/testdata/issue-row/no-route-status-writes-v2.json).
func routerNotFoundBody(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "dispatch", "testdata", "issue-row", "no-route-status-writes-v2.json"))
	if err != nil {
		t.Fatalf("read the router's captured answer: %v", err)
	}
	return body
}

// routerNotFound is a Dispatch that does not serve the marked status write answering it, as the
// daemon's client reads production Dispatch's captured answer (routerNotFoundBody): a stand-in
// serves the captured body with its 404 to the client's own marked write.
func routerNotFound(t *testing.T) error {
	t.Helper()
	body := routerNotFoundBody(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write(body)
	}))
	t.Cleanup(server.Close)
	client := dispatch.New(server.URL, dispatch.BearerTransport("dispatch-test-token", server.Client().Transport))
	_, err := client.SetStatusMarked(context.Background(), dispatch.Issue{Key: nextChangeKey, Status: "testing", LastSeq: nextChangeSeq},
		"todo", uuid.NewString(), 0)
	if !dispatch.NoRouteAtV2(err) {
		t.Fatalf("the captured router answer reads as %v, want the router's 404", err)
	}
	return err
}

// requestAt is one marked write's sequence and its key's round.
type requestAt struct {
	seq   int64
	round int
}

// nextChangeRig is a next change's todo row of nextChangeKey, enqueued and leased as a lane leases
// it, the outbox that runs it over a real store, and its stand-in Dispatch, which shows the issue at
// testing (a verifying issue's status, which the row observed) at nextChangeSeq, keeps the issue's
// event log by sequence, and answers each marked write as the rig's answers script it, and one past
// them with an error.
type nextChangeRig struct {
	t       *testing.T
	pool    *store.Pool
	records record.Store
	client  *outboxDispatch
	runner  *outbox
	logs    *bytes.Buffer
	row     record.OutboxRow
	// sent is the identity the store had committed as each marked write went, read on a connection
	// of its own; atMarked runs at each marked write after that read, handed the write's number.
	sent     []*record.StatusWriteID
	atMarked func(n int)
}

func newNextChangeRig(t *testing.T, answers ...markedAnswer) *nextChangeRig {
	t.Helper()
	pool := isolatedOutboxPool(t)
	records := record.NewStore()
	// The record as StartNextChange leaves it: its next generation, at admitted with the status todo.
	putOutboxIssue(t, pool, records, record.Issue{Key: nextChangeKey, Repo: "acme/widgets", DefaultBranch: "main",
		GitHubRepo: "acme/widgets", Project: "LEGION", Tree: nextChangeKey, Title: nextChangeKey, Phase: phase.Admitted,
		Generation: 2, NextChange: 2, Status: "todo"})
	client := &outboxDispatch{issue: dispatch.Issue{Key: nextChangeKey, Status: "testing", LastSeq: nextChangeSeq},
		eventLog: []json.RawMessage{}, markedAnswers: append([]markedAnswer{}, answers...)}
	logs := &bytes.Buffer{}
	r := &nextChangeRig{t: t, pool: pool, records: records, client: client, logs: logs,
		runner: &outbox{pool: pool, records: records, dispatch: client, log: slog.New(slog.NewJSONHandler(logs, nil)), now: time.Now},
		row:    leasedOutboxRow(t, pool, records, mustOutboxRow(t, nextChangeKey, record.NextChangeStatusWrite("todo", "testing"), time.Now()))}
	client.beforeMarked = func(markedWrite) {
		r.sent = append(r.sent, r.identity())
		if r.atMarked != nil {
			r.atMarked(len(client.markedWrites))
		}
	}
	return r
}

// run runs the row once as a lane does: its run (execute), then its settle, which finishes the row,
// finishes it refused, or puts it back on its backoff, as the run's error says. It answers that
// error.
func (r *nextChangeRig) run() error {
	r.t.Helper()
	err := r.runner.execute(context.Background(), r.row)
	r.runner.settle(context.Background(), r.row, err)
	return err
}

// retry leases the row again, as the lane that claims it once its backoff ends does, so that the
// next run is its retry.
func (r *nextChangeRig) retry() {
	r.t.Helper()
	if !r.rowLeft() {
		r.t.Fatalf("outbox row %d is gone, want it back on its backoff", r.row.ID)
	}
	r.row.LeaseToken = leaseOutboxRow(r.t, r.pool, r.row.ID)
}

// writes is a write of status Dispatch takes at its next sequence, the daemon's, marked with writeID
// where it is not empty.
func (r *nextChangeRig) writes(status, writeID string) {
	r.client.issue.Status, r.client.issue.LastSeq = status, r.client.issue.LastSeq+1
	r.client.eventLog = append(r.client.eventLog, markedStatusEvent(nextChangeKey, r.client.issue.LastSeq, status, writeID))
}

// rowsWriteLands is the row's own marked request committing at Dispatch's next sequence, its event
// carrying the row's UUID.
func (r *nextChangeRig) rowsWriteLands() {
	r.writes("todo", r.writeID())
}

// personWrites is a person's write of status, which Dispatch takes at its next sequence.
func (r *nextChangeRig) personWrites(status string) {
	r.client.issue.Status, r.client.issue.LastSeq = status, r.client.issue.LastSeq+1
	r.client.eventLog = append(r.client.eventLog, issueEvent(nextChangeKey, r.client.issue.LastSeq, "issue.updated", nextChangePerson,
		map[string]any{"key": nextChangeKey, "status": status, "changed": []string{"status"}, "last_seq": r.client.issue.LastSeq}))
}

// personComments is a person's comment, which moves the issue's sequence and changes no status.
func (r *nextChangeRig) personComments() {
	r.client.issue.LastSeq++
	r.client.eventLog = append(r.client.eventLog, issueEvent(nextChangeKey, r.client.issue.LastSeq, "comment.created", nextChangePerson,
		map[string]any{"id": uuid.NewString(), "issue_key": nextChangeKey}))
}

// nextChangePerson is the person whose writes the subtests interleave with the row's.
var nextChangePerson = dispatch.Actor{Kind: "user", ID: "a-person"}

// identity is the identity the store has committed for the row, nil for none.
func (r *nextChangeRig) identity() *record.StatusWriteID {
	r.t.Helper()
	var id *record.StatusWriteID
	if err := store.TransactWith(context.Background(), r.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		id, err = r.records.StatusWriteOfRow(ctx, tx, r.row.ID)
		return err
	}); err != nil {
		r.t.Fatalf("read the identity of outbox row %d: %v", r.row.ID, err)
	}
	return id
}

// writeID is the UUID the row's first marked write carried.
func (r *nextChangeRig) writeID() string {
	r.t.Helper()
	if len(r.client.markedWrites) == 0 {
		r.t.Fatalf("the row made no marked write, want one to carry its UUID")
	}
	return r.client.markedWrites[0].writeID
}

// rowLeft is whether the row is still in the outbox.
func (r *nextChangeRig) rowLeft() bool {
	r.t.Helper()
	var left bool
	if err := r.pool.QueryRow(context.Background(), "select exists(select 1 from outbox where id = $1)", r.row.ID).Scan(&left); err != nil {
		r.t.Fatalf("read outbox row %d: %v", r.row.ID, err)
	}
	return left
}

// notices is every notice the outbox holds for the issue.
func (r *nextChangeRig) notices() []record.Notice {
	r.t.Helper()
	rows, err := r.pool.Query(context.Background(), "select payload from outbox where kind = $1 and issue = $2 order by id",
		string(record.OutboxKindNotice), nextChangeKey)
	if err != nil {
		r.t.Fatalf("read the notices: %v", err)
	}
	payloads, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		r.t.Fatalf("read the notices: %v", err)
	}
	var told []record.Notice
	for _, payload := range payloads {
		var notice record.Notice
		if err := json.Unmarshal(payload, &notice); err != nil {
			r.t.Fatalf("decode a notice: %v", err)
		}
		told = append(told, notice)
	}
	return told
}

// wantFinished holds the run to having finished the row: no error, and the row gone.
func (r *nextChangeRig) wantFinished(err error) {
	r.t.Helper()
	if err != nil {
		r.t.Fatalf("the run = %v, want the row finished", err)
	}
	if r.rowLeft() {
		r.t.Fatalf("outbox row %d stands, want it finished", r.row.ID)
	}
}

// wantRetried holds the run to an error that carries no Dispatch code, so the permanent-refusal
// rule reads it as an outage and the row stands on its backoff.
func (r *nextChangeRig) wantRetried(err error) {
	r.t.Helper()
	var refusal *dispatch.Error
	switch {
	case err == nil:
		r.t.Fatalf("the run finished, want an error that puts the row back on its backoff")
	case errors.As(err, &refusal):
		r.t.Fatalf("the run's error %v carries Dispatch's %d %s, want text alone", err, refusal.Status, refusal.Code)
	case permanentRefusal(r.row, err):
		r.t.Fatalf("the run's error %v reads as a permanent refusal, want an outage", err)
	case !r.rowLeft():
		r.t.Fatalf("outbox row %d is gone after %v, want it back on its backoff", r.row.ID, err)
	}
}

// wantMarked holds the row's marked writes to want, each a todo under the row's one UUID, made
// once the store had committed that write's identity, its sequence and its round.
func (r *nextChangeRig) wantMarked(want ...requestAt) {
	r.t.Helper()
	var got []requestAt
	for _, write := range r.client.markedWrites {
		got = append(got, requestAt{seq: write.seq, round: write.round})
	}
	if !slices.Equal(got, want) {
		r.t.Fatalf("marked writes at %+v, want %+v", got, want)
	}
	for i, write := range r.client.markedWrites {
		if _, err := uuid.Parse(write.writeID); err != nil || write.status != "todo" || write.writeID != r.writeID() {
			r.t.Fatalf("marked write %d = %+v, want todo under the row's one UUID %s", i+1, write, r.writeID())
		}
		if sent := r.sent[i]; sent == nil || sent.WriteID != write.writeID || sent.ReadSeq != write.seq || sent.KeyRound != write.round {
			r.t.Fatalf("marked write %d (%+v) went with the identity %+v committed, want its UUID, its sequence and its round", i+1, write, sent)
		}
	}
}

// wantIdentity holds the identity the row keeps to the UUID its marked writes carried, at seq and
// round.
func (r *nextChangeRig) wantIdentity(seq int64, round int) {
	r.t.Helper()
	id := r.identity()
	if id == nil || id.WriteID != r.writeID() || id.Issue != nextChangeKey || id.OutboxRow != r.row.ID || id.ReadSeq != seq || id.KeyRound != round {
		r.t.Fatalf("the identity = %+v, want %s of %s, outbox row %d, at sequence %d in round %d", id, r.writeID(), nextChangeKey, r.row.ID, seq, round)
	}
}

// wantPatches holds the row's PATCH writes, each a todo, to the sequences seqs.
func (r *nextChangeRig) wantPatches(seqs ...int64) {
	r.t.Helper()
	if !slices.Equal(r.client.statusSeqs, seqs) || slices.ContainsFunc(r.client.statuses, func(status string) bool { return status != "todo" }) {
		r.t.Fatalf("PATCH writes %v at sequences %v, want todo at %v", r.client.statuses, r.client.statusSeqs, seqs)
	}
}

// wantAfters holds the row's reads of the event log to the sequences seqs they read after.
func (r *nextChangeRig) wantAfters(seqs ...int64) {
	r.t.Helper()
	if !slices.Equal(r.client.afters, seqs) {
		r.t.Fatalf("event log reads after %v, want after %v", r.client.afters, seqs)
	}
}

// wantLogged holds the outbox's log to times lines whose message starts with message.
func (r *nextChangeRig) wantLogged(message string, times int) {
	r.t.Helper()
	if lines := loggedMessages(r.t, r.logs.String(), message); len(lines) != times {
		r.t.Fatalf("logged %q %d times, want %d: %s", message, len(lines), times, r.logs.String())
	}
}
