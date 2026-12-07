package supervise

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// An end a person or the controller asks for is written when they ask, whatever the window after
// a refused claim write holds back for the daemon's own decisions (withheld, asksAnEnd). The
// daemon reads the claim's row again after a refusal and paces its own writes at one probe
// interval, so that a claim whose every write the store refuses starts no process; a request of a
// person's cannot run hot, and holding it back costs what the window was never for: the asker is
// told the claim's writes wait, the end is owed in memory alone, and a daemon that stops inside
// the window loses it, leaving the row the claim as it was, with the session still listed in
// Dispatch and no process behind it.

// judgedRefusal is a statement the server answered and refused (an exception a trigger raises,
// SQLSTATE P0001), which writeOwed owes nothing.
func judgedRefusal() *pgconn.PgError {
	return &pgconn.PgError{Code: "P0001", Message: "acceptance: the store refuses this row", Severity: "ERROR"}
}

func (h *harness) refuseWrites(err error) {
	h.store.fail("PutClaim", err)
	h.store.fail("PutClaimAndDelivery", err)
	h.store.fail("RetireDelivery", err)
}

func (h *harness) takeWrites() { h.refuseWrites(nil) }

// refusedEnd asks ask of h's claim while the store refuses every claim write with a judged
// refusal, and leaves the store taking writes again. The refusal puts memory back to the row the
// store holds and opens the window in which the daemon's own writes wait (RereadLine), which is
// the state every row below starts from. It returns the refusal the store answered.
func refusedEnd(t *testing.T, h *harness, ask Event, ended ClaimState) *pgconn.PgError {
	t.Helper()
	refusal := judgedRefusal()
	before := h.store.load(h.token).State
	h.refuseWrites(refusal)
	if err := h.handle(ask); err == nil {
		t.Fatalf("the %T whose write the server refused answered no error", ask)
	}
	if got := h.state(); got != before {
		t.Fatalf("after the refused %T memory reads %s, want %s, the row the store holds", ask, got, before)
	}
	if stored := h.store.load(h.token).State; stored != before {
		t.Fatalf("the store holds %s after the refused %T, want %s, what it held before", stored, ask, before)
	}
	if _, waits := h.m.writesWait(); !waits {
		t.Fatalf("control: the refused %T opened no window, so nothing below is held back and these rows prove nothing", ask)
	}
	h.takeWrites()
	return refusal
}

// wantRow fails the test unless the store holds state for the claim.
func (h *harness) wantRow(state ClaimState, why string) {
	h.t.Helper()
	if stored := h.store.load(h.token); stored.State != state {
		h.t.Fatalf("%s: the store holds %s, want %s", why, stored.State, state)
	}
}

var (
	operatorStop      = RequestStop{Claim: testToken, By: SuspendedByOperator, Asked: true}
	operatorSuspend   = RequestSuspend{Claim: testToken, By: SuspendedByOperator, Asked: true}
	controllerStop    = RequestStop{Claim: testToken, By: SuspendedByController, Asked: true}
	controllerSuspend = RequestSuspend{Claim: testToken, By: SuspendedByController, Asked: true}
)

// newCountedRootHarness is newCountedHarness over the tree's root claim, the one claim an
// operator's close reaches.
func newCountedRootHarness(t *testing.T) (*harness, *countingStore) {
	t.Helper()
	h := newBareHarness(t)
	counted := &countingStore{Store: h.store}
	h.deps.Store = counted
	h.token = rootToken
	c := rootClaim()
	if err := h.store.PutClaim(h.ctx, c); err != nil {
		t.Fatal(err)
	}
	h.start(c)
	return h, counted
}

// The end the operator or the controller asks for in the window after a refused write is written
// then, not a probe interval later: the store holds it when the request answers, and the request
// answers no error.
func TestAnEndAskedInTheWindowAfterARefusedWriteIsWrittenAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ask   Event
		ended ClaimState
	}{
		{"the operator's stop", operatorStop, StateRetired},
		{"the operator's suspension", operatorSuspend, StateSuspended},
		{"the controller's stop", controllerStop, StateRetired},
		{"the controller's suspension", controllerSuspend, StateSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, counted := newCountedHarness(t)
			h.reach(StateIdle)
			refusedEnd(t, h, tc.ask, tc.ended)
			attempted := counted.mark()

			if err := h.handle(tc.ask); err != nil {
				t.Fatalf("%s asked again in the window answered %v", tc.name, err)
			}

			if asked := counted.writes()[attempted:]; len(asked) == 0 {
				t.Fatalf("%s asked again made no claim write; the store still holds %s", tc.name, h.store.load(testToken).State)
			}
			h.wantRow(tc.ended, tc.name+" asked again in the window")
			h.wantState(tc.ended)
		})
	}
}

// The window still paces the daemon's own decisions and the agent's, whatever source they name:
// each is held back and reaches the store in no decision of the window. The boot's stop of a
// controller an earlier boot launched names the operator and is the daemon's own, which is what
// keeps RequestStop.Asked meaning something. What the window then owes, and when it makes that
// write, is the rule this exception leaves alone (writefirst_test.go, rebuild_test.go).
func TestTheWindowStillHoldsBackTheDaemonsOwnWrites(t *testing.T) {
	for _, tc := range []struct {
		name string
		ev   Event
	}{
		{"an outbox delivery", RequestDeliver{Claim: testToken, Task: "the phase's task", ID: "outbox:9", Generation: 1}},
		{"the workflow's close", RequestTreeClose{Claim: testToken}},
		{"the boot's stop of a controller an earlier boot launched, which nothing asks again", RequestStop{Claim: testToken, By: SuspendedByOperator}},
		{"a boot's session-conflict suspension, which names the operator", RequestSuspend{Claim: testToken, Reason: "session name not its own", By: SuspendedByOperator}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, counted := newCountedHarness(t)
			h.reach(StateIdle)
			refusedEnd(t, h, operatorStop, StateRetired)
			attempted := counted.mark()

			err := h.handle(tc.ev)

			if !errors.Is(err, errWritesWait) {
				t.Fatalf("%s in the window answered %v, want its write held back", tc.name, err)
			}
			if asked := counted.writes()[attempted:]; len(asked) != 0 {
				t.Fatalf("%s in the window made the writes %v, want none sent to the store", tc.name, asked)
			}
			h.wantRow(StateIdle, tc.name+" in the window")
		})
	}
}

// Every write path of an end is the asked request's own write, so each lands when the request is
// made rather than a probe interval later: a suspension held for the agent's turn, which the
// turn's end writes, and a stop whose claim holds an older daemon's ask of an update round,
// which retirePending writes with the ask's delete (RetireDelivery). The turn's end is the
// daemon's own decision and the window holds its write back; the request that follows is the
// asker's and is not.
func TestEveryWritePathOfAnEndIsWrittenWhenItsRequestIsAskedInTheWindow(t *testing.T) {
	t.Run("a suspension held for the agent's own turn", func(t *testing.T) {
		h, counted := newCountedHarness(t)
		h.reach(StateIdle)
		h.must(StreamTurnStart{Claim: testToken})
		if p := h.claim().Pending; p != nil {
			t.Fatalf("the agent's own turn holds the task %s; this case needs a turn no settle retires a task after", p.ID)
		}
		if err := h.handle(operatorSuspend); !errors.Is(err, ErrSuspendHeld) {
			t.Fatalf("the operator's suspend of an agent in a turn returned %v, want it held", err)
		}
		h.refuseWrites(judgedRefusal())
		if err := h.handle(StreamTurnEnd{Claim: testToken}); err == nil {
			t.Fatal("the turn's end, whose suspension write the server refused, answered no error")
		}
		h.wantRow(StateWorking, "the turn's end whose suspension write the server refused")
		h.takeWrites()
		// The refusal put memory back to the row, which holds the claim working with its turn
		// running, so the suspension is held for that turn again. The turn's end is the daemon's
		// own decision: the window holds its write back and the row stays working.
		if err := h.handle(operatorSuspend); !errors.Is(err, ErrSuspendHeld) {
			t.Fatalf("the operator's suspension over the turn the row holds answered %v, want it held again", err)
		}
		if err := h.handle(StreamTurnEnd{Claim: testToken}); !errors.Is(err, errWritesWait) {
			t.Fatalf("the turn's end in the window answered %v, want its write held back", err)
		}
		h.wantRow(StateWorking, "the turn's end in the window")
		attempted := counted.mark()

		if err := h.handle(operatorSuspend); err != nil {
			t.Fatalf("the operator's suspension asked in the window answered %v", err)
		}

		if asked := counted.writes()[attempted:]; len(asked) == 0 {
			t.Fatal("the operator's suspension asked after the held one's write was refused made no claim write")
		}
		h.wantRow(StateSuspended, "the operator's suspension asked after the held one's write was refused")
	})

	t.Run("a stop that retires an update round's ask", func(t *testing.T) {
		h := updateHarness(t, PodUpdateContract)
		h.reach(StateIdle)
		h.openUpdate(testRound, testReasons)
		ask := h.unsentAsk(testRound)
		h.refuseWrites(judgedRefusal())
		if err := h.handle(operatorStop); err == nil {
			t.Fatal("the stop whose retirement the server refused answered no error")
		}
		if stored := h.store.load(testToken); stored.State == StateRetired {
			t.Fatal("the store took the retirement it was set to refuse")
		}
		h.takeWrites()

		if err := h.handle(operatorStop); err != nil {
			t.Fatalf("the operator's stop asked again in the window answered %v", err)
		}

		h.wantRow(StateRetired, "the operator's stop asked again after its retirement was refused")
		if p := h.store.load(testToken).Pending; p != nil && p.ID == ask.ID {
			t.Fatalf("the store still holds the round's ask %s for the retired claim", ask.ID)
		}
	})
}

// An operator's close of a tree's root in the window is written then, and the tree's cleanup,
// which reads the root's row (pendingTreeClaims), no longer waits on a window. A close its own
// row refuses writes nothing: the close is put to closeRefusal as it always was, and this
// exception changes no row's authority, only when that row's write reaches the store.
func TestAnOperatorsCloseAskedInTheWindowIsWrittenAndARefusedCloseIsNot(t *testing.T) {
	closeRoot := RequestOperatorClose{Claim: rootToken}

	t.Run("the close asked again", func(t *testing.T) {
		h, counted := newCountedRootHarness(t)
		h.reach(StateIdle)
		refusedEnd(t, h, closeRoot, StateRetired)
		attempted := counted.mark()

		if err := h.handle(closeRoot); err != nil {
			t.Fatalf("the close asked again in the window answered %v", err)
		}

		if asked := counted.writes()[attempted:]; len(asked) == 0 {
			t.Fatalf("the operator's close asked again made no claim write; the store still holds %s", h.store.load(rootToken).State)
		}
		h.wantRow(StateRetired, "the operator's close asked again in the window")
	})

	t.Run("a close closeRefusal refuses", func(t *testing.T) {
		h, counted := newCountedRootHarness(t)
		h.reach(StateIdle)
		refusedEnd(t, h, closeRoot, StateRetired)
		h.m.deps.TreeClosable = func(context.Context, Claim) (bool, error) { return false, nil }
		attempted := counted.mark()

		err := h.handle(closeRoot)

		var refused *RefusedError
		if !errors.As(err, &refused) {
			t.Fatalf("the close of a tree a workflow issue backs answered %v, want its refusal", err)
		}
		if asked := counted.writes()[attempted:]; len(asked) != 0 {
			t.Fatalf("the refused close made the writes %v", asked)
		}
		h.wantRow(StateIdle, "the close closeRefusal refused")
	})
}

// A stop of a tree's root is refused by its own row, in the window as outside it: a root ends
// only with its tree's close, which reserves the tree's cleanup too, and neither the controller,
// which may not stop a root, nor the operator's stop may end one. The close asked after it is
// written.
func TestAStopOfARootInTheWindowWritesNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop RequestStop
	}{
		{"the controller's stop", RequestStop{Claim: rootToken, By: SuspendedByController, Asked: true}},
		{"the operator's stop", RequestStop{Claim: rootToken, By: SuspendedByOperator, Asked: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, counted := newCountedRootHarness(t)
			h.reach(StateIdle)
			refusedEnd(t, h, RequestOperatorClose{Claim: rootToken}, StateRetired)
			attempted := counted.mark()

			_ = h.handle(tc.stop)

			if asked := counted.writes()[attempted:]; len(asked) != 0 {
				t.Fatalf("%s of a root made the writes %v; only the root's close may write its retirement", tc.name, asked)
			}
			h.wantRow(StateIdle, tc.name+" of a root in the window")

			if err := h.handle(RequestOperatorClose{Claim: rootToken}); err != nil {
				t.Fatalf("the close asked after %s answered %v", tc.name, err)
			}
			h.wantRow(StateRetired, "the close asked after "+tc.name)
		})
	}
}

// A request its own row refuses writes nothing in the window either: the exception is about when
// a write reaches the store, and every row's authority runs as it always did. Two requests that
// are asked and still refused: a stop that names a source askedBy refuses, and an operator's
// suspension carrying a pause's id, which suspendRequest refuses on any source but the release's.
func TestARequestItsOwnRowRefusesWritesNothingInTheWindow(t *testing.T) {
	for _, tc := range []struct {
		name    string
		refused Event
		ended   ClaimState
		ask     Event
	}{
		{"a stop naming a source askedBy refuses", operatorStop, StateRetired,
			RequestStop{Claim: testToken, By: SuspendedByDaemon, Asked: true}},
		{"an operator's suspension carrying a pause's id", operatorSuspend, StateSuspended,
			RequestSuspend{Claim: testToken, By: SuspendedByOperator, Pause: 7, Asked: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, counted := newCountedHarness(t)
			h.reach(StateIdle)
			refusedEnd(t, h, tc.refused, tc.ended)
			attempted := counted.mark()

			if err := h.handle(tc.ask); err == nil {
				t.Fatalf("%s answered no error; its own row refuses it", tc.name)
			}

			if asked := counted.writes()[attempted:]; len(asked) != 0 {
				t.Fatalf("%s made the writes %v; a request its own row refuses must write nothing", tc.name, asked)
			}
			h.wantRow(StateIdle, tc.name)
		})
	}
}

// A refusal that stands: the end is refused, refused again when it is asked in the window, and
// taken when it is asked a third time with the store taking writes. The request that meets the
// refusal must fail with it rather than answer from memory that the end was made, and must make
// one write, not two: the refusal the decision has already met stands above the exception.
func TestAnEndAskedInTheWindowUnderAStandingRefusalFailsWithIt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ask   Event
		ended ClaimState
	}{
		{"stop", operatorStop, StateRetired},
		{"suspend", operatorSuspend, StateSuspended},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, counted := newCountedHarness(t)
			h.reach(StateIdle)
			refusal := refusedEnd(t, h, tc.ask, tc.ended)
			h.refuseWrites(refusal)
			attempted := counted.mark()

			err := h.handle(tc.ask)

			if err == nil {
				t.Fatalf("the %s asked again while the store still refuses its write answered no error; its asker would read the end as made", tc.name)
			}
			if !errors.Is(err, refusal) {
				t.Fatalf("the %s asked again failed with %v, want the store's refusal %v", tc.name, err, refusal)
			}
			if asked := counted.writes()[attempted:]; len(asked) != 1 {
				t.Fatalf("the %s asked again made the writes %v, want the one write it was refused for", tc.name, asked)
			}
			h.wantRow(StateIdle, "the second refusal")

			h.takeWrites()
			if err := h.handle(tc.ask); err != nil {
				t.Fatalf("the %s asked a third time with the store taking writes answered %v", tc.name, err)
			}
			h.wantRow(tc.ended, "the "+tc.name+" asked a third time with the store taking writes")
		})
	}
}

// A claim write through a pause's stop transaction (Deps.PauseStopped) is a claim write like any
// other, so the window after a refused write holds one back. Here the store refuses the
// operator's suspension, which opens the window; the project's pause then stops the claim, and
// its transaction must not reach the store, leaving that stop owed; and the operator's
// suspension, asked in that window, passes it. Its decision makes both writes the window held:
// the repair of the pause's owed stop, through the stop transaction, and then its own takeover
// (suspendedAgain), which leaves the row suspended by the operator. The exception is of the
// decision, not of the end's own write, and this is where that shows.
func TestAPausesStopWaitsOutTheWindowAndAnAskedSuspensionDoesNot(t *testing.T) {
	h, flag, stops := pauseHarness(t, queuedClaim())
	h.reach(StateIdle)
	refusedEnd(t, h, operatorSuspend, StateSuspended)

	flag.set(7)
	before := len(stops.made())
	if err := h.handleQuiet(pauseStop(h.token, 7)); !errors.Is(err, errWritesWait) {
		t.Fatalf("the pause's stop in the window answered %v, want its write held back", err)
	}
	if made := stops.made()[before:]; len(made) != 0 {
		t.Fatalf("the pause's stop in the window made the stop-transaction writes %+v, want none sent to the store", made)
	}
	h.wantRow(StateIdle, "the pause's stop in the window")
	if owed := h.owedStopsNow(); len(owed) != 1 {
		t.Fatalf("the machine owes %+v after the window held the pause's stop, want that stop owed", owed)
	}

	before = len(stops.made())
	if err := h.handle(operatorSuspend); err != nil {
		t.Fatalf("the operator's suspension asked in the window answered %v", err)
	}

	repairs := stops.made()[before:]
	if len(repairs) != 1 || !repairs[0].landed || repairs[0].claim.SuspendedBy != SuspendedByReleased || repairs[0].stop.Pause != 7 {
		t.Fatalf("the asked suspension made the stop-transaction writes %+v, want the one repair of the pause's owed stop landing there", repairs)
	}
	if stored := h.store.load(h.token); stored.State != StateSuspended || stored.SuspendedBy != SuspendedByOperator {
		t.Fatalf("the store holds %s by %q after the asked suspension, want suspended by the operator", stored.State, stored.SuspendedBy)
	}
	if owed := h.owedStopsNow(); len(owed) != 0 {
		t.Fatalf("the machine still owes %+v after the asked suspension's decision", owed)
	}
}
