package workflow

import (
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// reopensAt is #42's reopen at head, d after the first conflicting read.
func reopensAt(head string, d time.Duration) intake.PullRequestOpened {
	return intake.PullRequestOpened{Repo: "sjawhar/legion", Number: 42, Branch: "legion/LEGION-208", Base: "main", HeadSHA: head,
		UpdatedAt: firstConflictRead.Add(d), Reopened: true}
}

// wantOwed checks which role, if any, owes the recorded pull request's merge forward at the phase
// where the issue stands.
func wantOwed(t *testing.T, pool *pgxpool.Pool, when string, want claim.Role) {
	t.Helper()
	issue := storedIssue(t, pool, "LEGION-208")
	ask, owed := record.OwedMergeForward(recordedPR(t, pool, issue.Key), record.StandsAt(issue))
	if owed != (want != "") || (owed && ask.Asked() != want) {
		t.Fatalf("%s the recorded merge forward is %+v (owed %t), want it owed to %q", when, ask, owed, want)
	}
}

// messagesOfStep returns the queued merge-forward messages of step in the order they were written.
func messagesOfStep(t *testing.T, pool *pgxpool.Pool, step record.MergeForwardStep) []record.MergeForwardMessage {
	t.Helper()
	var messages []record.MergeForwardMessage
	for _, message := range mergeForwardMessages(t, pool) {
		if message.Step == step {
			messages = append(messages, message)
		}
	}
	return messages
}

// askSentAt is the retained implementer ask of conflictHead in testing, sent at launch.
func askSentAt(launch uint64) record.MergeForwardMessage {
	return sentAgain(implementerAsked(phase.Testing, record.ConflictRequiresCurrent), launch)
}

// wantToldThrough checks the last launch a row of the recorded ask reached, or 0 if none did.
func wantToldThrough(t *testing.T, pool *pgxpool.Pool, when string, launch uint64) {
	t.Helper()
	if mf := recordedPR(t, pool, "LEGION-208").MergeForward; mf == nil || mf.SentLaunch != launch {
		t.Fatalf("%s the record's ask is %+v, want it told launch %d", when, mf, launch)
	}
}

// A same-head reopen keeps the whole ask: the completion fence still reads Earlier, and the
// delivery of a later row still reads SentLaunch. The negative control is a reopen that builds
// its row without the ask: the record holds no merge forward after it.
func TestASameHeadReopenKeepsTheRecordsMergeForwardAsk(t *testing.T) {
	t.Parallel()
	pool := testerHeldWhileTheImplementerMerges(t)
	asksDelivered(t, pool, 1)
	pr := recordedPR(t, pool, "LEGION-208")
	kept := *pr.MergeForward
	kept.Earlier = []record.LandedMergeForward{{Head: headThree, Landed: headEarlier}}
	pr.MergeForward = &kept
	seedPR(t, pool, pr)

	applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
	applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(conflictHead, 20*time.Minute))

	got := recordedPR(t, pool, "LEGION-208")
	if got.State != record.PullRequestOpen || got.MergeForward == nil || !reflect.DeepEqual(*got.MergeForward, kept) {
		t.Fatalf("after the reopen the record holds the pull request %s with the merge forward %+v, want it open with the ask kept whole %+v",
			got.State, got.MergeForward, kept)
	}
	wantOwed(t, pool, "after the reopen", claim.RoleImplementer)
}

// Neither a ready nor a queued row can tell a closed pull request's asked role to merge. Reopening
// queues one ask if no row is queued and sends the tester's hold again. The ask's row carries
// the launch after the one last told, so the daemon sends it only to a launch that did not get it.
// Neither the reopen nor a ready duplicates an ask already queued. The negative control is a
// reopen that queues nothing: no ask follows it when the outbox no longer holds a row.
func TestAnAskTheCloseKeptFromItsRoleIsSentOnceAtTheReopen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name        string
		beforeClose func(t *testing.T, pool *pgxpool.Pool)
		whileClosed func(t *testing.T, pool *pgxpool.Pool)
		want        record.MergeForwardMessage
		toldThrough uint64
	}{
		{name: "the ask's row ended undelivered during the close", whileClosed: func(t *testing.T, pool *pgxpool.Pool) {
			askRowEnds(t, pool, readsAfter(15*time.Minute), false, 0, 1)
			if got := messagesOfStep(t, pool, record.MergeForwardAsk); len(got) != 0 {
				t.Fatalf("ending the row during the close queued %+v, want no ask", got)
			}
		}, want: askSentAt(1)},
		{name: "the asked role relaunched during the close", beforeClose: func(t *testing.T, pool *pgxpool.Pool) {
			asksDelivered(t, pool, 1)
		}, whileClosed: func(t *testing.T, pool *pgxpool.Pool) {
			applyRefusingNothing(t, pool, readsAfter(15*time.Minute), implementerReady(2))
			if got := messagesOfStep(t, pool, record.MergeForwardAsk); len(got) != 0 {
				t.Fatalf("the ready of launch 2 during the close queued %+v, want no ask", got)
			}
		}, want: askSentAt(2), toldThrough: 1},
		{name: "the original row is still queued at the reopen", want: askSentAt(0)},
		{name: "the live launch was told before the close", beforeClose: func(t *testing.T, pool *pgxpool.Pool) {
			asksDelivered(t, pool, 1)
		}, want: askSentAt(2), toldThrough: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := testerHeldWhileTheImplementerMerges(t)
			if tc.beforeClose != nil {
				tc.beforeClose(t, pool)
			}
			applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
			if tc.whileClosed != nil {
				tc.whileClosed(t, pool)
			}
			holds := len(messagesOfStep(t, pool, record.MergeForwardHold))

			applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(conflictHead, 20*time.Minute))

			want := []record.MergeForwardMessage{tc.want}
			if got := messagesOfStep(t, pool, record.MergeForwardAsk); !reflect.DeepEqual(got, want) {
				t.Fatalf("after the reopen the asks are %+v, want %+v", got, want)
			}
			wantToldThrough(t, pool, "after the reopen", tc.toldThrough)
			if got := messagesOfStep(t, pool, record.MergeForwardHold); len(got) != holds+1 ||
				!reflect.DeepEqual(got[holds], heldIn(claim.RoleTester, phase.Testing, record.ConflictRequiresCurrent)) {
				t.Fatalf("after the reopen the holds are %+v, want the tester held once more", got)
			}
			wantOwed(t, pool, "after the reopen", claim.RoleImplementer)
			applyRefusingNothing(t, pool, readsAfter(25*time.Minute), implementerReady(3))
			if got := messagesOfStep(t, pool, record.MergeForwardAsk); !reflect.DeepEqual(got, want) {
				t.Fatalf("after a ready while the ask is queued the asks are %+v, want %+v as before", got, want)
			}

			applyRefusingNothing(t, pool, readsAfter(30*time.Minute), intake.PullRequestSynchronized{Repo: "sjawhar/legion", Number: 42,
				Branch: "legion/LEGION-208", Base: "main", HeadSHA: forwardHead, Before: conflictHead, Sender: "legion-implementer[bot]",
				UpdatedAt: firstConflictRead.Add(30 * time.Minute)})
			wantOwed(t, pool, "after the landing", "")
		})
	}
}

// The ask of implementing is owed only in implementing. A same-head reopen in retro keeps it
// on the record but queues nothing. The negative control is a reopen that queues the record's
// ask without checking which role owes the merge: an ask follows the reopen.
func TestTheAskOfImplementingReopenedInItsRetroQueuesNothing(t *testing.T) {
	t.Parallel()
	pool := plannedConflictIssue(t, phase.Implementing, settledGreen("lint"), "implementer")
	confirmsConflict(t, pool, &record.BaseRules{Unread: "HTTP 502"})
	applyRefusingNothing(t, pool, readsAfter(2*time.Minute), intake.HandoffComplete{Generation: 1, Issue: "LEGION-208",
		Role: claim.RoleImplementer, Claim: "implement-claim", Summary: "implemented", Commit: conflictHead, HandoffRecord: "implement-1", HandoffVersion: 1})
	if got := issuePhase(t, pool); got != phase.Retro {
		t.Fatalf("after the implementer's completion the issue is in %s, want retro", got)
	}
	askRowEnds(t, pool, readsAfter(3*time.Minute), false, 0, 0)
	kept := recordedPR(t, pool, "LEGION-208").MergeForward
	before := mergeForwardMessages(t, pool)

	applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
	applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(conflictHead, 20*time.Minute))

	if got := recordedPR(t, pool, "LEGION-208").MergeForward; kept == nil || got == nil || !reflect.DeepEqual(got, kept) {
		t.Fatalf("after the reopen the record's merge forward is %+v, want the ask of implementing kept %+v", got, kept)
	}
	if got := mergeForwardMessages(t, pool); !reflect.DeepEqual(got, before) {
		t.Fatalf("after the reopen the messages are %+v, want %+v as before: nobody owes the merge in retro", got, before)
	}
	wantOwed(t, pool, "after the reopen", "")
}

// A ready's re-send records its launch only when its row is delivered. A later reopen queues a
// row whose delivery skips that launch. If the close instead refuses the re-send before delivery,
// the reopen's row can tell the launch the re-send never reached. The negative control records the
// launch when the re-send is queued: the row of the reopen skips an untold launch.
func TestAReSendAtANewLaunchIsToldOnceAcrossALaterClose(t *testing.T) {
	t.Parallel()
	t.Run("the re-send delivers while open, before a later close and reopen", func(t *testing.T) {
		pool := testerHeldWhileTheImplementerMerges(t)
		asksDelivered(t, pool, 1)
		applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
		applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(conflictHead, 20*time.Minute))
		wantToldThrough(t, pool, "after the reopen", 1)
		// The row skips launch 1, which got the ask before the close, and ends undelivered.
		askRowEnds(t, pool, readsAfter(21*time.Minute), false, 0, 1)
		if got := messagesOfStep(t, pool, record.MergeForwardAsk); len(got) != 0 {
			t.Fatalf("after ending the reopen's row at launch 1 the asks are %+v, want none", got)
		}

		applyRefusingNothing(t, pool, readsAfter(25*time.Minute), implementerReady(2))
		if got := messagesOfStep(t, pool, record.MergeForwardAsk); !reflect.DeepEqual(got, []record.MergeForwardMessage{askSentAt(2)}) {
			t.Fatalf("after the ready of launch 2 the asks are %+v, want one re-send at launch 2", got)
		}
		wantToldThrough(t, pool, "after the ready of launch 2", 1)
		askRowEnds(t, pool, readsAfter(26*time.Minute), true, 2, 2)
		wantToldThrough(t, pool, "after the re-send's delivery", 2)

		applyRefusingNothing(t, pool, readsAfter(30*time.Minute), closedAt(conflictHead, firstConflictRead.Add(30*time.Minute)))
		applyRefusingNothing(t, pool, readsAfter(40*time.Minute), reopensAt(conflictHead, 40*time.Minute))
		if got := messagesOfStep(t, pool, record.MergeForwardAsk); !reflect.DeepEqual(got, []record.MergeForwardMessage{askSentAt(3)}) {
			t.Fatalf("after the later reopen the asks are %+v, want one row sent past launch 2", got)
		}
		wantToldThrough(t, pool, "after the later reopen", 2)
	})
	t.Run("the close refuses the re-send before its delivery", func(t *testing.T) {
		pool := sentAgainAtLaunch2(t)
		applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
		askRowEnds(t, pool, readsAfter(11*time.Minute), false, 0, 2)
		if got := messagesOfStep(t, pool, record.MergeForwardAsk); len(got) != 0 {
			t.Fatalf("after the refused re-send the asks are %+v, want none", got)
		}
		wantToldThrough(t, pool, "after the refused re-send", 1)

		applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(conflictHead, 20*time.Minute))
		if got := messagesOfStep(t, pool, record.MergeForwardAsk); !reflect.DeepEqual(got, []record.MergeForwardMessage{askSentAt(2)}) {
			t.Fatalf("after the reopen the asks are %+v, want one row that can tell launch 2", got)
		}
		wantToldThrough(t, pool, "after the reopen", 1)
	})
}

// A row's end updates the last launch told only when it was delivered and the recorded ask is
// still its own: same head and role, not landed. It never takes a launch back. The negative
// controls are crediting the queued launch on an undelivered end, overwriting a later launch,
// and recording delivery on an ask that the row did not tell. The undelivered and old-head
// cases have their own tests in merge_forward_sent_launch_test.go.
func TestAnAskRowsEndRecordsItsLaunchOnlyWhereItWasDeliveredToTheAskItsOwn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*record.MergeForward)
		want   uint64
	}{
		{name: "the re-send delivered to its own ask", want: 2},
		{name: "a launch recorded since", change: func(mf *record.MergeForward) { mf.SentLaunch = 3 }, want: 3},
		{name: "the recorded ask is of another role", change: func(mf *record.MergeForward) {
			mf.Role, mf.Phase = claim.RoleMerger, phase.Merging
		}, want: 1},
		{name: "the recorded ask landed", change: func(mf *record.MergeForward) { mf.Landed = forwardHead }, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := sentAgainAtLaunch2(t)
			if tc.change != nil {
				pr := recordedPR(t, pool, "LEGION-208")
				tc.change(pr.MergeForward)
				seedPR(t, pool, pr)
			}
			askRowEnds(t, pool, readsAfter(3*time.Minute), true, 2, 0)
			wantToldThrough(t, pool, "after the row's end", tc.want)
		})
	}
}

// A reopen at a head pushed while closed records the merge forward landing, as a synchronize
// would. It keeps the rest of the ask and sends the merger the landing. No new review is due
// after approval. A reopen that drops the ask loses the landing and the merger's message.
func TestAReopenAtAHeadPushedWhileClosedLandsTheMergeForward(t *testing.T) {
	t.Parallel()
	pool := seedConflictIssue(t, phase.Merging, "retro", settledGreen("lint"))
	confirmsConflict(t, pool, &record.BaseRules{Required: []string{"ci"}})
	wantOwed(t, pool, "after the merger's ask", claim.RoleMerger)
	pr := recordedPR(t, pool, "LEGION-208")
	asked := *pr.MergeForward
	asked.Earlier = []record.LandedMergeForward{{Head: headThree, Landed: headEarlier}}
	pr.MergeForward = &asked
	seedPR(t, pool, pr)
	before := len(mergeForwardMessages(t, pool))

	applyRefusingNothing(t, pool, readsAfter(10*time.Minute), closedAt(conflictHead, firstConflictRead.Add(10*time.Minute)))
	applyRefusingNothing(t, pool, readsAfter(20*time.Minute), reopensAt(forwardHead, 20*time.Minute))

	wantAsk := asked
	wantAsk.Landed = forwardHead
	if got := recordedPR(t, pool, "LEGION-208").MergeForward; got == nil || !reflect.DeepEqual(*got, wantAsk) {
		t.Fatalf("after the reopen at %s the record's merge forward is %+v, want %+v", forwardHead, got, wantAsk)
	}
	want := []record.MergeForwardMessage{{Role: claim.RoleMerger, Step: record.MergeForwardLanded,
		Head: conflictHead, Landed: forwardHead, Base: "main", Phase: phase.Merging, PullRequest: 42, Why: asked.Why}}
	if messages := mergeForwardMessages(t, pool); len(messages) < before || !reflect.DeepEqual(messages[before:], want) {
		t.Fatalf("the reopen queued the merge-forward messages %+v, want %+v", messages[min(before, len(messages)):], want)
	}
	wantOwed(t, pool, "after the reopen", "")
}
