package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// The tests of the event of a next change's own todo write (record.NextChangeStatusRow), which the
// outbox sends marked with the write's UUID and which Dispatch stores on that event alone
// (intake.DispatchIssue.WriteID): the consumer matches the event by it and records it with no move
// (ownNextChangeWrite), however far the record has moved on since the change started. Each test
// puts the identity of the write in the store itself, as the outbox's pre-send keeps it
// (keepWrite), and applies the event as the decoder reads it: they test the consumer, not the
// HTTP write, which the outbox's tests and the scratch-Dispatch rig of internal/daemon prove.

// keepWrite puts in the store the identity of key's newest next-change todo row, as the outbox's
// pre-send commits it before the write goes (record.Store.PutStatusWriteAttempt): a UUID of the row,
// read at the sequence the record holds now, not yet matched. It answers the UUID. The test puts
// it there itself: it tests the consumer, not the HTTP write.
func (r *waitRig) keepWrite(key string) string {
	r.t.Helper()
	row := r.newestNextChangeRow(key)
	writeID := uuid.NewString()
	if _, err := r.pool.Exec(r.t.Context(), `insert into status_write_ids (write_id, issue, outbox_row, read_seq) values ($1, $2, $3, $4)`,
		writeID, key, row, r.issue(key).LastDispatchSeq); err != nil {
		r.t.Fatalf("keep the identity of %s's next change todo row %d: %v", key, row, err)
	}
	return writeID
}

// newestNextChangeRow is the id of key's newest next-change todo row (record.NextChangeStatusRow),
// which the test fails without.
func (r *waitRig) newestNextChangeRow(key string) int64 {
	r.t.Helper()
	var row *int64
	if err := r.pool.QueryRow(r.t.Context(), `select max(id) from outbox where issue = $1 and kind = 'dispatch_status' and payload->>'kind' = $2`,
		key, string(record.NextChangeStatusRow)).Scan(&row); err != nil {
		r.t.Fatalf("read %s's next change todo row: %v", key, err)
	}
	if row == nil {
		r.t.Fatalf("%s holds no next change todo row, want the one its change queued", key)
	}
	return *row
}

// matchedAt is the sequence the identity writeID is matched at (record.StatusWriteID.MatchedSeq),
// 0 while it is not, and -1 where the store keeps no identity of it.
func (r *waitRig) matchedAt(writeID string) int64 {
	r.t.Helper()
	var matched *int64
	err := r.pool.QueryRow(r.t.Context(), `select coalesce(matched_seq, 0) from status_write_ids where write_id = $1`, writeID).Scan(&matched)
	if err == pgx.ErrNoRows {
		return -1
	}
	if err != nil {
		r.t.Fatalf("read the identity %s: %v", writeID, err)
	}
	return *matched
}

// markedEvent is the event of the write writeID, key's next change's own todo, at seq, as the
// decoder reads it: written by the daemon's session, carrying the write's UUID at the event's own
// sequence and the issue as the record names it.
func (r *waitRig) markedEvent(key, writeID string, seq int64) intake.DispatchIssue {
	r.t.Helper()
	issue := r.issue(key)
	parent := ""
	if issue.Parent != nil {
		parent = *issue.Parent
	}
	return intake.DispatchIssue{Key: key, Seq: seq, Type: "issue.updated", Status: "todo", Title: issue.Title, Parent: parent, Rank: issue.Rank,
		HandedOver: issue.HandedOver, ResolvedRepo: waitRepo, DaemonActor: true, ClaimKnown: true, WriteID: writeID, WriteSeq: seq}
}

// changeStanding is everything of an issue on its next change that the event of the change's own
// todo write must not move: its generation, its change and the count of changes, its phase, its
// status and its hold, its gates, its notices and its status rows.
type changeStanding struct {
	generation, nextChange uint64
	changes                int
	phase                  phase.Phase
	status                 string
	hold                   *record.Hold
	gates                  map[record.DesignStep]record.DesignGate
	notices, statusRows    int
}

func (r *waitRig) standing(key string) changeStanding {
	r.t.Helper()
	issue := r.issue(key)
	return changeStanding{generation: issue.Generation, nextChange: issue.NextChange, changes: issue.NextChanges, phase: issue.Phase,
		status: issue.Status, hold: issue.Hold, gates: gatesOf(r.t, r.pool, key), notices: r.rows(key, string(record.OutboxKindNotice)),
		statusRows: r.rows(key, string(record.OutboxKindDispatchStatus))}
}

// movedNothing fails the test unless key stands as before stood after event, the event of its next
// change's own todo write: no generation, change, phase, status, hold or gate moved, no notice and
// no status row was queued, and the record took the event as an observation alone (keepStatus):
// Dispatch's todo and the event's sequence, so a later event that still shows todo is an edit and
// admission stops at its sequence fence. The identity is matched at the event's sequence.
func (r *waitRig) movedNothing(key string, before changeStanding, event intake.DispatchIssue) {
	r.t.Helper()
	if after := r.standing(key); !reflect.DeepEqual(after, before) {
		r.t.Fatalf("%s after the event of its change's own todo = %+v, want it as it stood, %+v", key, after, before)
	}
	reentry := ChildReenteredNotice(key, waitRoot)
	if slices.ContainsFunc(noticesOfKind(r.t, r.pool, key, "child-status"), func(n record.Notice) bool { return reflect.DeepEqual(n, reentry) }) {
		r.t.Fatalf("the child-status notices of %s hold its re-entry, want none: nothing re-entered", key)
	}
	if got := r.issue(key); got.DispatchStatus != "todo" || got.LastDispatchSeq != event.Seq {
		r.t.Fatalf("%s records Dispatch's %s at sequence %d, want the event's todo at %d", key, got.DispatchStatus, got.LastDispatchSeq, event.Seq)
	}
	if got := r.matchedAt(event.WriteID); got != event.Seq {
		r.t.Fatalf("the identity %s is matched at %d, want the event's sequence %d", event.WriteID, got, event.Seq)
	}
}

// startedChange is the rig's key merged and on the next change a failed after-merge check started
// at changeGeneration, its design gate approved: mergedChild for the child, mergedRoot for the root.
func startedChange(t *testing.T, rig *waitRig, key string) {
	t.Helper()
	merge := waitRootMerge
	if key == waitChild {
		merge = waitChildMerge
		mergedChild(t, rig)
	} else {
		mergedRoot(t, rig)
	}
	approvedGate(t, rig, key)
	rig.read(key, answerOf(key, nil, failing("c-after", merge)))
	rig.started(key, changeGeneration, 1)
}

// A child's next change ends with no pull request before admission promoted it: a read of its
// generation passes the check its change carries (endChange), so it stands in verifying again,
// with its testing status queued. The event of the change's own todo write then comes back. It
// moves nothing and tells nobody: the child stays at its generation in verifying, its gate and
// its status as they were. Read as a new todo, it re-entered the child at the next generation
// under its running root, out of verifying. The issue then goes on as it would without the event:
// its close waits, and its next passing read closes it on its checks.
func TestTheMarkedEventAfterTheChangeEndedLeavesTheIssueVerifying(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	startedChange(t, rig, waitChild)
	write := rig.keepWrite(waitChild)
	rig.readAt(waitChild, changeGeneration, answerOf(waitChild, nil, passing("c-after", waitChildMerge)))
	rig.stands(waitChild, phase.Verifying, "testing")
	before := rig.standing(waitChild)

	event := rig.markedEvent(waitChild, write, rig.issue(waitChild).LastDispatchSeq+1)
	rig.fact(event)

	rig.movedNothing(waitChild, before, event)
	if stored := rig.stored(waitChild); stored.Ended == nil || stored.Ended.Generation != changeGeneration || stored.Closed != nil {
		t.Fatalf("%s's stored wait = %+v, want its change %d ended and its close still waiting", waitChild, stored, changeGeneration)
	}
	rig.readAt(waitChild, changeGeneration, answerOf(waitChild, nil, passing("c-after", waitChildMerge)))
	closedOnChecks(t, rig, waitChild)
}

// A root's next change is held: its owner's stop_task stopped its one task, the project's default
// steps, in planning. The event of the change's own todo write then comes back. It moves nothing:
// the hold stands, at the change's generation. Read as a person's todo on a held root, it released
// the hold and started the stopped task again (releaseHeldRoot). The change then goes on as it
// would without the event: a later version of the plan that replaces the stopped task releases the
// hold at the same generation, and the root's start of the new task's first step is owed.
func TestTheMarkedEventOnAHeldRootReleasesNoHold(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	startedChange(t, rig, waitRoot)
	write := rig.keepWrite(waitRoot)
	firstStep(t, rig.pool, rig.engine, waitRoot)
	rig.stands(waitRoot, phase.Planning, "in_progress")
	if result := rig.fact(ownersStop(t, rig.issue(waitRoot), plan.DefaultTask)); result.Refusal != nil {
		t.Fatalf("the owner's stop of the change's task = %+v, want it taken", result.Refusal)
	}
	before := rig.standing(waitRoot)
	if before.phase != phase.Held || before.hold == nil || before.hold.Reason != record.HoldTaskStopped || before.hold.From != phase.Planning {
		t.Fatalf("%s after the stop stands in %s with hold %+v, want held from planning for its stopped task", waitRoot, before.phase, before.hold)
	}

	event := rig.markedEvent(waitRoot, write, rig.issue(waitRoot).LastDispatchSeq+1)
	rig.fact(event)

	rig.movedNothing(waitRoot, before, event)
	if task := taskOf(t, rig.pool, rig.engine, waitRoot); task.State != record.TaskStopped {
		t.Fatalf("the change's task after the event = %+v, want it still stopped", task)
	}

	mustTake(t, "a version replacing the stopped task", rig.fact(ownersPlan(t, waitRoot, changeGeneration, 1,
		givenTask(t, "Build the widget.", "implementer", "reviewer"))))
	released := rig.issue(waitRoot)
	if released.Generation != changeGeneration || released.NextChange != changeGeneration || released.Phase != phase.Implementing || released.Hold != nil {
		t.Fatalf("%s after the version stands at generation %d (change %d) in %s with hold %+v, want its change %d in implementing, unheld",
			waitRoot, released.Generation, released.NextChange, released.Phase, released.Hold, changeGeneration)
	}
	starts := roleStartsOf(t, rig.pool, waitRoot, claim.RoleImplementer)
	if len(starts) != 1 || starts[0].Phase != phase.Implementing || starts[0].Generation != changeGeneration {
		t.Fatalf("the implementer's starts of %s = %+v, want the one of the new task's first step at generation %d", waitRoot, starts, changeGeneration)
	}
}

// Two next changes of one issue each finished their todo row, and both identities are kept: the
// first change ended with no pull request, a new fail of its check started the second, and
// admission promoted the second into planning. The event of the first change's todo comes back
// only then, and moves nothing. The second change goes on: its own event matches too, and a
// passing read of its checks ends it. On a child the first event, read as a new todo, re-entered
// it at the next generation, and the second change never ended.
func TestTheMarkedEventOfTheFirstOfTwoChangesMovesNothing(t *testing.T) {
	t.Parallel()
	for _, key := range []string{waitChild, waitRoot} {
		t.Run(map[string]string{waitChild: "child", waitRoot: "root"}[key], func(t *testing.T) {
			t.Parallel()
			merge := map[string]string{waitChild: waitChildMerge, waitRoot: waitRootMerge}[key]
			rig := newWaitRig(t, "")
			startedChange(t, rig, key)
			first := rig.keepWrite(key)
			rig.ranOut(key, string(record.OutboxKindDispatchStatus))
			rig.readAt(key, changeGeneration, answerOf(key, nil, passing("c-after", merge)))
			rig.stands(key, phase.Verifying, "testing")
			rig.readAt(key, changeGeneration, answerOf(key, nil, failingAt("c-after", merge, "result-2")))
			rig.started(key, changeGeneration+1, 2)
			second := rig.keepWrite(key)
			rig.ranOut(key, string(record.OutboxKindDispatchStatus))
			firstStep(t, rig.pool, rig.engine, key)
			rig.stands(key, phase.Planning, "in_progress")
			before := rig.standing(key)

			early := rig.markedEvent(key, first, rig.issue(key).LastDispatchSeq+1)
			rig.fact(early)
			rig.movedNothing(key, before, early)

			own := rig.markedEvent(key, second, early.Seq+1)
			rig.fact(own)
			rig.movedNothing(key, before, own)

			rig.readAt(key, changeGeneration+1, answerOf(key, nil, passing("c-after", merge)))
			rig.stands(key, phase.Verifying, "testing")
			if got := rig.issue(key); got.Generation != changeGeneration+1 || got.NextChange != 0 {
				t.Fatalf("%s after the read stands at generation %d with change %d open, want its change %d ended", key, got.Generation,
					got.NextChange, changeGeneration+1)
			}
			if ended := rig.stored(key).Ended; ended == nil || ended.Generation != changeGeneration+1 || ended.PullRequest != 0 {
				t.Fatalf("the stored wait's end = %+v, want change %d ended with no pull request", ended, changeGeneration+1)
			}
		})
	}
}

// promotedChild is the rig's child on the next change a failed check started, which admission
// promoted into planning, with the identity of its todo write kept (keepWrite), whose UUID it
// answers.
func promotedChild(t *testing.T, rig *waitRig) string {
	t.Helper()
	startedChange(t, rig, waitChild)
	write := rig.keepWrite(waitChild)
	firstStep(t, rig.pool, rig.engine, waitChild)
	rig.stands(waitChild, phase.Planning, "in_progress")
	return write
}

// handOverFence is the rig's hand-over of the child as the close of its tree's linger at the rig's
// generation leaves it waiting: the fence of that hand-over (record.Handover) and the hand-over's
// status row, queued over the status Dispatch shows. A valid fence is one the linger still holds:
// a person closed the root, whose tree lingers at that generation. A stale one is one a reopen of
// the root cancelled.
func (r *waitRig) handOverFence(stale bool) record.Handover {
	r.t.Helper()
	fence := record.Handover{Issue: waitChild, Tree: waitRoot, Generation: waitGeneration}
	if !stale {
		root := r.issue(waitRoot)
		until := r.now.Add(time.Hour)
		root.Phase, root.Status, root.DispatchStatus, root.LingerUntil = phase.Done, record.DoneStatus, record.DoneStatus, &until
		seedIssue(r.t, r.pool, root)
	}
	applyInTx(r.t, r.pool, r.engine, func(ctx context.Context, tx pgx.Tx) error {
		if err := r.engine.store.PutHandover(ctx, tx, fence); err != nil {
			return err
		}
		if stale {
			if err := r.engine.store.CancelTreeHandovers(ctx, tx, waitRoot, waitGeneration); err != nil {
				return err
			}
			fence.Cancelled = true
		}
		return r.engine.enqueue(ctx, tx, waitChild, record.HandOverStatusWrite("todo", "in_progress", waitRoot, waitGeneration))
	})
	if root := r.issue(waitRoot); root.LingersAt(waitGeneration) == stale {
		r.t.Fatalf("%s lingers at generation %d = %t, want %t: the fence's own premise", waitRoot, waitGeneration, root.LingersAt(waitGeneration), !stale)
	}
	return fence
}

// fenceStands fails the test unless the child's hand-over fence is want, and no re-assert of its
// status is queued: neither the event of its change's own todo nor any delivery of it is the
// hand-over's todo, whatever the fence says (rejectStaleHandover).
func (r *waitRig) fenceStands(want record.Handover) {
	r.t.Helper()
	var got *record.Handover
	seedRecord(r.t, r.pool, func(tx pgx.Tx) error {
		var err error
		got, err = r.engine.store.Handover(r.t.Context(), tx, waitChild)
		return err
	})
	if got == nil || *got != want {
		r.t.Fatalf("the hand-over fence of %s = %+v, want it standing, %+v", waitChild, got, want)
	}
	if reasserts := r.reasserts(waitChild); reasserts != 0 {
		r.t.Fatalf("%s's re-assert rows = %d, want none", waitChild, reasserts)
	}
	if rows := r.rows(waitChild, string(record.OutboxKindDispatchStatus)); rows == 0 {
		r.t.Fatalf("%s holds no status row, want the hand-over's still waiting", waitChild)
	}
}

// reasserts is the number of key's re-assert status rows (record.ReassertStatusRow).
func (r *waitRig) reasserts(key string) int {
	r.t.Helper()
	var count int
	if err := r.pool.QueryRow(r.t.Context(), `select count(*) from outbox where issue = $1 and kind = 'dispatch_status' and payload->>'kind' = $2`,
		key, string(record.ReassertStatusRow)).Scan(&count); err != nil {
		r.t.Fatalf("count %s's re-assert rows: %v", key, err)
	}
	return count
}

// A hand-over row of the child waits, queued while its change's todo row was unfinished, with its
// fence: one the linger of the child's tree still holds, and one a reopen of the root cancelled.
// The event of the change's own todo write then comes back, labelled, as a hand-over's own todo
// comes. It moves nothing, the fence stands and nothing is re-asserted: the event is not the
// hand-over's. Read as the hand-over's todo, a stale fence was deleted and the child's status
// re-asserted over the todo (rejectStaleHandover), and the hand-over's own event then found no
// fence.
func TestTheMarkedEventLeavesAWaitingHandOver(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		stale bool
	}{
		{name: "valid fence"},
		{name: "stale fence", stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			write := promotedChild(t, rig)
			fence := rig.handOverFence(tc.stale)
			before := rig.standing(waitChild)

			event := rig.markedEvent(waitChild, write, rig.issue(waitChild).LastDispatchSeq+1)
			event.HandedOver = true
			rig.fact(event)

			rig.movedNothing(waitChild, before, event)
			rig.fenceStands(fence)
		})
	}
}

// The event of a child's change's own todo write is delivered again after the consumer matched it:
// a JetStream redelivery, or an operator's replay of a give-up. A stale hand-over fence of the
// child stands in the store by then. The delivery records nothing, deletes no fence and re-asserts
// nothing, whether the identity is still kept, matched (row 3 of ownNextChangeWrite), or the sweep
// has retired it since the record passed its write (row 4). Read as a stale hand-over's todo, it
// deleted the fence and queued a re-assert of the child's status.
func TestARedeliveredMarkedEventMovesNothing(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		swept bool
	}{
		{name: "identity matched"},
		{name: "identity swept", swept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			write := promotedChild(t, rig)
			event := rig.markedEvent(waitChild, write, rig.issue(waitChild).LastDispatchSeq+1)
			event.HandedOver = true
			rig.fact(event)
			if tc.swept {
				rig.ranOut(waitChild, string(record.OutboxKindDispatchStatus))
				applyInTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
					swept, err := rig.engine.store.SweepStatusWrites(ctx, tx, "LEGION")
					if err == nil && swept != 1 {
						t.Errorf("the sweep retired %d identities, want the child's one", swept)
					}
					return err
				})
				if got := rig.matchedAt(write); got != -1 {
					t.Fatalf("the identity %s after the sweep is matched at %d, want it retired", write, got)
				}
			}
			fence := rig.handOverFence(true)
			recorded := rig.issue(waitChild)
			before := rig.standing(waitChild)

			rig.fact(event)

			if after := rig.issue(waitChild); !reflect.DeepEqual(withoutMovedAt(after), withoutMovedAt(recorded)) {
				t.Fatalf("%s after the delivery again = %+v, want it as it stood, %+v", waitChild, after, recorded)
			}
			if after := rig.standing(waitChild); !reflect.DeepEqual(after, before) {
				t.Fatalf("%s after the delivery again = %+v, want it as it stood, %+v", waitChild, after, before)
			}
			rig.fenceStands(fence)
			if want := map[bool]int64{false: event.Seq, true: -1}[tc.swept]; rig.matchedAt(write) != want {
				t.Fatalf("the identity %s after the delivery again is matched at %d, want %d", write, rig.matchedAt(write), want)
			}
		})
	}
}

// withoutMovedAt is issue with the moment the daemon last saw it move taken off, which every write
// of a record stamps from the database's clock.
func withoutMovedAt(issue record.Issue) record.Issue {
	issue.MovedAt = time.Time{}
	return issue
}

// After the event of a child's change's own todo write was matched, Dispatch shows todo, and the
// record says so (keepStatus). A later event that still shows todo is an edit: a person's re-rank,
// the label put on, a session's claim. It moves nothing, and the record takes what it changed.
// Unmatched, the record still showed the status before the todo, so each such edit read as a move
// to todo and re-entered the child.
func TestALaterEditThatStillShowsTodoIsAnEditAfterTheMarkedEvent(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(event intake.DispatchIssue) intake.DispatchIssue
		took func(issue record.Issue) bool
	}{
		{name: "rank", edit: func(e intake.DispatchIssue) intake.DispatchIssue { e.Rank, e.PersonActor = "W", "a-person"; return e },
			took: func(issue record.Issue) bool { return issue.Rank == "W" }},
		{name: "label", edit: func(e intake.DispatchIssue) intake.DispatchIssue {
			e.HandedOver, e.PersonActor = true, "a-person"
			return e
		},
			took: func(issue record.Issue) bool { return issue.HandedOver }},
		{name: "claim", edit: func(e intake.DispatchIssue) intake.DispatchIssue {
			e.ClaimedBy, e.ActorSession = "ses-elsewhere", "ses-elsewhere"
			return e
		}, took: func(record.Issue) bool { return true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			write := promotedChild(t, rig)
			before := rig.standing(waitChild)
			event := rig.markedEvent(waitChild, write, rig.issue(waitChild).LastDispatchSeq+1)
			rig.fact(event)
			rig.movedNothing(waitChild, before, event)

			edit := event
			edit.WriteID, edit.DaemonActor, edit.Seq = "", false, event.Seq+1
			edit = tc.edit(edit)
			rig.fact(edit)

			if after := rig.standing(waitChild); !reflect.DeepEqual(after, before) {
				t.Fatalf("%s after the %s edit = %+v, want it as it stood, %+v", waitChild, tc.name, after, before)
			}
			got := rig.issue(waitChild)
			if got.DispatchStatus != "todo" || got.LastDispatchSeq != edit.Seq || !tc.took(got) {
				t.Fatalf("%s after the %s edit records Dispatch's %s at sequence %d (%+v), want the edit taken at %d with todo kept",
					waitChild, tc.name, got.DispatchStatus, got.LastDispatchSeq, got, edit.Seq)
			}
		})
	}
}

// A store that lost the identity of the child's change's todo write, and the event of that write
// then comes back new to the record: the consumer cannot tell it from any other todo, so it acts
// as main does, which re-enters the child at the next generation under its running root, and tells
// its architect so. A Warn line names the issue and the write the daemon keeps no identity of.
func TestAMarkedEventTheDaemonKeepsNoIdentityForTakesMainsPath(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	var logged bytes.Buffer
	rig.engine.log = slog.New(slog.NewJSONHandler(&logged, nil))
	startedChange(t, rig, waitChild)
	firstStep(t, rig.pool, rig.engine, waitChild)
	rig.stands(waitChild, phase.Planning, "in_progress")
	lost := uuid.NewString()
	told := noticesOfKind(t, rig.pool, waitChild, "child-status")

	event := rig.markedEvent(waitChild, lost, rig.issue(waitChild).LastDispatchSeq+1)
	rig.fact(event)

	got := rig.issue(waitChild)
	if got.Generation != changeGeneration+1 || got.Phase != phase.Admitted || got.Status != "todo" || got.DispatchStatus != "todo" ||
		got.NextChange != 0 || got.LastDispatchSeq != event.Seq || got.ReadmittedGeneration != changeGeneration+1 || got.ReadmittedSeq != event.Seq {
		t.Fatalf("%s after the unmatched event = %+v, want main's re-entry: generation %d at admitted with todo, no change open, readmitted by the event at %d",
			waitChild, got, changeGeneration+1, event.Seq)
	}
	if notices := noticesOfKind(t, rig.pool, waitChild, "child-status"); !reflect.DeepEqual(notices, append(told, ChildReenteredNotice(waitChild, waitRoot))) {
		t.Fatalf("the child-status notices of %s = %+v, want the start's, then main's one re-entry notice", waitChild, notices)
	}
	warned := logLines(t, &logged, slog.LevelWarn, "keeps no identity")
	if len(warned) != 1 || warned[0]["issue"] != waitChild || warned[0]["write"] != lost || warned[0]["seq"] != float64(event.Seq) {
		t.Fatalf("the Warn lines of the unmatched event = %+v, want one naming %s, the write %s and sequence %d:\n%s", warned, waitChild, lost,
			event.Seq, logged.String())
	}
}

// The event of a child's change's own todo write changes what Dispatch shows of the child, so it
// asks the root above it, which waits in verifying for its checks, to read them again, as the
// echo of any daemon write does on main: a read made before the write reached Dispatch saw the old
// status. It moves nothing else.
func TestTheMarkedEventAsksTheVerifyingParentToReadAsMainsEchoDoes(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	rig.seedRoot(phase.Merging, "retro")
	rig.mergeRoot()
	rig.stands(waitRoot, phase.Verifying, "testing")
	rig.seedChild(waitChild, phase.Merging, "retro")
	rig.mergeChild()
	rig.read(waitChild, answerOf(waitChild, nil, failing("c-after", waitChildMerge)))
	rig.started(waitChild, changeGeneration, 1)
	write := rig.keepWrite(waitChild)
	rig.ranOut(waitRoot, string(record.OutboxKindCloseRead))
	before := rig.standing(waitChild)

	event := rig.markedEvent(waitChild, write, rig.issue(waitChild).LastDispatchSeq+1)
	rig.fact(event)

	rig.movedNothing(waitChild, before, event)
	if got := rig.rows(waitRoot, string(record.OutboxKindCloseRead)); got != 1 {
		t.Fatalf("%s's close_read rows after its child's event = %d, want one: the root in verifying reads its children again", waitRoot, got)
	}
}

// The sweep retires an identity of a next change's todo write once its outbox row is gone and the
// issue's record has passed its read sequence: the write's event, if it landed, is at or below the
// record's sequence and comes back already applied. It runs at the start of the status repair, at
// boot and on the controller's tick, and logs at Debug how many it retired. It keeps an identity
// whose row still runs, one the record has not passed, and one of another project's issue.
func TestTheSweepRetiresOnlyIdentitiesTheRecordPassedWhoseRowIsGone(t *testing.T) {
	t.Parallel()
	const passed, running, notPassed, other = "LEGION-301", "LEGION-302", "LEGION-303", "ACME-304"
	for _, tc := range []struct {
		trigger string
		fact    intake.Fact
	}{
		{trigger: "boot", fact: intake.DaemonBooted{Boot: 1}},
		{trigger: "tick", fact: intake.ControllerTick{}},
	} {
		t.Run(tc.trigger, func(t *testing.T) {
			t.Parallel()
			rig := newWaitRig(t, "")
			var logged bytes.Buffer
			rig.engine.log = slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
			ids := map[string]string{}
			for _, key := range []string{passed, running, notPassed, other} {
				project := "LEGION"
				if key == other {
					project = "ACME"
				}
				seedIssue(t, rig.pool, record.Issue{Key: key, Repo: waitRepo, DefaultBranch: "main", GitHubRepo: waitRepo, Tree: key, Project: project,
					Title: key, Phase: phase.Implementing, Generation: 1, Status: "in_progress", DispatchStatus: "in_progress", Rank: "U", LastDispatchSeq: 5})
				// The row of each identity is gone, its id never an outbox row's, but running's, which
				// still waits in the outbox.
				row := int64(900000 + len(ids))
				if key == running {
					applyInTx(t, rig.pool, rig.engine, func(ctx context.Context, tx pgx.Tx) error {
						return rig.engine.enqueue(ctx, tx, key, record.NextChangeStatusWrite("todo", "testing"))
					})
					row = rig.newestNextChangeRow(key)
				}
				readSeq := int64(4)
				if key == notPassed {
					readSeq = 5
				}
				ids[key] = uuid.NewString()
				// The test puts each identity in the store itself: it tests the sweep, not the outbox.
				if _, err := rig.pool.Exec(t.Context(), `insert into status_write_ids (write_id, issue, outbox_row, read_seq) values ($1, $2, $3, $4)`,
					ids[key], key, row, readSeq); err != nil {
					t.Fatalf("keep the identity of %s: %v", key, err)
				}
			}

			rig.fact(tc.fact)

			for key, id := range ids {
				if kept := rig.matchedAt(id) != -1; kept != (key != passed) {
					t.Errorf("the identity of %s kept = %t after the %s, want %t", key, kept, tc.trigger, key != passed)
				}
			}
			swept := logLines(t, &logged, slog.LevelDebug, "retired the identities")
			if len(swept) != 1 || swept[0]["trigger"] != tc.trigger || swept[0]["swept"] != float64(1) {
				t.Fatalf("the sweep's Debug lines = %+v, want one at the %s naming one identity retired", swept, tc.trigger)
			}
		})
	}
}

// matchedThenMovedOn is the rig's promoted child (promotedChild) with the event of its change's own
// todo write applied at 20, labelled as a hand-over's own todo comes, which matched the identity
// there, and a person's re-rank at 40 after it, an edit that still shows todo, which the record
// took. It answers the write's UUID and its event.
func (r *waitRig) matchedThenMovedOn() (string, intake.DispatchIssue) {
	r.t.Helper()
	write := promotedChild(r.t, r)
	if seq := r.issue(waitChild).LastDispatchSeq; seq >= 20 {
		r.t.Fatalf("%s records sequence %d before its change's own todo, want one below 20", waitChild, seq)
	}
	event := r.markedEvent(waitChild, write, 20)
	event.HandedOver = true
	r.fact(event)
	if got := r.matchedAt(write); got != 20 {
		r.t.Fatalf("the identity %s is matched at %d after its event, want 20", write, got)
	}
	edit := event
	edit.WriteID, edit.WriteSeq, edit.DaemonActor, edit.Seq, edit.Rank, edit.PersonActor = "", 0, false, 40, "W", "a-person"
	r.fact(edit)
	if got := r.issue(waitChild); got.LastDispatchSeq != 40 || got.Rank != "W" {
		r.t.Fatalf("%s after the person's re-rank records rank %s at sequence %d, want W at 40", waitChild, got.Rank, got.LastDispatchSeq)
	}
	return write, event
}

// logLines is each line of logged at level whose message holds text, decoded.
func logLines(t *testing.T, logged *bytes.Buffer, level slog.Level, text string) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode the log line %q: %v", line, err)
		}
		if entry["level"] == level.String() && strings.Contains(entry["msg"].(string), text) {
			lines = append(lines, entry)
		}
	}
	return lines
}

// copiedWarned fails the test unless logged holds one Warn line of a fact that carries a copy of
// write, matched at 20, naming the child, the UUID, the match, and the copy's sequences at seq.
func copiedWarned(t *testing.T, logged *bytes.Buffer, write string, seq int64) {
	t.Helper()
	lines := logLines(t, logged, slog.LevelWarn, "is not that write's matched event")
	if len(lines) != 1 || lines[0]["issue"] != waitChild || lines[0]["write"] != write || lines[0]["matched_seq"] != float64(20) ||
		lines[0]["write_seq"] != float64(seq) || lines[0]["seq"] != float64(seq) {
		t.Fatalf("the Warn lines of the copy = %+v, want one naming %s, the write %s matched at 20, and the copy's write_seq and seq %d:\n%s",
			lines, waitChild, write, seq, logged.String())
	}
}

// The event of a child's change's own todo write was matched at 20, and the record then took a
// person's edit at 40. A stale hand-over fence of the child stands when the event is delivered
// again, a JetStream redelivery or an operator's replay of a give-up: it is the event the identity
// matched, so it records nothing, deletes no fence and re-asserts nothing, and the match stays at
// 20. Taken down main's path, the daemon's labelled todo met the stale fence (rejectStaleHandover),
// which deleted it and queued a re-assert of the child's status.
func TestTheRedeliveredMarkedEventAfterTheRecordMovedOnMovesNothing(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	write, event := rig.matchedThenMovedOn()
	fence := rig.handOverFence(true)
	recorded, before := rig.issue(waitChild), rig.standing(waitChild)

	rig.fact(event)

	if after := rig.issue(waitChild); !reflect.DeepEqual(withoutMovedAt(after), withoutMovedAt(recorded)) {
		t.Fatalf("%s after the delivery again = %+v, want it as it stood, %+v", waitChild, after, recorded)
	}
	if after := rig.standing(waitChild); !reflect.DeepEqual(after, before) {
		t.Fatalf("%s after the delivery again = %+v, want it as it stood, %+v", waitChild, after, before)
	}
	rig.fenceStands(fence)
	if got := rig.matchedAt(write); got != 20 {
		t.Fatalf("the identity %s after the delivery again is matched at %d, want 20", write, got)
	}
}

// A write after the child's change's own todo carries a copy of that write's UUID, which the
// identity matched at 20: a daemon-authored labelled todo at 30, as a hand-over's own todo comes.
// It is delivered after the record took a person's edit at 40, while a stale hand-over fence of
// the child stands. It is not the write's own event, so it takes main's path, with a Warn line
// naming the issue, the UUID, the match and the copy's sequences: rejectStaleHandover deletes the
// stale fence and queues a re-assert of the child's status over the todo, the record keeps what it
// took at 40, and the match stays at 20. Consumed as the write's own, it left the stale fence
// standing and re-asserted nothing.
func TestACopiedMatchedUUIDBelowTheRecordMeetsTheStaleHandOverFence(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	var logged bytes.Buffer
	rig.engine.log = slog.New(slog.NewJSONHandler(&logged, nil))
	write, event := rig.matchedThenMovedOn()
	rig.handOverFence(true)
	recorded := rig.issue(waitChild)
	copied := event
	copied.Seq, copied.WriteSeq = 30, 30

	rig.fact(copied)

	var fence *record.Handover
	seedRecord(t, rig.pool, func(tx pgx.Tx) error {
		var err error
		fence, err = rig.engine.store.Handover(t.Context(), tx, waitChild)
		return err
	})
	if fence != nil {
		t.Fatalf("the hand-over fence of %s after the copy = %+v, want it deleted by main's rejectStaleHandover", waitChild, fence)
	}
	if reasserts := rig.reasserts(waitChild); reasserts != 1 {
		t.Fatalf("%s's re-assert rows after the copy = %d, want main's one", waitChild, reasserts)
	}
	if after := rig.issue(waitChild); !reflect.DeepEqual(withoutMovedAt(after), withoutMovedAt(recorded)) {
		t.Fatalf("%s after the copy = %+v, want what the record took at 40, %+v", waitChild, after, recorded)
	}
	if got := rig.matchedAt(write); got != 20 {
		t.Fatalf("the identity %s after the copy is matched at %d, want 20", write, got)
	}
	copiedWarned(t, &logged, write, 30)
}

// doneOutcome is what a person's done of the child at 30 left: the child's record, the moment it
// moved taken off, and every outbox row the done queued, each by its issue, its kind and its
// payload.
type doneOutcome struct {
	issue  record.Issue
	queued []string
}

// doneAfterMatch is a person's done of the rig's child at 30, after the event of its change's own
// todo write matched the identity at 20, and what it left. The done carries a copy of the write's
// UUID at its own sequence where copies is set, and no write id otherwise. It answers the UUID.
func (r *waitRig) doneAfterMatch(copies bool) (string, doneOutcome) {
	r.t.Helper()
	write := promotedChild(r.t, r)
	event := r.markedEvent(waitChild, write, 20)
	r.fact(event)
	if got := r.matchedAt(write); got != 20 {
		r.t.Fatalf("the identity %s is matched at %d after its event, want 20", write, got)
	}
	var mark int64
	if err := r.pool.QueryRow(r.t.Context(), `select coalesce(max(id), 0) from outbox`).Scan(&mark); err != nil {
		r.t.Fatalf("read the newest outbox row: %v", err)
	}
	done := event
	done.Seq, done.Type, done.Status, done.DaemonActor, done.PersonActor = 30, "issue.closed", record.DoneStatus, false, "a-person"
	done.WriteID, done.WriteSeq = "", 0
	if copies {
		done.WriteID, done.WriteSeq = write, 30
	}
	r.fact(done)
	rows, err := r.pool.Query(r.t.Context(), `select issue, kind, payload from outbox where id > $1 order by id`, mark)
	if err != nil {
		r.t.Fatalf("read the outbox after row %d: %v", mark, err)
	}
	defer rows.Close()
	outcome := doneOutcome{issue: withoutMovedAt(r.issue(waitChild)), queued: []string{}}
	for rows.Next() {
		var issue, kind string
		var payload []byte
		if err := rows.Scan(&issue, &kind, &payload); err != nil {
			r.t.Fatalf("scan an outbox row: %v", err)
		}
		outcome.queued = append(outcome.queued, issue+" "+kind+" "+string(payload))
	}
	if err := rows.Err(); err != nil {
		r.t.Fatalf("read the outbox after row %d: %v", mark, err)
	}
	return write, outcome
}

// A write after the child's change's own todo carries a copy of that write's UUID, which the
// identity matched at 20: a person's done at 30, new to the record. It is not the write's own
// event, so it acts as on main, with a Warn line: the child leaves the workflow, its phase done and
// its leave's rows queued, and what it leaves, the child's record and every row it queues, is by
// value what the same done with no write id leaves on a second rig brought to the same point; the
// match stays at 20. Consumed as the write's own, it recorded nothing and moved nothing: the child
// kept running, and admission's observation then wrote done into the record of a running issue.
func TestALaterWriteThatCopiesAMatchedUUIDActsAsOnMain(t *testing.T) {
	t.Parallel()
	rig := newWaitRig(t, "")
	var logged bytes.Buffer
	rig.engine.log = slog.New(slog.NewJSONHandler(&logged, nil))
	write, got := rig.doneAfterMatch(true)
	_, want := newWaitRig(t, "").doneAfterMatch(false)

	if got.issue.Phase != phase.Done || len(got.queued) == 0 {
		t.Fatalf("%s after the copy stands in %s with %d rows queued, want it out of the workflow at done, its leave's rows queued", waitChild,
			got.issue.Phase, len(got.queued))
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s after the done that copies the UUID = %+v\nwant main's, the same done with no write id: %+v", waitChild, got, want)
	}
	if matched := rig.matchedAt(write); matched != 20 {
		t.Fatalf("the identity %s after the copy is matched at %d, want 20", write, matched)
	}
	copiedWarned(t, &logged, write, 30)
}
