package admit

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// The tests of the event of a next change's own todo write (record.NextChangeStatusRow) with the
// workflow's handler and admission's run in the order the daemon runs them, and of every other todo
// of an issue on its next change. The outbox sends that write marked with its UUID, Dispatch stores
// the UUID on the write's own event alone (intake.DispatchIssue.WriteID), and the boot listing's
// preparation names it on a listed fact whose newest status change is that write (the daemon's
// listedWrite). Each test that keeps an identity puts it in the store itself, as the outbox's
// pre-send commits it, and each listed fact that carries a write id is given it here, as that
// preparation gives it: they test the consumer and admission, not the HTTP write or the read of
// the event log, which the outbox's tests, the daemon's listing tests and the scratch-Dispatch rig
// prove.

// The tree of these tests: the root ncwRoot works in implementing on pull request #21's tree, and
// its child ncwChild merged #31; or the root alone merged #21.
const (
	ncwRoot  = "LEGION-870"
	ncwChild = "LEGION-871"
)

// ncwRig is one project's store with an admission of two slots and its engine, which every fact
// goes through in handler order (the workflow's handler, then admission's). identity says whether
// the start of a next change keeps the identity of its todo write (keepWrite), which the tests
// that run with and without one set.
type ncwRig struct {
	t         *testing.T
	pool      *pgxpool.Pool
	admission *Admission
	identity  bool
	write     string
	facts     int
}

func newNCWRig(t *testing.T, identity bool) *ncwRig {
	t.Helper()
	return &ncwRig{t: t, pool: migratedPool(t), admission: quiet(t, 2), identity: identity}
}

// apply applies fact from source through the workflow's handler and admission's, under an id of
// its own, and answers its result.
func (r *ncwRig) apply(source string, fact intake.Fact) intake.Result {
	r.t.Helper()
	r.facts++
	result, err := applyRankedFact(r.t, context.Background(), r.pool, source, "ncw-"+strconv.Itoa(r.facts), fact, r.admission.engine, r.admission)
	if err != nil {
		r.t.Fatalf("apply fact %d (%T): %v", r.facts, fact, err)
	}
	return result
}

// approveGate records key's design gate approved, which the line reads before it starts a tree's
// member.
func (r *ncwRig) approveGate(key string) {
	r.t.Helper()
	approved := 1
	inTx(r.t, r.pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutGate(context.Background(), tx, record.DesignGate{Issue: key, ArtifactID: "artifact-" + key, LatestVersion: 1,
			ApprovedVersion: &approved}); err != nil {
			r.t.Fatalf("approve the gate of %s: %v", key, err)
		}
	})
}

// childOnChange is the child on the next change a failed check after its merge started, at
// generation 2 and admitted, under the root that works in implementing, both with their gates
// approved. Where the rig keeps identities, the change's todo write is kept (keepWrite).
func (r *ncwRig) childOnChange() {
	r.t.Helper()
	seedSlottedInPhase(r.t, r.pool, testProject, ncwRoot, "B", phase.Implementing, func(root *record.Issue) {
		root.DispatchStatus, root.LastDispatchSeq = "in_progress", 1
	})
	parent := ncwRoot
	putIssue(r.t, r.pool, record.Issue{Key: ncwChild, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets", Project: testProject,
		Title: ncwChild, Tree: ncwRoot, Parent: &parent, Phase: phase.Merging, Generation: 1, Status: "retro", DispatchStatus: "retro", Rank: "B1",
		LastDispatchSeq: 1})
	r.approveGate(ncwRoot)
	r.approveGate(ncwChild)
	rcPullRequest(r.t, r.pool, ncwChild, 31)
	rcMerge(r.t, r.pool, r.admission, ncwChild, 31)
	rcRead(r.t, r.pool, r.admission, ncwChild, 1, time.Second, rcCheck(ncwChild, 31, "result-1"))
	r.changed(ncwChild)
}

// rootOnChange is the root on the next change a failed check after its merge started, at
// generation 2 and admitted, its gate approved. Where the rig keeps identities, the change's todo
// write is kept (keepWrite).
func (r *ncwRig) rootOnChange() {
	r.t.Helper()
	seedSlottedInPhase(r.t, r.pool, testProject, ncwRoot, "B", phase.Merging, func(root *record.Issue) {
		root.Status, root.DispatchStatus, root.LastDispatchSeq = "retro", "retro", 1
	})
	r.approveGate(ncwRoot)
	rcPullRequest(r.t, r.pool, ncwRoot, 21)
	rcMerge(r.t, r.pool, r.admission, ncwRoot, 21)
	rcRead(r.t, r.pool, r.admission, ncwRoot, 1, time.Second, rcCheck(ncwRoot, 21, "result-1"))
	r.changed(ncwRoot)
}

// changed fails the test unless key stands on its next change 2, admitted with the record's
// status todo, and keeps the identity of the change's todo write where the rig keeps them.
func (r *ncwRig) changed(key string) {
	r.t.Helper()
	rcChanged(r.t, r.pool, key, 2, 1)
	if got := issue(r.t, r.pool, key); got.Phase != phase.Admitted || got.Status != "todo" {
		r.t.Fatalf("%s on its change stands in %s with %s, want admitted with todo", key, got.Phase, got.Status)
	}
	if r.identity {
		r.write = r.keepWrite(key)
	}
}

// promote is the admission pass of the controller's tick, which promotes key's change into
// planning, the first of the default steps, and writes in_progress for it.
func (r *ncwRig) promote(key string) {
	r.t.Helper()
	tick(r.t, r.pool, r.admission, "tick-"+strconv.Itoa(r.facts))
	if got := issue(r.t, r.pool, key); got.Phase != phase.Planning || got.Status != "in_progress" || got.Generation != 2 {
		r.t.Fatalf("%s after the pass stands at generation %d in %s with %s, want its change promoted into planning with in_progress", key, got.Generation,
			got.Phase, got.Status)
	}
}

// keepWrite puts in the store the identity of key's newest next-change todo row, as the outbox's
// pre-send commits it before the write goes (record.Store.PutStatusWriteAttempt): a UUID of the row,
// read at the sequence the record holds now, not yet matched. It answers the UUID. The test puts
// it there itself: it tests the consumer, not the HTTP write.
func (r *ncwRig) keepWrite(key string) string {
	r.t.Helper()
	var row *int64
	if err := r.pool.QueryRow(context.Background(), `select max(id) from outbox where issue = $1 and kind = 'dispatch_status' and payload->>'kind' = $2`,
		key, string(record.NextChangeStatusRow)).Scan(&row); err != nil || row == nil {
		r.t.Fatalf("read %s's next change todo row = %v, %v; want the one its change queued", key, row, err)
	}
	writeID := uuid.NewString()
	if _, err := r.pool.Exec(context.Background(), `insert into status_write_ids (write_id, issue, outbox_row, read_seq) values ($1, $2, $3, $4)`,
		writeID, key, *row, issue(r.t, r.pool, key).LastDispatchSeq); err != nil {
		r.t.Fatalf("keep the identity of %s's next change todo row %d: %v", key, *row, err)
	}
	return writeID
}

// matchedAt is the sequence the identity writeID is matched at (record.StatusWriteID.MatchedSeq),
// 0 while it is not, and -1 where the store keeps no identity of it.
func (r *ncwRig) matchedAt(writeID string) int64 {
	r.t.Helper()
	var matched int64
	err := r.pool.QueryRow(context.Background(), `select coalesce(matched_seq, 0) from status_write_ids where write_id = $1`, writeID).Scan(&matched)
	if err == pgx.ErrNoRows {
		return -1
	}
	if err != nil {
		r.t.Fatalf("read the identity %s: %v", writeID, err)
	}
	return matched
}

// lastRow is the id of the newest outbox row, 0 for none: what a move queues is every row after it.
func (r *ncwRig) lastRow() int64 {
	r.t.Helper()
	var id *int64
	if err := r.pool.QueryRow(context.Background(), `select max(id) from outbox`).Scan(&id); err != nil {
		r.t.Fatalf("read the newest outbox row: %v", err)
	}
	if id == nil {
		return 0
	}
	return *id
}

// queuedSince is every outbox row after mark, oldest first, as effects reads the outbox (no step
// record, no task-less start of a phase, no row of the state lane), each named by its issue and
// what it does: a status write by its kind, its status and the status it is written over, a notice
// by its kind, its role and its reason, a supervise request by its op, role, phase and generation
// and whether it carries a task, and any other row by its kind.
func (r *ncwRig) queuedSince(mark int64) []string {
	r.t.Helper()
	rows, err := r.pool.Query(context.Background(), `select id, kind, issue, payload from outbox where `+notStateRows+` and id > $1 order by id`, mark)
	if err != nil {
		r.t.Fatalf("read the outbox after row %d: %v", mark, err)
	}
	defer rows.Close()
	queued := []string{}
	for rows.Next() {
		var row record.OutboxRow
		if err := rows.Scan(&row.ID, &row.Kind, &row.Issue, &row.Payload); err != nil {
			r.t.Fatalf("scan an outbox row: %v", err)
		}
		if row.Kind == record.OutboxKindStepRecord {
			continue
		}
		payload, err := record.DecodeOutboxPayload(row)
		if err != nil {
			r.t.Fatalf("decode outbox row %d: %v", row.ID, err)
		}
		switch p := payload.(type) {
		case record.StatusWrite:
			queued = append(queued, statusRow(row.Issue, p))
		case record.Notice:
			queued = append(queued, noticeRow(row.Issue, p))
		case record.SuperviseRequest:
			if p.Op == "start" && p.Task == "" && p.Phase != "" {
				continue
			}
			queued = append(queued, superviseRow(row.Issue, p.Op, p.Role, p.Phase, p.Generation, p.Task != ""))
		default:
			queued = append(queued, row.Issue+" "+string(row.Kind))
		}
	}
	if err := rows.Err(); err != nil {
		r.t.Fatalf("read the outbox after row %d: %v", mark, err)
	}
	return queued
}

func statusRow(key string, write record.StatusWrite) string {
	return fmt.Sprintf("%s status %s %s over %s", key, write.Kind, write.Status, write.ObservedStatus)
}

func noticeRow(key string, notice record.Notice) string {
	return fmt.Sprintf("%s notice %s to %s: %s", key, notice.Kind, notice.Role, notice.Reason)
}

func superviseRow(key string, op record.SuperviseOp, role claim.Role, at phase.Phase, generation uint64, tasked bool) string {
	text := fmt.Sprintf("%s %s %s %s generation %d", key, op, role, at, generation)
	if tasked {
		text += " with its task"
	}
	return text
}

// ncwStanding is what an issue on its next change holds that the event of the change's own todo
// write must not move: its generation, its change and its count of changes, its phase, its status
// and its hold, and its gates.
type ncwStanding struct {
	generation, nextChange uint64
	changes                int
	phase                  phase.Phase
	status                 string
	hold                   *record.Hold
	gates                  map[record.DesignStep]record.DesignGate
}

func (r *ncwRig) standing(key string) ncwStanding {
	r.t.Helper()
	got := issue(r.t, r.pool, key)
	var gates map[record.DesignStep]record.DesignGate
	inTx(r.t, r.pool, func(tx pgx.Tx) {
		var err error
		if gates, err = record.NewStore().GatesOf(context.Background(), tx, key); err != nil {
			r.t.Fatalf("read the gates of %s: %v", key, err)
		}
	})
	return ncwStanding{generation: got.Generation, nextChange: got.NextChange, changes: got.NextChanges, phase: got.Phase, status: got.Status,
		hold: got.Hold, gates: gates}
}

// movedNothing fails the test unless key stands as before stood after a fact at seq that carried
// the write of its change's own todo (the write's event, or a listing whose newest status change it
// is), the fact queued no row of any kind since mark (no status, no re-entry or child-status notice,
// no start), and the record took the fact as an observation alone, with its status kept
// (workflow's keepStatus): Dispatch's todo and the fact's sequence, so admission stopped at its
// sequence fence and a later fact that still shows todo is an edit. The identity is matched at
// matched, the sequence of the write's status event: the event's own, or the change the listing's
// preparation named the write from.
func (r *ncwRig) movedNothing(key string, before ncwStanding, seq, matched, mark int64) {
	r.t.Helper()
	if after := r.standing(key); !reflect.DeepEqual(after, before) {
		r.t.Fatalf("%s after its change's own todo = %+v, want it as it stood, %+v", key, after, before)
	}
	if queued := r.queuedSince(mark); len(queued) != 0 {
		r.t.Fatalf("its change's own todo queued %q, want nothing", queued)
	}
	if got := issue(r.t, r.pool, key); got.DispatchStatus != "todo" || got.LastDispatchSeq != seq {
		r.t.Fatalf("%s records Dispatch's %s at sequence %d, want todo at %d", key, got.DispatchStatus, got.LastDispatchSeq, seq)
	}
	if got := r.matchedAt(r.write); got != matched {
		r.t.Fatalf("the identity %s is matched at %d, want %d", r.write, got, matched)
	}
}

// markedEvent is the event of the write writeID, key's next change's own todo, at seq, as the
// decoder reads it: written by the daemon's session, carrying the write's UUID at the event's own
// sequence.
func markedEvent(key, writeID string, seq int64) intake.DispatchIssue {
	fact := intake.DispatchIssue{Key: key, Seq: seq, Type: "issue.updated", Status: "todo", Title: key, Rank: "B", HandedOver: true,
		ResolvedRepo: "acme/widgets", DaemonActor: true, ClaimKnown: true, WriteID: writeID, WriteSeq: seq}
	if key == ncwChild {
		fact.Parent, fact.Rank, fact.HandedOver = ncwRoot, "B1", false
	}
	return fact
}

// A child's and a root's next change, each promoted by admission's pass into planning, and the
// event of the change's own todo write coming back only then. The event goes through the
// workflow's handler and admission's, in that order, and moves nothing: no generation, change,
// phase, status, gate or hold, no notice of a re-entry or a child's status and no row queued;
// Dispatch's todo and the event's sequence are recorded, and the root's status is not written
// over. Read as a new todo, it re-entered the child at the next generation (ReenterChild), whose
// change no read could end, and admission's observation wrote todo over the root's in_progress.
// The change then goes on: a passing read of its checks ends it with no pull request.
func TestTheMarkedEventOfANextChangesTodoAfterPromotionMovesNothing(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, key string
		number    int
		onChange  func(r *ncwRig)
	}{
		{name: "child", key: ncwChild, number: 31, onChange: (*ncwRig).childOnChange},
		{name: "root", key: ncwRoot, number: 21, onChange: (*ncwRig).rootOnChange},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newNCWRig(t, true)
			tc.onChange(r)
			r.promote(tc.key)
			before, mark := r.standing(tc.key), r.lastRow()

			r.apply("dispatch", markedEvent(tc.key, r.write, 2))

			r.movedNothing(tc.key, before, 2, 2, mark)
			rcRead(t, r.pool, r.admission, tc.key, 2, 2*time.Second, rcCheck(tc.key, tc.number, ""))
			if got := issue(t, r.pool, tc.key); got.Phase != phase.Verifying || got.Status != "testing" || got.Generation != 2 || got.NextChange != 0 {
				t.Fatalf("%s after a passing read of its change's checks stands at generation %d in %s with %s and change %d open, want its change 2 ended in verifying with testing",
					tc.key, got.Generation, got.Phase, got.Status, got.NextChange)
			}
		})
	}
}

// changeMoveOutcome is what a move of an issue left: the issue's generation, its change and count of
// changes, its phase, its status and the one Dispatch shows, its sequence, its tree and the
// re-admission its record names (generation@sequence), and every row the move queued (queuedSince).
type changeMoveOutcome struct {
	generation, nextChange uint64
	changes                int
	phase                  phase.Phase
	status, shown          string
	seq                    int64
	tree, readmitted       string
	queued                 []string
}

func (r *ncwRig) outcome(key string, mark int64) changeMoveOutcome {
	r.t.Helper()
	got := issue(r.t, r.pool, key)
	return changeMoveOutcome{generation: got.Generation, nextChange: got.NextChange, changes: got.NextChanges, phase: got.Phase, status: got.Status,
		shown: got.DispatchStatus, seq: got.LastDispatchSeq, tree: got.Tree, readmitted: fmt.Sprintf("%d@%d", got.ReadmittedGeneration, got.ReadmittedSeq),
		queued: r.queuedSince(mark)}
}

// childTodo is a todo event of the child at seq: a person's, or the daemon's own write's where
// daemon is set, which carries no write id (a route's write goes on PATCH).
func childTodo(seq int64, daemon bool) intake.DispatchIssue {
	fact := intake.DispatchIssue{Key: ncwChild, Seq: seq, Type: "issue.updated", Status: "todo", Title: ncwChild, Parent: ncwRoot, Rank: "B1",
		ResolvedRepo: "acme/widgets", ClaimKnown: true}
	if daemon {
		fact.DaemonActor = true
	} else {
		fact.PersonActor = "a-person"
	}
	return fact
}

// routeTodo is the fact a route that writes todo on the child at seq applies in its request, for
// requester (api's recordOwnStatusWrite): Dispatch's answer to its write, carrying the write's own
// event (intake.OwnStatusWrite), a status move.
func routeTodo(seq int64, requester claim.Role) intake.DispatchIssue {
	parent := ncwRoot
	written := dispatch.Issue{Key: ncwChild, Project: testProject, Title: ncwChild, Status: "todo", Parent: &parent, Rank: "B1", LastSeq: seq,
		ResolvedRepo: "acme/widgets"}
	event := intake.OwnStatusWrite(written, requester, "")
	fact := intake.ObservedIssue(written)
	fact.Delivered = &event
	return fact
}

// reentered is what main gives a todo that re-enters the child under its running root at
// generation 3 by a fact at sequence 4, and admission's pass that promotes it at once into planning
// again: the child at generation 3 with no change and no count of changes, in planning with
// in_progress, Dispatch's todo at 4, readmitted as readmitted says, and the rows the re-entry and
// the start queue.
func reentered(readmitted string) changeMoveOutcome {
	return changeMoveOutcome{generation: 3, phase: phase.Planning, status: "in_progress", shown: "todo", seq: 4, tree: ncwRoot, readmitted: readmitted,
		queued: []string{
			ncwChild + " design_gates_publish",
			noticeRow(ncwChild, workflow.ChildReenteredNotice(ncwChild, ncwRoot)),
			ncwChild + " issue_branch",
			superviseRow(ncwChild, "start", claim.RoleArchitect, "", 3, false),
			statusRow(ncwChild, record.OrdinaryStatusWrite("in_progress", "todo", "")),
			ncwChild + " plan_record",
			superviseRow(ncwChild, "start", claim.RolePlanner, phase.Planning, 3, true),
			noticeRow(ncwChild, workflow.ChildStartedNotice(ncwChild, ncwRoot, phase.Planning, nil)),
		}}
}

// readmittedRoot is what main gives a todo that re-admits key at generation 3 by its event at seq,
// as a root of its own tree, which admission's pass promotes at once: admitted on its slot with
// in_progress, its architect started with its task, the change and its earlier suspends as before
// listed in suspended.
func readmittedRoot(key string, seq int64, suspended ...string) changeMoveOutcome {
	return changeMoveOutcome{generation: 3, changes: 1, phase: phase.Admitted, status: "in_progress", shown: "todo", seq: seq, tree: key,
		readmitted: fmt.Sprintf("3@%d", seq), queued: append(suspended,
			key+" design_gates_publish",
			statusRow(key, record.OrdinaryStatusWrite("in_progress", "todo", "")),
			key+" issue_branch",
			superviseRow(key, "start", claim.RoleArchitect, "", 3, true),
		)}
}

// Every other todo of an issue on its next change acts as it does on main, whether or not the store
// keeps an open identity of the change's own todo write: none of them carries a write id, so the
// workflow takes each down its own path. Each move runs twice, with no identity and with one, and
// gives main's result by value, which the comments name:
//
//   - a person's todo after admission's promotion re-enters the child at generation 3;
//   - the controller's set_status todo and an architect's rerun_child, each with the route's own
//     fact before its event and with its event before the route's fact: whichever comes first
//     re-enters the child at generation 3, and the other finds its sequence applied. An event that
//     comes first names no requester, so the re-entry is a re-admission, as main's is; rerun_child's
//     own fact names its architect, whose re-run is none;
//   - the hand-over of the child of a closed tree (record.HandOverStatusWrite), with its fence,
//     while the change's own todo row has not finished: the child is re-admitted as a root of its
//     own at generation 3;
//   - a person's hand-over (record.PersonHandoverStatusWrite) of a root a person parked on its next
//     change, which dropped the change's todo row after its identity was kept, as a row dropped
//     mid-send leaves it: the root is re-admitted at generation 3.
func TestEveryOtherTodoOfAnIssueOnItsNextChangeActsAsOnMain(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		key  string
		// setup brings the issue onto its change and to the moment of the move, and answers the
		// newest row before the move.
		setup func(r *ncwRig) int64
		move  func(r *ncwRig)
		want  changeMoveOutcome
	}{
		{name: "person-todo", key: ncwChild, setup: promotedChild,
			move: func(r *ncwRig) { r.apply("dispatch", childTodo(4, false)) }, want: reentered("3@4")},
		{name: "set-status fact then event", key: ncwChild, setup: promotedChild,
			move: func(r *ncwRig) {
				r.apply("api", routeTodo(4, claim.RoleController))
				r.apply("dispatch", childTodo(4, true))
			}, want: reentered("3@4")},
		{name: "set-status event then fact", key: ncwChild, setup: promotedChild,
			move: func(r *ncwRig) {
				r.apply("dispatch", childTodo(4, true))
				r.apply("api", routeTodo(4, claim.RoleController))
			}, want: reentered("3@4")},
		{name: "rerun-child fact then event", key: ncwChild, setup: promotedChild,
			move: func(r *ncwRig) {
				r.apply("api", routeTodo(4, claim.RoleArchitect))
				r.apply("dispatch", childTodo(4, true))
			}, want: reentered("0@0")},
		{name: "rerun-child event then fact", key: ncwChild, setup: promotedChild,
			move: func(r *ncwRig) {
				r.apply("dispatch", childTodo(4, true))
				r.apply("api", routeTodo(4, claim.RoleArchitect))
			}, want: reentered("3@4")},
		{name: "hand-over", key: ncwChild, setup: func(r *ncwRig) int64 {
			r.childOnChange()
			apply(r.t, r.pool, r.admission, "root-backlog", rcMove(ncwRoot, "", "backlog", 2, true), r.admission.engine)
			apply(r.t, r.pool, r.admission, "root-done", rcMove(ncwRoot, "", record.DoneStatus, 3, true), r.admission.engine)
			rcApply(r.t, r.pool, r.admission, "linger", intake.LingerExpired{Issue: ncwRoot, Generation: 1})
			r.handOverWaits()
			return r.lastRow()
		}, move: func(r *ncwRig) {
			apply(r.t, r.pool, r.admission, "child-handed-over", rcMove(ncwChild, ncwRoot, "todo", 10, false), r.admission.engine)
		}, want: readmittedRoot(ncwChild, 10, suspendsOf(ncwChild, 2)...)},
		{name: "person-handover", key: ncwRoot, setup: func(r *ncwRig) int64 {
			r.rootOnChange()
			apply(r.t, r.pool, r.admission, "root-backlog", rcMove(ncwRoot, "", "backlog", 2, true), r.admission.engine)
			if rows := r.nextChangeRows(ncwRoot); rows != 0 {
				r.t.Fatalf("%s holds %d next change todo rows after its park, want none: the park drops its status writes", ncwRoot, rows)
			}
			return r.lastRow()
		}, move: func(r *ncwRig) {
			apply(r.t, r.pool, r.admission, "root-handed-over", rcMove(ncwRoot, "", "todo", 3, false), r.admission.engine)
		}, want: readmittedRoot(ncwRoot, 3)},
	} {
		for _, identity := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%s", tc.name, map[bool]string{false: "no identity", true: "an open identity"}[identity]), func(t *testing.T) {
				t.Parallel()
				r := newNCWRig(t, identity)
				mark := tc.setup(r)

				tc.move(r)

				if got := r.outcome(tc.key, mark); !reflect.DeepEqual(got, tc.want) {
					t.Fatalf("%s after the move = %+v\nwant main's %+v", tc.key, got, tc.want)
				}
				if identity && r.matchedAt(r.write) != 0 {
					t.Fatalf("the identity %s is matched at %d after the move, want it open: the move is not its write", r.write, r.matchedAt(r.write))
				}
			})
		}
	}
}

// promotedChild is the child on its next change, promoted into planning (childOnChange, promote),
// and answers the newest row before what comes next.
func promotedChild(r *ncwRig) int64 {
	r.t.Helper()
	r.childOnChange()
	r.promote(ncwChild)
	return r.lastRow()
}

// nextChangeRows is the number of key's next-change todo rows.
func (r *ncwRig) nextChangeRows(key string) int {
	r.t.Helper()
	var count int
	if err := r.pool.QueryRow(context.Background(), `select count(*) from outbox where issue = $1 and kind = 'dispatch_status' and payload->>'kind' = $2`,
		key, string(record.NextChangeStatusRow)).Scan(&count); err != nil {
		r.t.Fatalf("count %s's next change todo rows: %v", key, err)
	}
	return count
}

// handOverWaits fails the test unless the close of the root's linger left the child's hand-over
// waiting, with its fence, beside the change's own todo row, which has not finished.
func (r *ncwRig) handOverWaits() {
	r.t.Helper()
	var fence *record.Handover
	inTx(r.t, r.pool, func(tx pgx.Tx) {
		var err error
		if fence, err = record.NewStore().Handover(context.Background(), tx, ncwChild); err != nil {
			r.t.Fatalf("read the hand-over fence of %s: %v", ncwChild, err)
		}
	})
	if fence == nil || fence.Tree != ncwRoot || fence.Cancelled {
		r.t.Fatalf("the hand-over fence of %s = %+v, want one of %s's closed tree", ncwChild, fence, ncwRoot)
	}
	if rows := r.nextChangeRows(ncwChild); rows != 1 {
		r.t.Fatalf("%s holds %d next change todo rows, want its change's own unfinished", ncwChild, rows)
	}
}

// reconcile is the boot's reconcile of listed, facts of the listing as the daemon's preparation
// gives them (intake.ListedIssue, with the write id its listedWrite names), with the consumer caught
// up, so no summary is held.
func (r *ncwRig) reconcile(listed ...intake.DispatchIssue) {
	r.t.Helper()
	if err := store.Transact(context.Background(), r.pool, func(ctx context.Context, tx pgx.Tx) error {
		ctx, settle := intake.OpenSettlers(ctx, r.admission)
		if _, err := r.admission.Reconcile(ctx, tx, listed, 1, intake.DispatchConsumerPosition{Idle: true}); err != nil {
			return err
		}
		return settle(ctx, tx)
	}); err != nil {
		r.t.Fatalf("Reconcile: %v", err)
	}
	drainRank(r.t, r.pool, r.admission)
}

// listedChild is the child as a listing at seq shows it at status, with rank, carrying writeID as
// the daemon's preparation names it, with writeSeq, the sequence of the status change it took the
// write from ("" and 0 for none).
func listedChild(status string, seq int64, rank, writeID string, writeSeq int64) intake.DispatchIssue {
	parent := ncwRoot
	fact := intake.ListedIssue(dispatch.IssueSummary{Key: ncwChild, Title: ncwChild, Status: status, Parent: &parent, Rank: rank, LastSeq: seq,
		ResolvedRepo: "acme/widgets"})
	fact.WriteID, fact.WriteSeq = writeID, writeSeq
	return fact
}

// listedRoot is the root as a listing at seq shows it at status, carrying writeID and writeSeq as
// listedChild does.
func listedRoot(status string, seq int64, writeID string, writeSeq int64) intake.DispatchIssue {
	fact := intake.ListedIssue(dispatch.IssueSummary{Key: ncwRoot, Title: ncwRoot, Status: status, Rank: "B", HandedOver: true, LastSeq: seq,
		ResolvedRepo: "acme/widgets"})
	fact.WriteID, fact.WriteSeq = writeID, writeSeq
	return fact
}

// A boot listing of the promoted child at 3, taken after the event of its change's own todo write
// at 2, which is the newest status change of its log at or below the listing's sequence (a comment
// came after it, at 3), so its preparation names that write on the listed fact, at 2. Admission
// hands the listed todo to the workflow, which takes it as it takes the write's event: nothing
// moves, nothing is queued, the identity is matched at the write's sequence, 2, and Dispatch's todo
// is recorded at the listing's 3. A later listing that still shows todo, with a new rank, then
// names no write (the identity is matched) and is an edit: the rank is taken and nothing else
// moves. Read as a todo, the first listing re-entered the child at the next generation.
func TestABootListingWhoseNewestStatusChangeIsTheMarkedWriteMovesNothing(t *testing.T) {
	t.Parallel()
	r := newNCWRig(t, true)
	r.childOnChange()
	r.promote(ncwChild)
	before, mark := r.standing(ncwChild), r.lastRow()

	r.reconcile(listedChild("todo", 3, "B1", r.write, 2))

	r.movedNothing(ncwChild, before, 3, 2, mark)
	mark = r.lastRow()
	r.reconcile(listedChild("todo", 5, "B0", "", 0))
	if after := r.standing(ncwChild); !reflect.DeepEqual(after, before) {
		t.Fatalf("%s after a later listing that still shows todo = %+v, want it as it stood, %+v", ncwChild, after, before)
	}
	if queued := r.queuedSince(mark); len(queued) != 0 {
		t.Fatalf("the later listing queued %q, want nothing", queued)
	}
	if got := issue(t, r.pool, ncwChild); got.Rank != "B0" || got.DispatchStatus != "todo" || got.LastDispatchSeq != 5 {
		t.Fatalf("%s after the later listing has rank %s and Dispatch's %s at %d, want the listing's rank B0 and todo at 5", ncwChild, got.Rank,
			got.DispatchStatus, got.LastDispatchSeq)
	}
	if got := r.matchedAt(r.write); got != 2 {
		t.Fatalf("the identity %s is matched at %d after the later listing, want the marked write's 2, where the first listing matched it", r.write, got)
	}
}

// The event of the change's own todo write, at 2, comes back after a boot listing at 3 matched the
// write at 2 (row 2 of the workflow's ownNextChangeWrite): the event is the write's own, at the
// matched sequence, and at or below the sequence the listing recorded (row 3), so it records
// nothing, queues nothing and leaves the match at 2.
func TestTheMarkedEventAfterTheBootListingMatchedItMovesNothing(t *testing.T) {
	t.Parallel()
	r := newNCWRig(t, true)
	r.childOnChange()
	r.promote(ncwChild)
	r.reconcile(listedChild("todo", 3, "B1", r.write, 2))
	recorded, mark := withoutMovement(issue(t, r.pool, ncwChild)), r.lastRow()

	r.apply("dispatch", markedEvent(ncwChild, r.write, 2))

	if got := withoutMovement(issue(t, r.pool, ncwChild)); !reflect.DeepEqual(got, recorded) {
		t.Fatalf("%s after the write's event = %+v, want the record the listing left, %+v", ncwChild, got, recorded)
	}
	if queued := r.queuedSince(mark); len(queued) != 0 {
		t.Fatalf("the write's event queued %q, want nothing", queued)
	}
	if got := r.matchedAt(r.write); got != 2 {
		t.Fatalf("the identity %s is matched at %d after the write's event, want the marked write's 2, where the listing matched it", r.write, got)
	}
}

// A root's next change ended with no pull request before admission promoted it: a passing read of
// its checks stood it in verifying with testing again. The todo the change started at was written,
// marked, at 20, and a comment after it took the issue's log to 30. A listing at 30 whose
// preparation named that write at 20, as the retry after the boot prepares one, reaches admission
// only after the write's own event at 20 has applied and matched the identity there. The listing is
// of the write at its matched sequence, and newer than the record: its observation is recorded at
// 30 with the record's status kept, so the root stays in verifying with testing, nothing is queued,
// and the match stays at 20. Consumed with nothing recorded, the listing left the record at 20,
// behind it, and admission's observation wrote the listing's todo over the root's testing.
func TestAListedSummaryPastItsMatchedTodoRecordsTheObservationWithTheStatusKept(t *testing.T) {
	t.Parallel()
	r := newNCWRig(t, true)
	r.rootOnChange()
	rcRead(t, r.pool, r.admission, ncwRoot, 2, 2*time.Second, rcCheck(ncwRoot, 21, ""))
	if got := issue(t, r.pool, ncwRoot); got.Phase != phase.Verifying || got.Status != "testing" || got.NextChange != 0 || got.LastDispatchSeq >= 20 {
		t.Fatalf("%s after a passing read of its change's checks stands in %s with %s, change %d open, at sequence %d; want its change ended in verifying with testing, below 20",
			ncwRoot, got.Phase, got.Status, got.NextChange, got.LastDispatchSeq)
	}
	r.apply("dispatch", markedEvent(ncwRoot, r.write, 20))
	if got := r.matchedAt(r.write); got != 20 {
		t.Fatalf("the identity %s is matched at %d after the write's event, want 20", r.write, got)
	}
	before, mark := r.standing(ncwRoot), r.lastRow()

	r.reconcile(listedRoot("todo", 30, r.write, 20))

	r.movedNothing(ncwRoot, before, 30, 20, mark)
	if got := issue(t, r.pool, ncwRoot); got.Phase != phase.Verifying || got.Status != "testing" {
		t.Fatalf("%s after the listing stands in %s with %s, want verifying with testing", ncwRoot, got.Phase, got.Status)
	}
}

// suspendsOf is the rows that suspend each claim of key's run at generation, in the order a leave
// queues them (the workflow's everyClaim).
func suspendsOf(key string, generation uint64) []string {
	var rows []string
	for _, role := range []claim.Role{claim.RoleArchitect, claim.RolePlanner, claim.RoleImplementer, claim.RoleTester, claim.RoleReviewer, claim.RoleMerger} {
		rows = append(rows, superviseRow(key, "suspend", role, "", generation, false))
	}
	return rows
}

// childParked is what main gives a person's backlog of the child on its change at seq: the child
// leaves the workflow at its generation, its change still named, each claim of its run suspended
// and released, and the architect above it told.
func childParked(seq int64) changeMoveOutcome {
	return changeMoveOutcome{generation: 2, nextChange: 2, changes: 1, phase: phase.Done, status: "backlog", shown: "backlog", seq: seq, tree: ncwRoot,
		readmitted: "0@0", queued: append(suspendsOf(ncwChild, 2),
			ncwChild+" claim_release",
			ncwChild+" issue_suspend",
			noticeRow(ncwChild, record.Notice{Kind: "child-status", Role: claim.RoleArchitect, Reason: ncwChild + " is backlog"}),
		)}
}

// A boot listing of the promoted child whose newest status change, at or below the listing's
// sequence, is someone else's, so its preparation names no write on the listed fact although the
// store keeps an open identity of the change's own todo write: a person's todo, a person's backlog,
// and Dispatch at the promotion's in_progress because the change's own todo never landed (its
// fence failed, and the identity stays open until the sweep). Each listing acts as on main, by
// value: the person's todo re-enters the child at generation 3, which admission's pass promotes
// into planning again; the backlog takes it out of the workflow; the in_progress is recorded as
// what Dispatch shows, and nothing else moves. The identity stays open.
func TestABootListingOfALaterTodoActsAsOnMain(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		listed intake.DispatchIssue
		want   changeMoveOutcome
	}{
		{name: "a person's todo", listed: listedChild("todo", 4, "B1", "", 0), want: reentered("3@4")},
		{name: "a person's backlog", listed: listedChild("backlog", 4, "B1", "", 0), want: childParked(4)},
		{name: "the write never landed", listed: listedChild("in_progress", 2, "B1", "", 0), want: changeMoveOutcome{generation: 2, nextChange: 2, changes: 1,
			phase: phase.Planning, status: "in_progress", shown: "in_progress", seq: 2, tree: ncwRoot, readmitted: "0@0", queued: []string{}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newNCWRig(t, true)
			r.childOnChange()
			r.promote(ncwChild)
			mark := r.lastRow()

			r.reconcile(tc.listed)

			if got := r.outcome(ncwChild, mark); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%s after the listing = %+v\nwant main's %+v", ncwChild, got, tc.want)
			}
			if got := r.matchedAt(r.write); got != 0 {
				t.Fatalf("the identity %s is matched at %d after the listing, want it open", r.write, got)
			}
		})
	}
}

// The boot's listing of the promoted child was taken at sequence 2, where Dispatch showed the todo
// of the change's own write, and a person moved the child to backlog at 3, after the listing, so
// its event is still to come. The listing's preparation reads the log up to the listing's sequence
// alone (the daemon's listedWrite), so the fact names the write, as
// TestTheBootListingNamesTheWriteOfItsNewestStatusChange in internal/daemon proves of the
// preparation; read past the listing, the newest change was the person's backlog, which names no
// write, and the listed todo re-entered the child. Through admission the listed todo moves nothing
// and matches the identity at the write's sequence, 2, which is the listing's. The person's
// backlog, when its event comes, then acts as on main: the child leaves the workflow, by value.
func TestABootListingBeforeAPersonsLaterMoveTakesTheMarkedWrite(t *testing.T) {
	t.Parallel()
	r := newNCWRig(t, true)
	r.childOnChange()
	r.promote(ncwChild)
	before, mark := r.standing(ncwChild), r.lastRow()

	r.reconcile(listedChild("todo", 2, "B1", r.write, 2))

	r.movedNothing(ncwChild, before, 2, 2, mark)
	mark = r.lastRow()
	backlog := childTodo(3, false)
	backlog.Status = "backlog"
	r.apply("dispatch", backlog)
	if got := r.outcome(ncwChild, mark); !reflect.DeepEqual(got, childParked(3)) {
		t.Fatalf("%s after the person's backlog = %+v\nwant main's %+v", ncwChild, got, childParked(3))
	}
}
