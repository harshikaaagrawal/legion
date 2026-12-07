package admit

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// scrum is a session outside every tree; alice, the person, is awaiting_person_answers_test.go's.
var scrum = dispatch.Actor{Kind: "session", ID: "scrum"}

// parkedRoot records LEGION-ROOT as a root a person parked: out of the workflow, lingering.
func parkedRoot(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	until := fixedNow.Add(72 * time.Hour)
	putIssue(t, pool, record.Issue{Key: "LEGION-ROOT", Tree: "LEGION-ROOT", Project: testProject, Title: "root", Phase: phase.Done,
		Generation: 1, Status: "backlog", Rank: "A", HandedOver: true, LingerUntil: &until, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
}

// parkedDecisionNotices is every parked-decision controller notice in the outbox, oldest first.
func parkedDecisionNotices(t *testing.T, pool *pgxpool.Pool) []effect {
	t.Helper()
	var got []effect
	for _, row := range controllerNotices(t, pool) {
		if row.payload.(record.ControllerNotice).Kind == record.ParkedDecisionNotice {
			got = append(got, row)
		}
	}
	return got
}

// architectStartRows is every architect start in the outbox, oldest first.
func architectStartRows(t *testing.T, pool *pgxpool.Pool) []record.SuperviseRequest {
	t.Helper()
	var starts []record.SuperviseRequest
	for _, effect := range effects(t, pool) {
		if start, ok := effect.payload.(record.SuperviseRequest); ok && start.Op == "start" && start.Role == claim.RoleArchitect {
			starts = append(starts, start)
		}
	}
	return starts
}

// architectStartTasks is the task of every architect start in the outbox, oldest first.
func architectStartTasks(t *testing.T, pool *pgxpool.Pool) []string {
	t.Helper()
	var tasks []string
	for _, start := range architectStartRows(t, pool) {
		tasks = append(tasks, start.Task)
	}
	return tasks
}

// readmitRoot sets the parked LEGION-ROOT back to todo, as a person or the controller does.
func readmitRoot(t *testing.T, pool *pgxpool.Pool, admission *Admission) {
	t.Helper()
	apply(t, pool, admission, "readmitted", intake.DispatchIssue{Key: "LEGION-ROOT", ResolvedRepo: "acme/widgets", Seq: 5, Type: "issue.updated",
		Status: "todo", Title: "root", Rank: "A", HandedOver: true}, admission.engine)
}

// A person's answer on an ask of a parked tree goes to the controller, once however often its
// event is replayed; a session's reply sends nothing and is logged, on the agent's turn and under
// a closed ask alike, a reply that leaves the turn with the human sends nothing, and an answer to
// an approval ask (the gate relays that decision) sends nothing.
func TestAPersonsAnswerOnAParkedTreeGoesToTheController(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	var logged bytes.Buffer
	admission := newAdmission(t, 1, slog.New(slog.NewTextHandler(&logged, nil)))
	parkedRoot(t, pool)
	for _, step := range []struct {
		id   string
		fact intake.Fact
	}{
		{"dispatch-41", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-1", Kind: "question", State: "answered", Actor: alice}},
		{"dispatch-41", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-1", Kind: "question", State: "answered", Actor: alice}},
		{"dispatch-42", intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: scrum, Comment: "c-1"}},
		{"dispatch-43", intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "human", Actor: alice, Comment: "c-2"}},
		{"dispatch-44", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-approval", Kind: "approval", State: "answered", Actor: alice}},
		{"dispatch-45", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-2", Kind: "", State: "answered", Actor: alice}},
		{"dispatch-46", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-3", Kind: "question", State: "resolved", Actor: scrum}},
		{"dispatch-47", intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-3", WaitingOn: "", Actor: scrum, Comment: "c-3"}},
	} {
		if _, err := applyRankedFact(t, ctx, pool, "dispatch", step.id, step.fact, admission.engine, admission); err != nil {
			t.Fatalf("apply %s: %v", step.id, err)
		}
	}
	want := []effect{{kind: record.OutboxKindControllerNotice, issue: "LEGION-ROOT", payload: record.ControllerNotice{
		Kind: record.ParkedDecisionNotice, Decision: record.DecisionAskAnswered, Root: "LEGION-ROOT", Ref: "dispatch://LEGION-ROOT/ask/ask-1", Actor: "user:alice"}}}
	if got := parkedDecisionNotices(t, pool); !reflect.DeepEqual(got, want) {
		t.Fatalf("parked-decision notices = %#v, want %#v", got, want)
	}
	if n := strings.Count(logged.String(), `msg="workflow: a session's reply on a parked tree is not relayed"`); n != 2 || !strings.Contains(logged.String(), "actor=session:scrum") ||
		!strings.Contains(logged.String(), "ask=ask-1") || !strings.Contains(logged.String(), "ask=ask-3") {
		t.Fatalf("log %q; want both session replies logged, naming session:scrum, ask-1 and ask-3", logged.String())
	}
	if n := strings.Count(logged.String(), `msg="workflow: a person's decision on a parked tree goes to the controller"`); n != 1 ||
		!strings.Contains(logged.String(), "decision=ask-answered ref=dispatch://LEGION-ROOT/ask/ask-1 actor=user:alice") {
		t.Fatalf("log %q; want the relay logged once with its decision, ref and actor", logged.String())
	}
}

// A person's resolution of a question on a parked tree is relayed as ask-resolved, and a person's
// agent-turn reply, or reply under a closed ask, as ask-reply naming the comment.
func TestAPersonsResolutionAndReplyAreRelayed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	for id, fact := range map[string]intake.Fact{
		"dispatch-51": intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-1", Kind: "question", State: "resolved", Actor: alice},
		"dispatch-52": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-2", WaitingOn: "agent", Actor: alice, Comment: "c-2"},
		"dispatch-53": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-3", WaitingOn: "agent", Actor: alice},
		"dispatch-54": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-4", WaitingOn: "", Actor: alice, Comment: "c-4"},
	} {
		if _, err := applyRankedFact(t, ctx, pool, "dispatch", id, fact, admission.engine, admission); err != nil {
			t.Fatalf("apply %s: %v", id, err)
		}
	}
	got := map[string]record.DecisionKind{}
	for _, row := range parkedDecisionNotices(t, pool) {
		notice := row.payload.(record.ControllerNotice)
		got[notice.Ref] = notice.Decision
	}
	want := map[string]record.DecisionKind{
		"dispatch://LEGION-ROOT/ask/ask-1":   record.DecisionAskResolved,
		"dispatch://LEGION-ROOT/comment/c-2": record.DecisionAskReply,
		"dispatch://LEGION-ROOT/ask/ask-3":   record.DecisionAskReply,
		"dispatch://LEGION-ROOT/comment/c-4": record.DecisionAskReply,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("relayed = %v, want %v: a reply naming no comment falls back to its ask", got, want)
	}
}

// A person's reply on an ask of a parked child goes to the controller on the child's issue, naming
// the tree's root.
func TestAPersonsReplyOnAParkedChildNamesItsRoot(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	root := "LEGION-ROOT"
	putIssue(t, pool, record.Issue{Key: "LEGION-KID", Tree: root, Parent: &root, Project: testProject, Title: "kid", Phase: phase.Planning,
		Generation: 1, Status: "in_progress", Rank: "B", Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"})
	if _, err := applyRankedFact(t, context.Background(), pool, "dispatch", "dispatch-61",
		intake.DispatchAskReply{Key: "LEGION-KID", Ask: "ask-9", WaitingOn: "agent", Actor: alice, Comment: "c-9"}, admission.engine, admission); err != nil {
		t.Fatalf("apply the reply: %v", err)
	}
	want := []effect{{kind: record.OutboxKindControllerNotice, issue: "LEGION-KID", payload: record.ControllerNotice{
		Kind: record.ParkedDecisionNotice, Decision: record.DecisionAskReply, Root: "LEGION-ROOT", Ref: "dispatch://LEGION-KID/comment/c-9", Actor: "user:alice"}}}
	if got := parkedDecisionNotices(t, pool); !reflect.DeepEqual(got, want) {
		t.Fatalf("parked-decision notices = %#v, want %#v", got, want)
	}
}

// On a running tree its architect hears every answer and reply, so nothing goes to the controller,
// and a session's reply there is no parked tree's to log.
func TestAnAnswerOnARunningTreeSendsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	var logged bytes.Buffer
	admission := newAdmission(t, 1, slog.New(slog.NewTextHandler(&logged, nil)))
	seedSlotted(t, pool, "LEGION-ROOT", "A")
	for id, fact := range map[string]intake.Fact{
		"dispatch-71": intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-1", Kind: "question", State: "answered", Actor: alice},
		"dispatch-72": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: scrum, Comment: "c-1"},
		"dispatch-73": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: alice, Comment: "c-2"},
	} {
		if _, err := applyRankedFact(t, ctx, pool, "dispatch", id, fact, admission.engine, admission); err != nil {
			t.Fatalf("apply %s: %v", id, err)
		}
	}
	if got := parkedDecisionNotices(t, pool); len(got) != 0 {
		t.Fatalf("parked-decision notices = %#v, want none on a running tree", got)
	}
	if strings.Contains(logged.String(), "parked tree") {
		t.Fatalf("log %q; want no parked-tree line on a running tree", logged.String())
	}
}

// A root re-admitted after the daemon relayed a person's decision on it starts its architect with
// a task naming that decision's ref, and the start row names the row it read, which its delivery
// forgets (the outbox's start): until then the decision stays kept, so a start that never reaches
// its architect is not the last word on it.
func TestARootReadmittedAfterARelayedDecisionStartsItsArchitectNamingIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	if _, err := applyRankedFact(t, ctx, pool, "dispatch", "dispatch-41",
		intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-1", Kind: "question", State: "answered", Actor: alice}, admission.engine, admission); err != nil {
		t.Fatalf("apply the answer: %v", err)
	}
	readmitRoot(t, pool, admission)
	starts := architectStartRows(t, pool)
	if len(starts) != 1 || starts[0].Task != architectStart(t, pool, admission, "LEGION-ROOT",
		"While nobody in LEGION-ROOT's tree could hear it, a person decided on the tree: "+
			"dispatch://LEGION-ROOT/ask/ask-1 (ask-answered by user:alice). Read each before you continue.") {
		t.Fatalf("architect starts %#v, want one naming dispatch://LEGION-ROOT/ask/ask-1", starts)
	}
	if kept := starts[0].Kept; kept == nil || len(kept.Decisions) != 1 || kept.Decisions[0].Ref != "dispatch://LEGION-ROOT/ask/ask-1" ||
		!kept.Decisions[0].At.Equal(fixedNow) || kept.Approved != 0 {
		t.Fatalf("the start's kept record %#v, want the one decision it named, at %s", kept, fixedNow)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		if kept, err := record.NewStore().ParkedDecisions(ctx, tx, "LEGION-ROOT"); err != nil || len(kept) != 1 {
			t.Fatalf("kept after the start %#v, %v; want the decision still kept until the start is delivered", kept, err)
		}
	})
}

// A re-admitted root that waits for its slot has no architect yet, so a person's answer or reply on
// its asks is kept for its start, not sent to the controller: the tree already runs again. A
// session's reply there keeps nothing. When the slot frees, the architect's start task names it.
func TestADecisionWhileARootWaitsForItsSlotIsNamedAtItsStart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	var logged bytes.Buffer
	admission := newAdmission(t, 1, slog.New(slog.NewTextHandler(&logged, nil)))
	seedSlotted(t, pool, "LEGION-751", "A")
	parkedRoot(t, pool)
	readmitRoot(t, pool, admission)
	if tasks := architectStartTasks(t, pool); len(tasks) != 0 {
		t.Fatalf("architect starts' tasks %q, want none while the root waits for its slot", tasks)
	}
	for id, fact := range map[string]intake.Fact{
		"dispatch-81": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: alice, Comment: "c-1"},
		"dispatch-82": intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: scrum, Comment: "c-2"},
	} {
		if _, err := applyRankedFact(t, ctx, pool, "dispatch", id, fact, admission.engine, admission); err != nil {
			t.Fatalf("apply %s: %v", id, err)
		}
	}
	if got := parkedDecisionNotices(t, pool); len(got) != 0 {
		t.Fatalf("parked-decision notices = %#v, want none for a tree that already runs again", got)
	}
	if strings.Contains(logged.String(), "parked tree") || strings.Count(logged.String(),
		`msg="workflow: a person's decision on a tree waiting for its slot is kept for its architect's start"`) != 1 {
		t.Fatalf("log %q; want the person's reply logged as kept once and no parked-tree line", logged.String())
	}
	apply(t, pool, admission, "busy-parked", intake.DispatchIssue{Key: "LEGION-751", ResolvedRepo: "acme/widgets", Seq: 7, Type: "issue.updated",
		Status: "backlog", Title: "LEGION-751", Rank: "A", HandedOver: true}, admission.engine)
	tasks := architectStartTasks(t, pool)
	if len(tasks) != 1 || tasks[0] != architectStart(t, pool, admission, "LEGION-ROOT",
		"While nobody in LEGION-ROOT's tree could hear it, a person decided on the tree: "+
			"dispatch://LEGION-ROOT/comment/c-1 (ask-reply by user:alice). Read each before you continue.") {
		t.Fatalf("architect starts' tasks %q, want one naming dispatch://LEGION-ROOT/comment/c-1", tasks)
	}
}

// Two roots stand at todo, handed over, with nobody in their tree parked: one waiting on a person,
// whose answer resumes it with a task of its own (workflow's ResumeAwaitedRoot), and one that holds
// its slot and runs. Neither waits for a slot (record.WaitsForSlot), so a person's reply and a
// person's answer on either keep nothing and tell the controller nothing — the first fails if the
// wait on a person stops being a term of the rule, the second if the slot it holds does.
func TestADecisionOnARootThatWaitsForNoSlotKeepsNothing(t *testing.T) {
	t.Parallel()
	root := record.Issue{Key: "LEGION-ROOT", Tree: "LEGION-ROOT", Project: testProject, Title: "root", Generation: 1,
		Status: "todo", Rank: "A", HandedOver: true, Repo: "acme/widgets", DefaultBranch: "main", GitHubRepo: "acme/widgets"}
	awaiting := root
	awaiting.Phase, awaiting.Awaiting = phase.AwaitingPerson, &record.Awaiting{Ask: "ask-q", Since: record.EventMark{Seq: 3}}
	slotted := root
	slotted.Phase = phase.Admitted
	for _, tc := range []struct {
		name  string
		issue record.Issue
		slot  bool
	}{
		{"a root waiting on a person that a person set to todo", awaiting, false},
		{"a slotted root still at todo", slotted, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			admission := newAdmission(t, 1, nil)
			putIssue(t, pool, tc.issue)
			if tc.slot {
				inTx(t, pool, func(tx pgx.Tx) {
					if err := record.NewStore().PutSlot(ctx, tx, record.Slot{Issue: tc.issue.Key, Index: 0, AdmittedAt: fixedNow}); err != nil {
						t.Fatalf("give the root its slot: %v", err)
					}
				})
			}
			for _, step := range []struct {
				id   string
				fact intake.Fact
			}{
				{"dispatch-91", intake.DispatchAskReply{Key: "LEGION-ROOT", Ask: "ask-1", WaitingOn: "agent", Actor: alice, Comment: "c-1"}},
				{"dispatch-92", intake.DispatchAskClosed{Key: "LEGION-ROOT", Ask: "ask-2", Kind: "question", State: "answered", Actor: alice}},
			} {
				if _, err := applyRankedFact(t, ctx, pool, "dispatch", step.id, step.fact, admission.engine, admission); err != nil {
					t.Fatalf("apply %s: %v", step.id, err)
				}
			}
			if got := parkedDecisionNotices(t, pool); len(got) != 0 {
				t.Fatalf("parked-decision notices = %#v, want none: the tree hears the person itself", got)
			}
			inTx(t, pool, func(tx pgx.Tx) {
				kept, err := record.NewStore().ParkedDecisions(ctx, tx, "LEGION-ROOT")
				if err != nil || len(kept) != 0 {
					t.Fatalf("kept %#v, %v; want nothing kept for a root that waits for no slot", kept, err)
				}
			})
		})
	}
}

// A root first admitted keeps nothing, so its architect's start names no decision: it carries the
// root's own first task alone, which every admission of a queued root carries
// (workflow.ArchitectStartTask).
func TestAFirstAdmissionStartsItsArchitectWithItsOwnTaskAlone(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	apply(t, pool, admission, "first", intake.DispatchIssue{Key: "LEGION-NEW", ResolvedRepo: "acme/widgets", Seq: 1, Type: "issue.created",
		Status: "todo", Title: "new", Rank: "A", HandedOver: true}, admission.engine)
	starts := architectStartRows(t, pool)
	if len(starts) != 1 || starts[0].Task != architectStart(t, pool, admission, "LEGION-NEW", "") || starts[0].Kept != nil {
		t.Fatalf("architect starts %#v, want one carrying the root's own first task and naming no decision", starts)
	}
}

// Whatever shape of first task a root's record gives it, what a person decided on its tree while
// nobody in it could hear them leads that task: the decided text, a blank line, then the shape's
// own words (workflow.ArchitectStartTask). A root whose earlier generation ended in no phase of
// its own and whose architect never claimed it owes the whole first act, so it reads as a tree
// nobody has architected; one whose architect ran at the generation before is told that its tree
// ran then and that re-admission cleared the old design gate. Both carry the first-task
// instruction, which a narrowing of a decision that leaves the tree keeps, since the start is of
// the entry its promotion raised (workflow.NarrowRootTask).
func TestAKeptDecisionLeadsTheArchitectTaskOfARootAdmissionStarts(t *testing.T) {
	t.Parallel()
	const decided = "While nobody in LEGION-ROOT's tree could hear it, a person decided on the tree: " +
		"dispatch://LEGION-ROOT/ask/ask-1 (ask-answered by user:alice). Read each before you continue."
	for _, tc := range []struct {
		name  string
		ran   bool
		label string
	}{
		{"a tree nobody has architected", false, workflow.ArchitectFreshTreeLabel},
		{"a tree whose architect ran at the generation before", true, workflow.ArchitectReadmittedLabel},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			admission := newAdmission(t, 1, nil)
			parkedRoot(t, pool)
			if tc.ran {
				putEarlierRootArchitect(t, pool)
			}
			inTx(t, pool, func(tx pgx.Tx) {
				if err := record.NewStore().AddParkedDecision(ctx, tx, record.ParkedDecision{Issue: "LEGION-ROOT",
					Ref: "dispatch://LEGION-ROOT/ask/ask-1", Decision: record.DecisionAskAnswered, Actor: "user:alice", At: fixedNow}); err != nil {
					t.Fatalf("keep the decision: %v", err)
				}
			})
			readmitRoot(t, pool, admission)
			tasks := architectStartTasks(t, pool)
			if len(tasks) != 1 || !strings.HasPrefix(tasks[0], decided+"\n\n") {
				t.Fatalf("architect start tasks %q, want one led by %q", tasks, decided)
			}
			if !strings.Contains(tasks[0], tc.label) {
				t.Fatalf("the start's task %q, want the shape labelled %q", tasks[0], tc.label)
			}
		})
	}
}

// The start row claims what it names of what the tree is owed, so a row left for its backoff and
// run again tells the architect each decision once and no pass composes a second telling
// (workflow.EnqueueNaming, record.Store.ClaimKeptDecisions): the rows it holds are claimed, so
// the next pass finds nothing unclaimed to name.
func TestARetriedRowTellsTheArchitectEachKeptDecisionOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	refs := []string{"dispatch://LEGION-ROOT/ask/ask-1", "dispatch://LEGION-ROOT/comment/c-1"}
	inTx(t, pool, func(tx pgx.Tx) {
		records := record.NewStore()
		for i, ref := range refs {
			if err := records.AddParkedDecision(ctx, tx, record.ParkedDecision{Issue: "LEGION-ROOT", Ref: ref,
				Decision: record.DecisionAskAnswered, Actor: "user:alice", At: fixedNow.Add(time.Duration(i) * time.Minute)}); err != nil {
				t.Fatalf("keep the decision %s: %v", ref, err)
			}
		}
	})
	readmitRoot(t, pool, admission)

	var id int64
	if err := pool.QueryRow(ctx, `select id from outbox where kind = 'supervise' and issue = 'LEGION-ROOT'
		and payload->>'op' = 'start' and payload->>'role' = 'architect'`).Scan(&id); err != nil {
		t.Fatalf("read the architect start row: %v", err)
	}
	// The lane took the row, waited behind the architect's pending delivery and left it for its
	// backoff, which is the retry. The row's own counters are written here, because the start
	// waits behind the issue's branch row and so is claimable by no lease of this test
	// (record.Store.ClaimRow, over outboxInOrder).
	if _, err := pool.Exec(ctx, `update outbox set attempts = attempts + 1, next_at = $2, last_error = $3,
		lease_token = '', lease_until = null where id = $1`, id, fixedNow, "a delivery is already pending"); err != nil {
		t.Fatalf("leave the architect start row for its backoff: %v", err)
	}
	// A pass of its own, which admits nothing: the root this one carries is not handed to Legion.
	apply(t, pool, admission, "another-pass", intake.DispatchIssue{Key: "LEGION-OTHER", ResolvedRepo: "acme/widgets",
		Seq: 1, Type: "issue.updated", Status: "todo", Title: "not Legion's", Rank: "Z"}, admission.engine)

	starts := architectStartRows(t, pool)
	if len(starts) != 1 {
		t.Fatalf("architect starts %#v, want the one retried row", starts)
	}
	for _, ref := range refs {
		if named := strings.Count(starts[0].Task, ref); named != 1 {
			t.Fatalf("the retried row's task names %s %d times, want once:\n%q", ref, named, starts[0].Task)
		}
	}
	if kept := starts[0].Kept; kept == nil || len(kept.Decisions) != len(refs) {
		t.Fatalf("the retried row's kept record %#v, want one mark for each of %v", kept, refs)
	}
	var attempts int
	if err := pool.QueryRow(ctx, `select attempts from outbox where id = $1`, id).Scan(&attempts); err != nil || attempts != 1 {
		t.Fatalf("the row's attempts = %d, %v; want the one retry this test made", attempts, err)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		decisions, _, err := record.NewStore().UnclaimedKept(ctx, tx, "LEGION-ROOT")
		if err != nil || len(decisions) != 0 {
			t.Fatalf("unclaimed decisions of the tree = %#v, %v; want none: the retried row holds them all", decisions, err)
		}
	})
}

// putEarlierRootArchitect records the architect claim LEGION-ROOT's close left, which served the
// generation before, the run record.Store.ArchitectServed reads. The claim token is written here
// rather than minted (putWorkerClaim), because LEGION-ROOT is no issue key.
func putEarlierRootArchitect(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `insert into claims (token, project, tree, issue, role, generation, session, session_file,
		state, serving_generation, last_start_row, launch_failures, prompt_failures, prompt_retires, uncertain_streak, suspended_by)
		values ('claim-root-architect', $1, 'LEGION-ROOT', 'LEGION-ROOT', $2, 1, 'ses_architect', '/sessions/ses_architect.jsonl',
		$3, 1, 0, 0, 0, 0, 0, $4)`,
		testProject, string(claim.RoleArchitect), string(supervise.StateSuspended), string(supervise.SuspendedByDaemon)); err != nil {
		t.Fatalf("record the architect claim of the generation before: %v", err)
	}
}

// One function writes every root architect's first task. The task admission put on the start row
// and the task the derivation gives for the record admission wrote are the same string, for a
// re-admission whose architect never ran and for one whose architect ran at the generation
// before, so no site composes a wording of its own (workflow.ArchitectStartTask).
func TestEveryStartsArchitectTaskIsTheDerivationOverItsRecord(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		ran  bool
	}{
		{"a re-admission whose architect never ran", false},
		{"a re-admission whose architect ran at the generation before", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := newAdmission(t, 1, nil)
			parkedRoot(t, pool)
			if tc.ran {
				putEarlierRootArchitect(t, pool)
			}
			readmitRoot(t, pool, admission)

			want := architectStart(t, pool, admission, "LEGION-ROOT", "")
			if want == "" {
				t.Fatal("the derivation gives this record no task, so the start has nothing to equal")
			}
			starts := architectStartRows(t, pool)
			if len(starts) != 1 || starts[0].Task != want {
				t.Fatalf("architect starts %#v, want one whose task is the derivation's own %q", starts, want)
			}
		})
	}
}

// A person who approved a version of the spec that it has since moved past gives the tree a next
// step: re-admitted, its architect is told both versions, so it requests approval of the latest.
// The re-admission clears the old generation's gate, so the pair is kept first and named by the
// start, which leaves it kept until it is delivered. With the gate open at its latest version
// there is nothing to request, and under gates.design off no person approves anything.
func TestARootReadmittedOnAnOlderApprovalIsToldBothVersions(t *testing.T) {
	t.Parallel()
	versions := " " + keptVersions(3, 4)
	const decided = "While nobody in LEGION-ROOT's tree could hear it, a person decided on the tree: dispatch://LEGION-ROOT/spec (design-approved by user:alice). Read each before you continue."
	for _, tc := range []struct {
		name     string
		approved int
		gate     config.DesignGate
		decision bool
		want     string
	}{
		{"an approval of an older version, relayed", 3, config.DesignGateRootIssues, true, decided + versions},
		{"an approval of an older version, found by the walk", 3, config.DesignGateRootIssues, false, strings.TrimPrefix(versions, " ")},
		{"an approval of the latest version", 4, config.DesignGateRootIssues, true, decided},
		{"gates.design off", 3, config.DesignGateOff, true, decided},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
				Clock: func() time.Time { return fixedNow }, Steps: tc.gate.Steps()}, nil)
			admission := New(record.NewStore(), engine, 1, testProject, nil)
			admission.now = func() time.Time { return fixedNow }
			parkedRoot(t, pool)
			inTx(t, pool, func(tx pgx.Tx) {
				records := record.NewStore()
				if err := records.PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(tc.approved)}); err != nil {
					t.Fatalf("put the gate: %v", err)
				}
				if tc.decision {
					if err := records.AddParkedDecision(ctx, tx, record.ParkedDecision{Issue: "LEGION-ROOT", Ref: "dispatch://LEGION-ROOT/spec",
						Decision: record.DecisionDesignApproved, Actor: "user:alice", At: fixedNow}); err != nil {
						t.Fatalf("keep the relayed decision: %v", err)
					}
				}
			})
			readmitRoot(t, pool, admission)
			starts := architectStartRows(t, pool)
			// tc.want is what the start names of what the tree is owed; the root's own first task
			// carries it (workflow.ArchitectStartTask).
			want := architectStart(t, pool, admission, "LEGION-ROOT", tc.want)
			if len(starts) != 1 || starts[0].Task != want {
				t.Fatalf("architect starts %#v, want one whose task is %q", starts, want)
			}
			named := 0
			if strings.Contains(tc.want, "Request approval") {
				named = 3
			}
			if kept := starts[0].Kept; kept == nil || kept.Approved != named {
				t.Fatalf("the start's kept record %#v, want the approval it named (%d)", kept, named)
			}
			inTx(t, pool, func(tx pgx.Tx) {
				records := record.NewStore()
				if gates, err := records.GatesOf(ctx, tx, "LEGION-ROOT"); err != nil || len(gates) != 0 {
					t.Fatalf("gates after the re-admission = %#v, %v; want them cleared with the old generation", gates, err)
				}
				wantApproved, wantLatest := 3, 4
				if tc.approved == 4 || tc.gate == config.DesignGateOff {
					wantApproved, wantLatest = 0, 0
				}
				if approved, latest, err := records.ReadmittedApproval(ctx, tx, "LEGION-ROOT"); err != nil || approved != wantApproved || latest != wantLatest {
					t.Fatalf("kept approval after the start = %d, %d, %v; want %d, %d, which only the start's delivery forgets",
						approved, latest, err, wantApproved, wantLatest)
				}
			})
		})
	}
}

// A pair an earlier re-admission kept is dropped by a later one when no start could ever name it
// (gates.design off) or the gate holds no stale approval any more, so a later start never names a
// pair the gate has outgrown; under an armed gate with no gate row at all (an earlier re-admission
// cleared it and nothing registered since), the earlier pair stays for the start to name.
func TestAReadmissionKeepsOrDropsTheApprovalAnEarlierKept(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		policy config.DesignGate
		gate   *record.DesignGate
		keeps  bool
	}{
		{"an armed gate approved at its latest version", config.DesignGateRootIssues,
			&record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(4)}, false},
		{"an armed gate approved at no version", config.DesignGateRootIssues, &record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4}, false},
		{"an armed policy and no gate", config.DesignGateRootIssues, nil, true},
		{"gates.design off and no gate", config.DesignGateOff, nil, false},
		{"gates.design off and a stale approval", config.DesignGateOff,
			&record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(3)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
				Clock: func() time.Time { return fixedNow }, Steps: tc.policy.Steps()}, nil)
			admission := New(record.NewStore(), engine, 1, testProject, nil)
			admission.now = func() time.Time { return fixedNow }
			parkedRoot(t, pool)
			inTx(t, pool, func(tx pgx.Tx) {
				records := record.NewStore()
				if err := records.KeepReadmittedApproval(ctx, tx, "LEGION-ROOT", record.KeptApproval{Step: record.DesignStepSpec, Approved: 2, Latest: 3}); err != nil {
					t.Fatalf("keep the earlier re-admission's pair: %v", err)
				}
				if tc.gate != nil {
					if err := records.PutGate(ctx, tx, *tc.gate); err != nil {
						t.Fatalf("put the gate: %v", err)
					}
				}
			})
			readmitRoot(t, pool, admission)
			want := 0
			if tc.keeps {
				want = 2
			}
			inTx(t, pool, func(tx pgx.Tx) {
				if approved, _, err := record.NewStore().ReadmittedApproval(ctx, tx, "LEGION-ROOT"); err != nil || approved != want {
					t.Fatalf("kept approval after the re-admission = %d, %v; want %d", approved, err, want)
				}
			})
		})
	}
}

// Under an armed gate, a root re-admitted on a stale approval, whose start then finishes without
// delivering, and which is parked and re-admitted again with no gate registered between, still
// starts its architect naming both versions: the second re-admission finds no gate and keeps the
// pair the first kept, which the undelivered start released.
func TestARootReadmittedTwiceWithNoStartDeliveredIsStillToldBothVersions(t *testing.T) {
	t.Parallel()
	versions := keptVersions(3, 4)
	ctx := context.Background()
	pool := migratedPool(t)
	engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
		Clock: func() time.Time { return fixedNow }, Steps: config.DesignGateRootIssues.Steps()}, nil)
	admission := New(record.NewStore(), engine, 1, testProject, nil)
	admission.now = func() time.Time { return fixedNow }
	parkedRoot(t, pool)
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(3)}); err != nil {
			t.Fatalf("put the gate: %v", err)
		}
	})
	readmitRoot(t, pool, admission)
	if starts := architectStartRows(t, pool); len(starts) != 1 ||
		starts[0].Task != architectStart(t, pool, admission, "LEGION-ROOT", versions) {
		t.Fatalf("first architect starts %#v, want one whose task names %q", starts, versions)
	}
	// The start finishes without delivering (its tree parked again first): its row goes, and with
	// it its claim on the pair.
	if _, err := pool.Exec(ctx, "delete from outbox"); err != nil {
		t.Fatalf("finish the first start without delivering: %v", err)
	}
	if _, err := pool.Exec(ctx, "delete from slots"); err != nil {
		t.Fatalf("free the slot: %v", err)
	}
	parkedRoot(t, pool)
	apply(t, pool, admission, "readmitted-again", intake.DispatchIssue{Key: "LEGION-ROOT", ResolvedRepo: "acme/widgets", Seq: 9, Type: "issue.updated",
		Status: "todo", Title: "root", Rank: "A", HandedOver: true}, admission.engine)
	if starts := architectStartRows(t, pool); len(starts) != 1 ||
		starts[0].Task != architectStart(t, pool, admission, "LEGION-ROOT", versions) {
		t.Fatalf("second architect starts %#v, want one whose task names %q", starts, versions)
	}
}

// keptVersions is the start task's sentence for the person's approval of version approved of
// LEGION-ROOT's primary document, which has moved on to version latest
// (workflow.KeptDecisionsTask): it names that approval, asks for a request of the latest version
// and names R1's path beside it (dispatch://INFRA-3320, R2).
func keptVersions(approved, latest int) string {
	return fmt.Sprintf("A person approved version %d of the primary document, and the primary document is now at version %d. "+
		"Request approval of version %d, as skill://legion-architect/references/design-gate.md (\"The armed gate\") says. "+
		"The other way is to write LEGION-ROOT as a view on an approved ancestor and register the step on that ancestor's approval, as the same page says.",
		approved, latest, latest)
}

// The approval a re-admission keeps is the person's own (record.DesignGate.ApprovedByPerson), never
// the version an ancestor's approval opened the step at (dispatch://INFRA-3320, R2 and R3). A step
// that stands open on a basis at version 4 holds the person's approval of version 2 apart, and the
// new generation's start task names that approval, asks for a request of version 4 and names R1's
// path beside it, ahead of the first act of the shape the record gives the root
// (workflow.ArchitectStartTask). A step on a basis that holds no person's approval names none, and
// so names no approval of version 4. A step whose basis a new version closed falls back to the
// person's approval, and the task names it at the new version.
func TestTheKeptApprovalOfAReadmittedRootIsThePersonsAndNotTheBasis(t *testing.T) {
	t.Parallel()
	basis := record.GateBasis{Issue: "LEGION-UP", ArtifactID: "artifact-up", Version: 3, Approval: record.EventMark{Seq: 40, At: fixedNow},
		Approver: "user:alice", RegisteredAt: fixedNow}
	// The person approved version 2 of LEGION-ROOT's primary document; the basis opened version 4.
	personal := record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4, ApprovedVersion: new(2),
		ApprovedMark: record.EventMark{Seq: 3, At: fixedNow}}
	closed := record.CloseBasis(record.OpenOnBasis(personal, basis))
	closed.LatestVersion = 5
	for _, tc := range []struct {
		name     string
		gate     record.DesignGate
		want     string
		approved int
	}{
		{"a step open on a basis that keeps the person's approval of version 2", record.OpenOnBasis(personal, basis), keptVersions(2, 4), 2},
		{"a step open on a basis with no person's approval",
			record.OpenOnBasis(record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 4}, basis), "", 0},
		{"a step whose basis a new version closed", closed, keptVersions(2, 5), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			pool := migratedPool(t)
			engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
				Clock: func() time.Time { return fixedNow }, Steps: config.DesignGateRootIssues.Steps()}, nil)
			admission := New(record.NewStore(), engine, 1, testProject, nil)
			admission.now = func() time.Time { return fixedNow }
			parkedRoot(t, pool)
			seedGate(t, pool, tc.gate)

			readmitRoot(t, pool, admission)

			starts := architectStartRows(t, pool)
			if want := architectStart(t, pool, admission, "LEGION-ROOT", tc.want); len(starts) != 1 || starts[0].Task != want {
				t.Fatalf("architect starts %#v, want one whose task is %q", starts, want)
			}
			if tc.want == "" && strings.Contains(starts[0].Task, "A person approved") {
				t.Fatalf("the start task = %q, want it to name no approval: no person approved a version of the root's document", starts[0].Task)
			}
			inTx(t, pool, func(tx pgx.Tx) {
				if approved, _, err := record.NewStore().ReadmittedApproval(ctx, tx, "LEGION-ROOT"); err != nil || approved != tc.approved {
					t.Fatalf("kept approval after the re-admission = %d, %v; want %d", approved, err, tc.approved)
				}
			})
		})
	}
}

// assertGateNotice fails unless key's one notice of kind names actor and ref.
func assertGateNotice(t *testing.T, pool *pgxpool.Pool, key string, kind record.NoticeKind, actor, ref string) record.Notice {
	t.Helper()
	got := gateNotices(t, pool, key, kind)
	if len(got) != 1 || got[0].Actor != actor || got[0].Ref != ref {
		t.Fatalf("%s notices of %s = %#v, want one naming actor %q and ref %q", kind, key, got, actor, ref)
	}
	return got[0]
}

// gates.design off opens the gate at registration with no person's review, so the design-approved
// notice names no person, though register_gate read Dispatch's approval and its reviewer.
func TestAGateOpenedByPolicyNamesNoPerson(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Repositories: testRepositories,
		Clock: func() time.Time { return fixedNow }, Steps: config.DesignGateOff.Steps()}, nil)
	admission := New(record.NewStore(), engine, 1, testProject, nil)
	admission.now = func() time.Time { return fixedNow }
	seedSlotted(t, pool, "LEGION-ROOT", "A")
	if _, err := applyRankedFact(t, context.Background(), pool, "api", "registered-off",
		intake.GateRegistered{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", Version: 3, ApprovedVersion: 3, ReviewedBy: alice}, engine, admission); err != nil {
		t.Fatalf("register the gate: %v", err)
	}
	assertGateNotice(t, pool, "LEGION-ROOT", "design-approved", "", "dispatch://LEGION-ROOT/spec")
}

// A registration Dispatch already shows reviewed names the reviewer: an approval of the latest
// version on its design-approved notice, a changes request on its design-changes-requested notice.
func TestARegistrationAlreadyReviewedNamesTheReviewer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fact intake.GateRegistered
		kind record.NoticeKind
	}{
		{"approved", intake.GateRegistered{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", Version: 3, ApprovedVersion: 3, ReviewedBy: alice}, "design-approved"},
		{"changes requested", intake.GateRegistered{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", Version: 3, ChangesRequestedVersion: 3,
			ChangesReason: "name the rollback path", ReviewedBy: alice}, "design-changes-requested"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := newAdmission(t, 1, nil)
			seedSlotted(t, pool, "LEGION-ROOT", "A")
			if _, err := applyRankedFact(t, context.Background(), pool, "api", "registered", tc.fact, admission.engine, admission); err != nil {
				t.Fatalf("register the gate: %v", err)
			}
			assertGateNotice(t, pool, "LEGION-ROOT", tc.kind, "user:alice", "dispatch://LEGION-ROOT/spec")
		})
	}
}

// A person's review of a registered spec reaches the architect naming who made it and where: an
// approval on design-approved, a changes request on design-changes-requested with its reason.
func TestASpecDecisionNoticeNamesWhoMadeItAndWhere(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		fact intake.DispatchArtifact
		kind record.NoticeKind
	}{
		{"approved", intake.DispatchArtifact{Key: "LEGION-ROOT", ArtifactID: "artifact-root", Kind: intake.DispatchArtifactApproved, Version: 3, Actor: alice}, "design-approved"},
		{"changes requested", intake.DispatchArtifact{Key: "LEGION-ROOT", ArtifactID: "artifact-root", Kind: intake.DispatchArtifactChangesRequested, Version: 3,
			Reason: "name the rollback path", Actor: alice}, "design-changes-requested"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := newAdmission(t, 1, nil)
			seedSlotted(t, pool, "LEGION-ROOT", "A")
			inTx(t, pool, func(tx pgx.Tx) {
				if err := record.NewStore().PutGate(context.Background(), tx, record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 3}); err != nil {
					t.Fatalf("put the gate: %v", err)
				}
			})
			if _, err := applyRankedFact(t, context.Background(), pool, "dispatch", "review", tc.fact, admission.engine, admission); err != nil {
				t.Fatalf("apply the review: %v", err)
			}
			notice := assertGateNotice(t, pool, "LEGION-ROOT", tc.kind, "user:alice", "dispatch://LEGION-ROOT/spec")
			if notice.Version != 3 || notice.Reason != tc.fact.Reason {
				t.Fatalf("notice %#v, want version 3 and reason %q", notice, tc.fact.Reason)
			}
		})
	}
}

// A person who approves the latest version of a parked labelled root's spec hands the root over
// (sjawhar/legion#2619): the daemon queues its todo and writes no notice. The approval is still the
// newest the gate knows of, so the re-admission that todo brings keeps no stale pair: the gate was
// approved at version 2 and revised to 3 before the park, and the person has now approved 3. A
// start that named the pair would tell the new architect to request approval of the version the
// person just approved, and send the person an ask they have already answered.
func TestARootAPersonsApprovalHandsOverIsToldNoStaleApproval(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := migratedPool(t)
	admission := newAdmission(t, 1, nil)
	parkedRoot(t, pool)
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutGate(ctx, tx, record.DesignGate{Issue: "LEGION-ROOT", ArtifactID: "artifact-root", LatestVersion: 3,
			ApprovedVersion: new(2)}); err != nil {
			t.Fatalf("put the gate: %v", err)
		}
	})
	view := &dispatch.Issue{Key: "LEGION-ROOT", Project: testProject, Title: "root", Status: "backlog", Labels: []string{dispatch.LegionLabel},
		HandedOver: true, PrimaryArtifactID: "artifact-root"}
	approval := intake.DispatchArtifact{Key: "LEGION-ROOT", ArtifactID: "artifact-root", Kind: intake.DispatchArtifactApproved,
		Version: 3, Mark: record.EventMark{Seq: 4, At: fixedNow}, Actor: alice, Issue: view}
	if _, err := applyRankedFact(t, ctx, pool, "dispatch", "approved", approval, admission.engine, admission); err != nil {
		t.Fatalf("apply the person's approval: %v", err)
	}
	if told := gateNotices(t, pool, "LEGION-ROOT", "design-approved"); len(told) != 0 {
		t.Fatalf("design-approved notices for LEGION-ROOT = %#v, want none: the approval is the person's handover", told)
	}
	var handovers []record.StatusWrite
	for _, effect := range effects(t, pool) {
		if write, ok := effect.payload.(record.StatusWrite); ok && effect.issue == "LEGION-ROOT" {
			handovers = append(handovers, write)
		}
	}
	if want := []record.StatusWrite{record.PersonHandoverStatusWrite("todo", "backlog")}; !reflect.DeepEqual(handovers, want) {
		t.Fatalf("status writes for LEGION-ROOT = %#v, want the person's handover %#v", handovers, want)
	}
	readmitRoot(t, pool, admission)
	starts := architectStartRows(t, pool)
	if len(starts) != 1 {
		t.Fatalf("architect starts %#v, want one", starts)
	}
	if starts[0].Task != architectStart(t, pool, admission, "LEGION-ROOT", "") || (starts[0].Kept != nil && starts[0].Kept.Approved != 0) {
		t.Fatalf("the start's task %q (kept %#v) names an approval pair, want the root's own first task alone: the person approved the latest version",
			starts[0].Task, starts[0].Kept)
	}
	inTx(t, pool, func(tx pgx.Tx) {
		if approved, latest, err := record.NewStore().ReadmittedApproval(ctx, tx, "LEGION-ROOT"); err != nil || approved != 0 || latest != 0 {
			t.Fatalf("kept approval after the re-admission = %d, %d, %v; want none", approved, latest, err)
		}
	})
}
