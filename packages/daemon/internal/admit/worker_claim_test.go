package admit

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// keyedToken is the claim token of the agent named name on issue, in the test project.
func keyedToken(t *testing.T, issue string, name claim.Agent) claim.Token {
	t.Helper()
	project, err := claim.ProjectToken(testProject)
	if err != nil {
		t.Fatal(err)
	}
	token, err := claim.AgentToken(project, issue, name)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

// seedStoredClaim records token, a claim of issue in tree whose stored role is role, in state,
// suspended by suspendedBy ("" for none).
func seedStoredClaim(t *testing.T, pool *pgxpool.Pool, tree, issue string, token claim.Token, role claim.Role, state, suspendedBy string) {
	t.Helper()
	project, err := claim.ProjectToken(testProject)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(context.Background(), `insert into claims (token, project, tree, issue, role, generation, session, session_file,
		state, launch_failures, prompt_failures, prompt_retires, uncertain_streak, suspended_by)
		values ($1, $2, $3, $4, $5, 1, 'ses', '/sessions/ses.jsonl', $6, 0, 0, 0, 0, $7)`,
		string(token), project, tree, issue, string(role), state, suspendedBy); err != nil {
		t.Fatalf("seed the claim %s: %v", token, err)
	}
}

// A slot holder testing on `implementer:a tester:a reviewer` is read as the claim of its step's
// agent, `…-implementer`, which the tester's row names: the repair over phase workers weighs the
// run of the agent that works the step, not the run of the role's own token, which holds no claim.
func TestASlotHolderIsReadAsTheClaimOfItsStepsAgent(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	const key = "LEGION-310"
	seedSlottedInPhase(t, pool, testProject, key, "A", phase.Testing, nil)
	keyed := keyedToken(t, key, "implementer")
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(context.Background(), tx,
			record.PhaseRow{Issue: key, Role: claim.RoleTester, Claim: keyed, StepTask: "a", StepPlace: 2, Entry: 2}); err != nil {
			t.Fatalf("seed the tester's row: %v", err)
		}
	})
	seedStoredClaim(t, pool, key, key, keyed, claim.RoleTester, "ready", "")
	admission := newAdmission(t, 1, nil)

	inTx(t, pool, func(tx pgx.Tx) {
		ctx := context.Background()
		issues, slots, facts, err := admission.reread(ctx, tx)
		if err != nil {
			t.Fatalf("read the line: %v", err)
		}
		read, err := admission.readSlotHolders(ctx, tx, issues, slots, facts)
		if err != nil {
			t.Fatalf("read the slot holders: %v", err)
		}
		var tester []claim.Token
		for _, held := range read.holders {
			if held.issue.Key == key && held.role == claim.RoleTester {
				tester = append(tester, held.token)
			}
		}
		if len(tester) != 1 || tester[0] != keyed || read.runs[keyed].Claim == nil {
			t.Fatalf("the tester held of %s = %v, want the claim %s with its run", key, tester, keyed)
		}
	})
}

// A start the tester of `implementer:a tester:a reviewer` owes, held for its slot, would reach key
// a's claim `…-implementer`, which the tester's row names. That claim was stopped after the row was
// written, so the row would only start a stopped worker, and the repair finishes it. A repair that
// weighed the claim of the role's own token, `…-tester`, finds no claim and keeps the row.
func TestAHeldStartOfAKeyedAgentStoppedSinceIsFinished(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	const key = "LEGION-310"
	seedSlottedInPhase(t, pool, testProject, key, "A", phase.Testing, nil)
	keyed := keyedToken(t, key, "implementer")
	inTx(t, pool, func(tx pgx.Tx) {
		if err := record.NewStore().PutPhase(context.Background(), tx,
			record.PhaseRow{Issue: key, Role: claim.RoleTester, Claim: keyed, StepTask: "a", StepPlace: 2, Entry: 2}); err != nil {
			t.Fatalf("seed the tester's row: %v", err)
		}
		if err := workflow.StartOrOwe(context.Background(), tx, record.NewStore(), key, record.SuperviseRequest{Op: "start", Tree: key,
			Role: claim.RoleTester, Generation: 1, Phase: phase.Testing, Task: "Test the widget.", NeedsSlot: true}, fixedNow); err != nil {
			t.Fatalf("queue the tester's held start: %v", err)
		}
	})
	seedStoredClaim(t, pool, key, key, keyed, claim.RoleTester, "retired", "")
	if _, err := pool.Exec(context.Background(), `update claims set retired_at_write_mark = (select max(write_mark) + 1 from outbox) where token = $1`,
		string(keyed)); err != nil {
		t.Fatalf("mark the stop after the held start: %v", err)
	}
	admission := newAdmission(t, 1, nil)
	var held int
	if err := pool.QueryRow(context.Background(), `select count(*) from outbox where kind = 'supervise' and issue = $1`, key).Scan(&held); err != nil || held != 1 {
		t.Fatalf("the held starts of %s = %d, %v; want the tester's one: the case's premise", key, held, err)
	}

	// The Dispatch fact is applied through the mirror, as the daemon applies it, whose write of the
	// issue's row is the record the pass runs for (Admission.Apply's pass rule).
	applyMirrored(t, pool, admission, "observe", intake.DispatchIssue{Key: "LEGION-9", Seq: 5, Type: "issue.updated", Status: "backlog",
		Title: "someone else's", Rank: "Z", ResolvedRepo: "acme/widgets"}, workflow.New(record.NewStore(), workflow.Config{Project: testProject,
		Repositories: testRepositories, Steps: config.DesignGateRootIssues.Steps(), Linger: time.Hour, Clock: func() time.Time { return fixedNow }}, nil))

	var after int
	if err := pool.QueryRow(context.Background(), `select count(*) from outbox where kind = 'supervise' and issue = $1 and payload->>'role' = 'tester'`, key).Scan(&after); err != nil {
		t.Fatalf("read the held starts of %s: %v", key, err)
	}
	if after != 0 {
		t.Fatalf("the held start of the tester's step stands, want it finished: key a's agent %s was stopped after it", keyed)
	}
}
