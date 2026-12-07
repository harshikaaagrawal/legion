package workflow

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
)

// firstScope is the first scope of issue's run read in tx (Engine.scopes): the issue itself for a
// run with no plan rows, and the plan's one task for a plan of one. A test that names no task
// reads it for an issue whose plan holds one task or none.
func firstScope(ctx context.Context, tx pgx.Tx, e *Engine, issue record.Issue) (TaskScope, error) {
	scopes, err := e.scopes(ctx, tx, issue)
	if err != nil {
		return TaskScope{}, err
	}
	if len(scopes) == 0 {
		return TaskScope{}, fmt.Errorf("read %s at generation %d: its plan holds no task", issue.Key, issue.Generation)
	}
	return scopes[0], nil
}

// startPromotedOn starts role's worker of issue as a re-admitted tree's promotion does, on the
// scope of role's step's task (PromotedScope, StartPromotedWorker), with no carried slot.
func (e *Engine) startPromotedOn(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role) error {
	s, err := e.PromotedScope(ctx, tx, issue, role)
	if err != nil {
		return err
	}
	_, err = e.StartPromotedWorker(ctx, tx, s, role, false, nil)
	return err
}

// sendOwedOn sends role of issue the work of row's entry as admission's sweep does, on the scope
// of role's step's task (PromotedScope, SendOwedEntry).
func (e *Engine) sendOwedOn(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, row record.PhaseRow) error {
	s, err := e.PromotedScope(ctx, tx, issue, role)
	if err != nil {
		return err
	}
	return e.SendOwedEntry(ctx, tx, s, role, row)
}

// repairSilenceOn is the silence repair of issue, its own root, for fact's role, on the scope of
// that role's step's task (PromotedScope, repairSilence).
func (e *Engine) repairSilenceOn(ctx context.Context, tx pgx.Tx, issue record.Issue, run record.RoleRun, row record.PhaseRow,
	fact intake.WorkerSilent, now time.Time,
) error {
	s, err := e.PromotedScope(ctx, tx, issue, fact.Role)
	if err != nil {
		return err
	}
	return e.repairSilence(ctx, tx, s, issue, run, row, fact, now)
}

// ownerOn is the suspended owner role of issue, its own root, whose claim's run is run, on the
// scope of role's step's task (PromotedScope), as the boot reads it (suspendedPhaseOwners).
func (e *Engine) ownerOn(ctx context.Context, tx pgx.Tx, issue record.Issue, role claim.Role, run record.RoleRun) (suspendedOwner, error) {
	s, err := e.PromotedScope(ctx, tx, issue, role)
	return suspendedOwner{scope: s, root: issue, role: role, run: run}, err
}

// agentClaim is the claim token of agent on key, in the project the workflow's tests run.
func agentClaim(t *testing.T, key string, agent claim.Agent) claim.Token {
	t.Helper()
	token, err := claim.AgentToken("legion", key, agent)
	if err != nil {
		t.Fatalf("the claim of %s on %s: %v", agent, key, err)
	}
	return token
}

// startClaim is the claim start, a start of key's outbox, stands for
// (record.SuperviseRequest.ClaimOf), in the project the workflow's tests run: the claim it names,
// else its role's own, which a start of its role's own claim names none of
// (record.SuperviseClaimNamed).
func startClaim(t *testing.T, key string, start record.SuperviseRequest) claim.Token {
	t.Helper()
	token, err := start.ClaimOf("legion", key)
	if err != nil {
		t.Fatalf("the claim of the start %+v of %s: %v", start, key, err)
	}
	return token
}
