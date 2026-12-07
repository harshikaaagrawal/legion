package daemon

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// A controller publication sends the registered controller's session to Dispatch only while
// controller_p0 is on, and null in its place while it is off, at the stored revision either way
// (dispatch://INFRA-7563 R1 and R4). Dispatch takes a P0 write from the controller's broker
// credential only while it holds that session, so with the setting off Dispatch refuses the
// controller as it refuses every other role, and a session published under the setting is cleared.
func TestControllerPublicationSendsTheSessionOnlyUnderControllerP0(t *testing.T) {
	t.Parallel()
	const session = "controller-session"
	pool := isolatedOutboxPool(t)
	registerProjectControllerAs(t, pool.Config().ConnString(), "LEGION", session)
	var revision int64
	if err := store.Transact(t.Context(), pool, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		_, revision, err = store.ControllerPublication(ctx, tx, "legion")
		return err
	}); err != nil {
		t.Fatalf("read the stored controller publication: %v", err)
	}
	for _, tc := range []struct {
		name string
		on   bool
	}{{"off", false}, {"on", true}} {
		t.Run(tc.name, func(t *testing.T) {
			runner := newOutbox(pool, record.NewStore(), &outboxDispatch{}, nil, nil, nil, nil, nil, nil,
				"legion", "LEGION", t.TempDir(), "", nil, nil, false, quietLogger())
			runner.controllerP0 = tc.on
			type publication struct {
				project  string
				session  *string
				revision int64
			}
			var sent []publication
			runner.putProjectController = func(_ context.Context, project string, controller *string, revision int64) (dispatch.ProjectControllerRecord, error) {
				sent = append(sent, publication{project: project, session: controller, revision: revision})
				return dispatch.ProjectControllerRecord{Session: controller, Revision: &revision}, nil
			}
			if err := runner.publishProjectController(t.Context(), "LEGION"); err != nil {
				t.Fatalf("publish the controller: %v", err)
			}
			if len(sent) != 1 || sent[0].project != "LEGION" || sent[0].revision != revision {
				t.Fatalf("publications %+v, want one of LEGION at revision %d", sent, revision)
			}
			switch got := sent[0].session; {
			case tc.on && (got == nil || *got != session):
				t.Fatalf("controller_p0 on published session %v, want %q", got, session)
			case !tc.on && got != nil:
				t.Fatalf("controller_p0 off published session %q, want null", *got)
			}
		})
	}
}
