package daemon

import (
	"context"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/fake"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

type deadlineReader struct {
	*fake.Runtime
	deadline time.Time
	bounded  bool
}

func (r *deadlineReader) PodWorkspaceWork(ctx context.Context, issue string, allHeads bool, mergedHeads []string) (runtime.WorkspaceWork, error) {
	r.deadline, r.bounded = ctx.Deadline()
	return r.Runtime.PodWorkspaceWork(ctx, issue, allHeads, mergedHeads)
}

// The daemon gives the read of a pod's workspace (readPodWorkspace) the deployment's
// slow_command_timeout_seconds and one sweep interval more, no less and no more, so a read the
// runtime gives the pod's launcher or role's shim that budget for is not cut by the daemon first.
// The supervisor's store answers the merged heads the read is sent first (store.Store.MergedHeads),
// none for an issue it does not record.
func TestAPodWorkspaceReadIsBoundedByTheSlowCommandBudget(t *testing.T) {
	t.Parallel()
	const slow, sweep = 7 * time.Minute, time.Minute
	reader := &deadlineReader{Runtime: fake.NewRuntime()}
	st := outboxTreeStore(t, isolatedOutboxPool(t))
	s := &supervision{cfg: config.Config{SlowCommandTimeout: slow}, plan: plan{project: "legion", orphanSweep: sweep}, runtime: reader,
		supervisor: &supervisor{store: st}, log: quietLogger()}
	start := time.Now()
	s.readPodWorkspace(context.Background(), "LEGION-8", supervise.PodRound("pod-a"), runtime.Known{}, viaIssue, start, false)
	if !reader.bounded {
		t.Fatal("the daemon gave the read no deadline, want slow_command_timeout_seconds and a sweep interval")
	}
	end := time.Now()
	if reader.deadline.Before(start.Add(slow+sweep)) || reader.deadline.After(end.Add(slow+sweep)) {
		t.Fatalf("the daemon gave the read a deadline %v after the read began, want %v: slow_command_timeout_seconds (%v) and a sweep interval (%v)",
			reader.deadline.Sub(start), slow+sweep, slow, sweep)
	}
}
