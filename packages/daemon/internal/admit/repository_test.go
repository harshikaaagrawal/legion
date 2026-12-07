package admit

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

func rootTodo(key string, seq int64, resolved string) intake.DispatchIssue {
	return intake.DispatchIssue{Key: key, Seq: seq, Type: "issue.updated", Status: "todo", Title: key, Rank: "A", HandedOver: handed, ResolvedRepo: resolved}
}

// Admission never records a root from a retained event whose repository nobody read
// (ResolvedRepoMissing): the event is refused, so it is retried once the consumer's preparation
// reads it, and the root is not admitted on a guess. A recorded root's retained event is applied
// with the record's repository.
func TestARetainedRootEventIsNeverAdmittedWithoutItsRepository(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	retained := rootTodo("LEGION-208", 1, "")
	retained.ResolvedRepoMissing = true
	if _, err := applyRankedFact(t, context.Background(), pool, "dispatch", "retained", retained, admission.engine, admission); err == nil ||
		!strings.Contains(err.Error(), "predates Dispatch's resolved_repo") {
		t.Fatalf("applying a retained root event = %v, want it refused for retry", err)
	}
	if got := maybeIssue(t, pool, "LEGION-208"); got != nil {
		t.Fatalf("LEGION-208 recorded as %#v, want it not admitted", got)
	}
	apply(t, pool, admission, "root-todo", rootTodo("LEGION-208", 2, "acme/widgets"), admission.engine)
	edited := rootTodo("LEGION-208", 3, "")
	edited.Title, edited.ResolvedRepoMissing = "renamed", true
	apply(t, pool, admission, "retained-rename", edited, admission.engine)
	if got := issue(t, pool, "LEGION-208"); got.Repo != "acme/widgets" || got.Title != "renamed" {
		t.Fatalf("LEGION-208 = %#v, want the retained rename applied on acme/widgets", got)
	}
	for _, effect := range effects(t, pool) {
		if post, ok := effect.payload.(record.MessagePost); ok {
			t.Fatalf("a repository note was posted: %q", post.Body)
		}
	}
}

// A root handed to Legion in todo is recorded on the repository it resolves to, at that
// repository's default branch, whatever the branch is named; a live event and the boot listing
// record it the same way.
func TestARootIsRecordedOnItsResolvedRepositoryAndItsDefaultBranch(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	apply(t, pool, admission, "root-todo", rootTodo("LEGION-208", 1, "acme/tools"), admission.engine)
	reconcile(t, pool, admission, []dispatch.IssueSummary{
		{Key: "LEGION-209", Title: "LEGION-209", Status: "todo", Rank: "B", HandedOver: handed, ResolvedRepo: "acme/widgets"},
	})
	for key, want := range map[string][2]string{"LEGION-208": {"acme/tools", "release/v7.1"}, "LEGION-209": {"acme/widgets", "main"}} {
		got := issue(t, pool, key)
		if got.Repo != want[0] || got.DefaultBranch != want[1] || got.Phase != phase.Admitted {
			t.Fatalf("%s = %#v, want it admitted on %s at %s", key, got, want[0], want[1])
		}
	}
}

// A root whose repository resolves to none, or one GitHub does not answer for as a repository a
// role App reaches, is not admitted, and the daemon says why on the issue once for that
// resolution: a repeated event and the boot listing say nothing again, and once its repository
// resolves to one GitHub answers for, it is admitted.
func TestARootOnARepositoryLegionDoesNotServeIsNotAdmittedAndSaysWhy(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, resolved, want string
	}{
		{"none", "", "Legion did not admit this issue: its repository resolves to none. Set its repository (the issue header's Repository picker, or dispatch issue-update --repo owner/name), or the default repository of project " + testProject + ", in Dispatch, and move it to todo again."},
		{"left out", "acme/gadgets", "Legion did not admit this issue: the review App is not installed on acme/gadgets. GitHub answers for acme/gadgets neither as installed nor as present: install the App on it, or correct the repository (the issue header's Repository picker, or dispatch issue-update --repo owner/name), and move the issue to todo again."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := migratedPool(t)
			admission := newAdmission(t, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
			apply(t, pool, admission, "root-todo", rootTodo("LEGION-208", 1, tc.resolved), admission.engine)
			apply(t, pool, admission, "root-edited", rootTodo("LEGION-208", 2, tc.resolved), admission.engine)
			reconcileWithPosition(t, pool, admission, []dispatch.IssueSummary{
				{Key: "LEGION-208", Title: "LEGION-208", Status: "todo", Rank: "A", HandedOver: handed, LastSeq: 2, ResolvedRepo: tc.resolved},
			}, 10, 10, true)
			if got := maybeIssue(t, pool, "LEGION-208"); got != nil {
				t.Fatalf("LEGION-208 recorded as %#v, want it not admitted", got)
			}
			assertEffects(t, pool, []effect{{kind: record.OutboxKindDispatchMessage, issue: "LEGION-208", payload: record.MessagePost{Body: tc.want}}})

			apply(t, pool, admission, "root-repository-set", rootTodo("LEGION-208", 3, "acme/widgets"), admission.engine)
			if got := issue(t, pool, "LEGION-208"); got.Repo != "acme/widgets" || got.Status != "in_progress" {
				t.Fatalf("LEGION-208 once its repository is set = %#v, want it admitted on acme/widgets", got)
			}
		})
	}
}

// An admitted root's repository follows the one Dispatch resolves it to: the first pass that
// reads the change — a live event here — corrects the record onto acme/widgets and its default
// branch and keeps acme/tools as the repository the issue left, and the boot listing and the
// re-admission behind it find the record already on the repository Dispatch names, so they write
// nothing and the issue is told nothing at all.
func TestARecordedRootsRepositoryFollowsDispatchAcrossAnEditAListingAndAReadmission(t *testing.T) {
	t.Parallel()
	pool := migratedPool(t)
	admission := newAdmission(t, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	engine := workflow.New(record.NewStore(), workflow.Config{Project: testProject, Steps: config.DesignGateRootIssues.Steps(), Linger: time.Hour, Repositories: testRepositories, Clock: func() time.Time { return fixedNow }}, nil)
	until := fixedNow.Add(time.Hour)
	putIssue(t, pool, record.Issue{Key: "LEGION-LINGER", Repo: "acme/tools", DefaultBranch: "release/v7.1", GitHubRepo: "acme/tools", Project: testProject, Title: "lingering", Tree: "LEGION-LINGER",
		Phase: phase.Done, Generation: 3, Status: "done", DispatchStatus: "done", Rank: "A", LingerUntil: &until, LastDispatchSeq: 1, HandedOver: true})

	moved := testRepositories.prepared(rootTodo("LEGION-LINGER", 2, "acme/widgets"))
	moved.Status = "done"
	apply(t, pool, admission, "repository-edited", moved, engine)
	reconcileWithPosition(t, pool, admission, []dispatch.IssueSummary{
		{Key: "LEGION-LINGER", Title: "LEGION-LINGER", Status: "done", Rank: "A", HandedOver: handed, LastSeq: 2, ResolvedRepo: "acme/widgets"},
	}, 10, 10, true)
	apply(t, pool, admission, "readmitted", rootTodo("LEGION-LINGER", 3, "acme/widgets"), engine)

	got := issue(t, pool, "LEGION-LINGER")
	if got.Generation != 4 || got.Repo != "acme/widgets" || got.DefaultBranch != "main" || got.GitHubRepo != "acme/widgets" {
		t.Fatalf("re-admitted root = %#v, want generation 4 on acme/widgets at main", got)
	}
	if c := got.RepoCorrection; c == nil || c.Before != "acme/tools" || !c.At.Equal(fixedNow) {
		t.Fatalf("the correction = %+v, want acme/tools at %v, written once by the first pass", c, fixedNow)
	}
	for _, effect := range effects(t, pool) {
		if post, ok := effect.payload.(record.MessagePost); ok {
			t.Fatalf("the issue was told %q, want nothing: its record followed Dispatch", post.Body)
		}
	}
}
