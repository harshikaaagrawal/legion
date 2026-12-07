package registry_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/tools/moves/internal/gitx"
	"github.com/sjawhar/legion/tools/moves/internal/manifest"
	"github.com/sjawhar/legion/tools/moves/internal/refuse"
	"github.com/sjawhar/legion/tools/moves/internal/testrepo"
)

// asksMoveID names the scratch move: internal/asks renamed to internal/modules/asks, with the
// import of its one caller, api/api.go, rewritten.
const asksMoveID = "20261201120000-asks"

func asksMove() manifest.Manifest {
	return manifest.Manifest{
		ID: asksMoveID, Kind: manifest.FileRename,
		Sources: []string{"internal/asks"}, Destinations: []string{"internal/modules/asks"},
		Writes: []string{"internal/asks", "internal/modules/asks", "api"},
	}
}

// Merge groups and manual main runs check each registry entry against its parent, not the whole
// group's tip against its base. Ordinary runs still check the whole branch: committing the map
// before the mechanical move is valid, but adding an unrelated edit after the move is not.
func TestRegistryReportChecksAMergeGroupByEntryAndABranchByItsHead(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	dir := testrepo.Init(t, map[string]string{
		"go.mod":                "module example.com/m\n\ngo 1.27\n",
		"internal/asks/asks.go": "package asks\n\nfunc Followers() int { return 1 }\n",
		"api/api.go":            "package api\n\nimport \"example.com/m/internal/asks\"\n\nvar N = asks.Followers()\n",
		"README.md":             "readme\n",
	})
	r, err := gitx.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	mainTip := testrepo.Git(t, dir, "rev-parse", "HEAD")
	registry := manifest.RegistryDir + "/" + asksMoveID
	commitOn := func(parent string, files map[string]string, message string) string {
		t.Helper()
		testrepo.Git(t, dir, "checkout", "-q", "--detach", parent)
		return testrepo.Commit(t, dir, files, nil, message)
	}

	move := testrepo.MoveCommit(t, r, mainTip, asksMove())
	unrelated := commitOn(move, map[string]string{"README.md": "another pull request\n"}, "an unrelated entry")
	// One commit that holds the move and an edit of README.md: the move's tree staged on main's
	// tip, and the edit committed with it.
	testrepo.Git(t, dir, "checkout", "-q", "--detach", move)
	testrepo.Git(t, dir, "reset", "-q", "--soft", mainTip)
	mixed := testrepo.Commit(t, dir, map[string]string{"README.md": "edited with the move\n"}, nil, "a move with an unrelated edit")
	mapText := testrepo.Show(t, dir, move, registry+"/manifest.json") + "\n"
	editsMerged := commitOn(move, map[string]string{registry + "/manifest.json": mapText + "\n"}, "an edit of a merged map")
	malformed := commitOn(mainTip, map[string]string{manifest.RegistryDir + "/20261201130000-broken/manifest.json": "{\n"}, "a malformed map")
	// A move branch made as tools/moves/README.md says: the map committed alone, then the files
	// the map makes.
	mapAlone := commitOn(mainTip, map[string]string{registry + "/manifest.json": mapText}, "the map alone")
	branch := testrepo.MoveCommit(t, r, mapAlone, asksMove())
	before := commitOn(mainTip, map[string]string{"README.md": "before the move\n"}, "an entry before the move")
	moveAfter := testrepo.MoveCommit(t, r, before, asksMove())
	around := commitOn(moveAfter, map[string]string{"README.md": "after the move\n"}, "an entry after the move")

	const queue = "refs/heads/gh-readonly-queue/main/pr-2-0123456789abcdef0123456789abcdef01234567"
	asks := []string{asksMoveID}
	for _, tc := range []struct {
		name, event, ref string
		originMain, head string   // the commits origin/main and HEAD name
		moves            []string // the maps the run checks
		problem          string   // a path the run's one problem names, or none
		refusal          string   // the kind of the refusal the run returns instead, or none
	}{
		{name: "a merge group of the move's entry and then another pull request's", event: "merge_group", ref: queue, originMain: mainTip, head: unrelated, moves: asks},
		{name: "a merge group with unrelated entries before and after the move", event: "merge_group", ref: queue, originMain: mainTip, head: around, moves: asks},
		{name: "a manual run on main over the same commits", event: "workflow_dispatch", ref: "refs/heads/main", originMain: mainTip, head: unrelated, moves: asks},
		{name: "a merge group entry that is the move with an unrelated edit", event: "merge_group", ref: queue, originMain: mainTip, head: mixed, moves: asks, problem: "README.md"},
		{name: "a merge group entry that edits a map main has merged", event: "merge_group", ref: queue, originMain: move, head: editsMerged, problem: registry + "/manifest.json"},
		{name: "a merge group entry that adds a malformed map", event: "merge_group", ref: queue, originMain: mainTip, head: malformed, refusal: "bad-move-map"},
		{name: "a pull request whose branch commits its map before the move", event: "pull_request", ref: "refs/pull/1/merge", originMain: mainTip, head: branch, moves: asks},
		{name: "a local run on that branch", originMain: mainTip, head: branch, moves: asks},
		{name: "a manual run on a move branch keeps head validation", event: "workflow_dispatch", ref: "refs/heads/move", originMain: mainTip, head: branch, moves: asks},
		{name: "a pull request whose branch adds an unrelated commit after its move", event: "pull_request", ref: "refs/pull/1/merge", originMain: mainTip, head: unrelated, moves: asks, problem: "README.md"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GITHUB_EVENT_NAME", tc.event)
			t.Setenv("GITHUB_REF", tc.ref)
			testrepo.Git(t, dir, "update-ref", "refs/remotes/origin/main", tc.originMain)
			testrepo.Git(t, dir, "checkout", "-q", "--detach", tc.head)

			report, err := registryReport(ctx)
			if tc.refusal != "" {
				var refusal *refuse.Refusal
				if !errors.As(err, &refusal) || refusal.Kind != tc.refusal {
					t.Fatalf("registryReport = %+v, %v; want a %s refusal", report, err, tc.refusal)
				}
				return
			}
			if err != nil {
				t.Fatalf("registryReport could not check the history: %v", err)
			}
			if report.Head != tc.head || report.Base != tc.originMain || !slices.Equal(report.Moves, tc.moves) {
				t.Fatalf("registryReport checked maps %v at %s against %s; want %v at %s against %s", report.Moves, report.Head, report.Base, tc.moves, tc.head, tc.originMain)
			}
			if tc.problem == "" && len(report.Problems) != 0 {
				t.Fatalf("registryReport refused a valid history: %v", report.Problems)
			}
			if tc.problem != "" && (len(report.Problems) != 1 || !strings.Contains(report.Problems[0].Error(), tc.problem)) {
				t.Fatalf("registryReport found problems %v; want one naming %s", report.Problems, tc.problem)
			}
		})
	}
}

func TestRegistryReportPreservesRangeHistoryAndReadFailures(t *testing.T) {
	testrepo.Isolate(t)
	ctx := context.Background()
	dir := testrepo.Init(t, map[string]string{"README.md": "base\n"})
	mainTip := testrepo.Git(t, dir, "rev-parse", "HEAD")
	side := testrepo.Commit(t, dir, map[string]string{"README.md": "side\n"}, nil, "a side commit")
	r, err := gitx.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	// The supplied base is an ancestor only through the second parent, not on the range's
	// first-parent line. Head validation alone would accept this history with no moves.
	head, err := r.CommitTree(ctx, nil, mainTip+"^{tree}", []string{mainTip, side}, "a merge\n")
	if err != nil {
		t.Fatal(err)
	}
	testrepo.Git(t, dir, "checkout", "-q", "--detach", head)
	t.Chdir(dir)

	for _, event := range []string{"merge_group", "workflow_dispatch"} {
		t.Run(event, func(t *testing.T) {
			t.Setenv("GITHUB_EVENT_NAME", event)
			t.Setenv("GITHUB_REF", "refs/heads/main")
			testrepo.Git(t, dir, "update-ref", "refs/remotes/origin/main", side)
			_, err := registryReport(ctx)
			var refusal *refuse.Refusal
			if !errors.As(err, &refusal) || refusal.Kind != "base-not-first-parent" {
				t.Fatalf("registryReport with a second-parent base = %v; want base-not-first-parent", err)
			}

			testrepo.Git(t, dir, "update-ref", "-d", "refs/remotes/origin/main")
			if _, err := registryReport(ctx); err == nil || !strings.Contains(err.Error(), main) {
				t.Fatalf("registryReport with no origin/main = %v; want a read failure naming %s", err, main)
			}
		})
	}
}
