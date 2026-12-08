package prompts

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
)

// A step of a role the deployment defines is told the headless mechanics every phase worker is
// told, then the role's own prompt file, then Legion's own part every phase worker ends with
// (worker-common.md, which holds the SEPARATE-POD line), in that order.
func TestComposeStepIsTheHeadlessMechanicsThePromptFileAndWorkerCommon(t *testing.T) {
	stateDir := t.TempDir()
	composer, err := New(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	promptFile := filepath.Join(t.TempDir(), "checker.md")
	want := []string{
		filepath.Join(stateDir, "prompts", "shared", "mechanics", "headless.md"),
		promptFile,
		filepath.Join(stateDir, "prompts", "go", "worker-common.md"),
	}
	if got := composer.ComposeStep(promptFile).RolePromptPaths; !slices.Equal(got, want) {
		t.Errorf("ComposeStep = %q, want %q", got, want)
	}
}

func TestRolePromptFileCompositionKeepsEachStepsProtocol(t *testing.T) {
	stateDir := t.TempDir()
	composer, err := New(stateDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []claim.Role{claim.RolePlanner, claim.RoleImplementer, claim.RoleTester, claim.RoleReviewer} {
		t.Run(string(role), func(t *testing.T) {
			file := string(role) + ".md"
			promptCopy := filepath.Join(stateDir, "role-prompts", file)
			want := []string{
				filepath.Join(stateDir, "prompts", "shared", "mechanics", "headless.md"),
				promptCopy,
				filepath.Join(stateDir, "prompts", "go", file),
				filepath.Join(stateDir, "prompts", "go", "worker-common.md"),
			}
			if got := composer.ComposeStepWithPrompt(role, promptCopy).RolePromptPaths; !slices.Equal(got, want) {
				t.Errorf("role prompt parts = %q, want %q", got, want)
			}
		})
	}
}

// A broken role sequence drops the shared core, uses a root prompt for a child, or makes the Go
// daemon's instructions win before the shared role instructions. The prompt paths are what every
// launch concatenates into the one prompt file its agent reads, so their order is the contract. The
// Go daemon's text is the role's own part, then the part every architect or every phase worker
// shares.
func TestComposeOrdersSharedRolePartsBeforeTheGoDaemonParts(t *testing.T) {
	stateDir := t.TempDir()
	composer, err := New(stateDir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for _, tc := range []struct {
		name    string
		role    claim.Role
		isRoot  bool
		shared  []string
		goParts []string
	}{
		{"root architect", claim.RoleArchitect, true, []string{"architect-root.md"}, []string{"architect-root.md", "architect-common.md"}},
		{"sub-architect", claim.RoleArchitect, false, []string{"architect.md"}, []string{"architect.md", "architect-common.md"}},
		{"planner", claim.RolePlanner, false, []string{"core/common.md", "core/planner.md", "mechanics/headless.md", "planner.md"}, []string{"planner.md", "worker-common.md"}},
		{"implementer", claim.RoleImplementer, false, []string{"core/common.md", "core/implementer.md", "mechanics/headless.md", "implementer.md"}, []string{"implementer.md", "worker-common.md"}},
		{"tester", claim.RoleTester, false, []string{"core/common.md", "core/tester.md", "mechanics/headless.md", "tester.md"}, []string{"tester.md", "worker-common.md"}},
		{"reviewer", claim.RoleReviewer, false, []string{"core/common.md", "core/reviewer.md", "mechanics/headless.md", "reviewer.md"}, []string{"reviewer.md", "worker-common.md"}},
		{"merger", claim.RoleMerger, false, []string{"mechanics/headless.md", "merger.md"}, []string{"merger.md", "worker-common.md"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts, err := composer.Compose(tc.role, tc.isRoot)
			if err != nil {
				t.Fatalf("Compose: %v", err)
			}
			want := make([]string, 0, len(tc.shared)+len(tc.goParts))
			for _, part := range tc.shared {
				want = append(want, filepath.Join(stateDir, "prompts", "shared", part))
			}
			for _, part := range tc.goParts {
				want = append(want, filepath.Join(stateDir, "prompts", "go", part))
			}
			if !reflect.DeepEqual(parts.RolePromptPaths, want) {
				t.Fatalf("RolePromptPaths = %q, want %q", parts.RolePromptPaths, want)
			}
			// A pane reads each shared part from the snapshot by path, so the snapshot holds the
			// embedded part byte for byte.
			for _, part := range tc.shared {
				got, err := os.ReadFile(filepath.Join(stateDir, "prompts", "shared", part))
				if err != nil {
					t.Fatalf("read the snapshot's %s: %v", part, err)
				}
				if string(got) != rolePart(t, part) {
					t.Errorf("the snapshot's %s is not the embedded part", part)
				}
			}
			// Every launch joins the parts byte for byte (runtime.ComposePrompt), so the role's Go
			// daemon part and the shared one must meet at one blank line, as the paragraphs within a
			// part do.
			var text strings.Builder
			for i, path := range parts.RolePromptPaths {
				body, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("read part: %v", err)
				}
				if joined := text.String(); i > len(tc.shared) {
					gap := newlinesWhereTheyMeet(joined, string(body))
					if gap != 2 {
						t.Errorf("Go daemon parts %q join %s with %d newlines, want one blank line", tc.goParts, path, gap)
					}
				}
				text.Write(body)
			}
		})
	}
}

// readJoined is the bytes of each of paths, read in order and joined, as the tmux runtime appends
// a composition's parts (Parts.RolePromptPaths). A read that fails ends the test (t.Fatalf),
// naming the path.
func readJoined(t *testing.T, paths ...string) string {
	t.Helper()
	var text strings.Builder
	for _, path := range paths {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		text.Write(body)
	}
	return text.String()
}

// newlinesWhereTheyMeet is the number of newlines between the text of before and the text of
// after when after is appended to before: the newlines that end before and those that start after.
func newlinesWhereTheyMeet(before, after string) int {
	return len(before) - len(strings.TrimRight(before, "\n")) + len(after) - len(strings.TrimLeft(after, "\n"))
}

// The prompt of the sub-owner of a task, for each role of subOwnerRoles, is the shared parts of the
// role its task names, then the owners' part every architect composes (go/architect-common.md),
// then the sub-owner's own (go/sub-owner.md), in that order. The shared parts are those Compose
// gives the role, the sub-architect's for architect, and the table names them for each role of
// subOwnerRoles and for no other. It joins neither the role's own part of this daemon
// (go/architect.md, go/architect-root.md, go/<role>.md) nor the phase workers' (go/worker-common.md),
// and its two daemon parts meet at one blank line, as Compose's do. Any other role has no such
// prompt, and the error names it: a role nobody defines, acceptance, which has no prompt in this
// release, the merger and the controller. This reads the paths ComposeSubOwner answers and the
// newlines where two parts meet, never the words of a part.
func TestASubOwnersPromptIsAnOwnersPart(t *testing.T) {
	stateDir := t.TempDir()
	composer, err := New(stateDir)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	shared := func(part string) string { return filepath.Join(stateDir, "prompts", "shared", part) }
	daemon := func(part string) string { return filepath.Join(stateDir, "prompts", "go", part) }
	sharedOf := map[claim.Role][]string{
		claim.RoleArchitect:   {"architect.md"},
		claim.RolePlanner:     {"core/common.md", "core/planner.md", "mechanics/headless.md", "planner.md"},
		claim.RoleImplementer: {"core/common.md", "core/implementer.md", "mechanics/headless.md", "implementer.md"},
		claim.RoleTester:      {"core/common.md", "core/tester.md", "mechanics/headless.md", "tester.md"},
		claim.RoleReviewer:    {"core/common.md", "core/reviewer.md", "mechanics/headless.md", "reviewer.md"},
	}
	for role := range sharedOf {
		if !slices.Contains(subOwnerRoles, role) {
			t.Errorf("the table names the shared parts of %q, which subOwnerRoles does not name", role)
		}
	}
	for _, role := range subOwnerRoles {
		t.Run(string(role), func(t *testing.T) {
			roleShared, named := sharedOf[role]
			if !named {
				t.Fatalf("the table names no shared parts of %q, which subOwnerRoles names", role)
			}
			parts, err := composer.ComposeSubOwner(role)
			if err != nil {
				t.Fatalf("ComposeSubOwner(%q): %v", role, err)
			}
			got := parts.RolePromptPaths
			want := make([]string, 0, len(roleShared)+2)
			for _, part := range roleShared {
				want = append(want, shared(part))
			}
			want = append(want, daemon("architect-common.md"), daemon("sub-owner.md"))
			if !slices.Equal(got, want) {
				t.Errorf("ComposeSubOwner(%q) = %q, want the role's shared parts, then go/architect-common.md, then go/sub-owner.md: %q", role, got, want)
			}
			own, err := composer.Compose(role, false)
			if err != nil {
				t.Fatalf("Compose(%q, child): %v", role, err)
			}
			if composed := own.RolePromptPaths[:min(len(roleShared), len(own.RolePromptPaths))]; !slices.Equal(composed, want[:len(roleShared)]) {
				t.Errorf("Compose(%q, child) gives the shared parts %q, and the sub-owner's table %q", role, composed, want[:len(roleShared)])
			}
		})
	}
	if gap := newlinesWhereTheyMeet(readJoined(t, daemon("architect-common.md")), readJoined(t, daemon("sub-owner.md"))); gap != 2 {
		t.Errorf("go/architect-common.md meets go/sub-owner.md with %d newlines, want one blank line", gap)
	}
	for _, role := range []string{"no-such-role", "acceptance", "merger", "controller"} {
		t.Run("refuses "+role, func(t *testing.T) {
			if parts, err := composer.ComposeSubOwner(claim.Role(role)); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%q", role)) {
				t.Errorf("ComposeSubOwner(%q) = %q, %v; want an error that names the role", role, parts.RolePromptPaths, err)
			}
		})
	}
}

// A state directory outlives the daemon binary that wrote its prompt snapshot, so a boot of a newer
// daemon finds the older daemon's words there. A part whose content is not the running binary's is
// rewritten, shared or the daemon's own: a prompt that contradicts the daemon's own behaviour (who
// posts the merge) is the defect, and nothing treats these files as the operator's to edit (the
// operator's texts are `instructions` and `plan_guidance`). A part already holding the running
// binary's content is left as it is, so an ordinary restart writes nothing.
func TestNewRewritesAPartTheRunningDaemonDidNotWrite(t *testing.T) {
	stateDir := t.TempDir()
	if _, err := New(stateDir); err != nil {
		t.Fatalf("first New: %v", err)
	}
	snapshot := func(name string) string { return filepath.Join(stateDir, "prompts", name) }
	embedded := map[string]string{
		"go/merger.md":          "go/merger.md",
		"go/tester.md":          "go/tester.md",
		"shared/merger.md":      "roles/merger.md",
		"shared/core/tester.md": "roles/core/tester.md",
	}
	stale := []string{"go/merger.md", "shared/merger.md"}
	current := []string{"go/tester.md", "shared/core/tester.md"}
	for _, name := range stale {
		if err := os.WriteFile(snapshot(name), []byte("an older daemon's "+name+"\n"), 0o600); err != nil {
			t.Fatalf("write the older part: %v", err)
		}
	}
	written := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, name := range current {
		if err := os.Chtimes(snapshot(name), written, written); err != nil {
			t.Fatalf("date the current part: %v", err)
		}
	}
	if _, err := New(stateDir); err != nil {
		t.Fatalf("second New: %v", err)
	}
	for name, source := range embedded {
		parts := goParts
		if strings.HasPrefix(source, "roles/") {
			parts = roleParts
		}
		want, err := parts.ReadFile(source)
		if err != nil {
			t.Fatalf("read embedded %s: %v", source, err)
		}
		got, err := os.ReadFile(snapshot(name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if string(got) != string(want) {
			t.Errorf("%s after the second New = %q, want the running daemon's part", name, got)
		}
	}
	for _, name := range current {
		if info, err := os.Stat(snapshot(name)); err != nil || !info.ModTime().Equal(written) {
			t.Errorf("%s, already holding the running daemon's content, was written again: %v", name, err)
		}
	}
}
