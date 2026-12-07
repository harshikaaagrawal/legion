package daemon

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/supervise"
	"github.com/sjawhar/legion/daemon/internal/testnkeys"
)

// checkerWords are the words of the checker's prompt file when its daemon boots.
const checkerWords = "You are the checker. Run the checks and report pass or fail."

// bootedChecker is the specs a daemon launches with (launchSpecs, as openSupervision builds them,
// on a runtime that provisions each claim's workspace itself and with no experiment) once boot has
// read its configuration and written its copies (prepare), for a deployment whose `roles` defines
// checker, of the type testing and the model checker-model, whose prompt file holds checkerWords;
// and the path of that prompt file.
func bootedChecker(t *testing.T) (specs, string) {
	t.Helper()
	promptFile := filepath.Join(t.TempDir(), "checker.md")
	writeInstructions(t, promptFile, checkerWords+"\n")
	cfg := kubernetesConfig(t, "https://127.0.0.1:1")
	cfg.EnvoyTokenFile = writeSecret(t, "envoy-token", "envoy-bearer")
	cfg.NatsNkeySeedFile = testnkeys.SeedFile(t, testnkeys.UserSeed(t))
	cfg.Roles = []config.Role{{Name: "checker", Type: "testing", PromptFile: promptFile, Model: "checker-model"}}
	p, err := prepare(cfg, quietLogger(), overrides{environ: []string{}})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	s := launchSpecs(cfg, &p, quietLogger(), false, nil, nil)
	return s, promptFile
}

// launchOf is s's spawn spec of role on issue, a child of the tree S1-1.
func launchOf(t *testing.T, s specs, issue string, role claim.Role) (runtime.SpawnSpec, error) {
	t.Helper()
	token, err := claim.NewToken(s.project, issue, role)
	if err != nil {
		t.Fatal(err)
	}
	return s.SpawnSpec(context.Background(), supervise.Claim{Token: token, Issue: issue, Tree: "S1-1", Role: role})
}

// A role the deployment defines launches with the daemon's copy of its prompt file between the
// headless mechanics and Legion's worker part (prompts.Composer.ComposeStep), its words in a
// paragraph of their own, and with the model its settings give it; one of Legion's roles names no
// model; a role the deployment does not define is refused, with no prompt and no panic. The test
// plants a marker in its own snapshot of go/worker-common.md, the part whose SEPARATE-POD line
// tells a phase worker of its own pod, and finds that marker in the checker's prompt as a live
// launch composes it (runtime.ComposePrompt): a planted string, so the test quotes no phrase of
// Legion's own text.
func TestADeploymentRoleLaunchesWithItsPromptAndModel(t *testing.T) {
	t.Parallel()
	s, _ := bootedChecker(t)
	const marker = "planted-worker-common-marker-4333-b7e1"
	part, err := os.OpenFile(s.prompts.Part("worker-common.md"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = part.WriteString("\n" + marker + "\n")
	if err := errors.Join(err, part.Close()); err != nil {
		t.Fatal(err)
	}

	spec, err := launchOf(t, s, "S1-2", "checker")
	if err != nil {
		t.Fatalf("the checker's spawn spec: %v", err)
	}
	if spec.Model != "checker-model" {
		t.Errorf("the checker's model = %q, want checker-model", spec.Model)
	}
	want := []string{
		filepath.Join(s.stateDir, "prompts", "shared", "mechanics", "headless.md"),
		config.RolePromptCopy(s.stateDir, "checker"),
		filepath.Join(s.stateDir, "prompts", "go", "worker-common.md"),
	}
	if !slices.Equal(spec.Prompt.RolePromptPaths, want) {
		t.Errorf("the checker's role prompt paths = %q, want %q", spec.Prompt.RolePromptPaths, want)
	}
	prompt, err := runtime.ComposePrompt(spec.Prompt)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(prompt, checkerWords) {
		t.Errorf("the checker's composed prompt lacks the text of its own prompt file:\n%s", prompt)
	}
	if !strings.Contains(prompt, "\n\n"+checkerWords) {
		t.Errorf("the checker's own prompt joins the paragraph before it, the last of mechanics/headless.md: want a blank line before %q:\n%s", checkerWords, prompt)
	}
	if !strings.Contains(prompt, marker) {
		t.Errorf("the checker's composed prompt lacks the marker planted in go/worker-common.md, the part that tells a phase worker of its own pod:\n%s", prompt)
	}

	tester, err := launchOf(t, s, "S1-3", claim.RoleTester)
	if err != nil {
		t.Fatalf("the tester's spawn spec: %v", err)
	}
	if tester.Model != "" {
		t.Errorf("the tester's model = %q, want none: Legion's roles run the profile's @default", tester.Model)
	}

	if _, err := launchOf(t, s, "S1-4", "ghost"); err == nil || !strings.Contains(err.Error(), `unsupported role "ghost"`) {
		t.Errorf("the ghost's spawn spec = %v, want the refusal %q", err, `unsupported role "ghost"`)
	}
}

// A launch of a role the deployment defines reads the daemon's copy of the role's prompt file,
// never the operator's path: the file renamed after boot launches the role with the words boot
// read, as a launch keeps the copy of an instructions file that no longer reads
// (instructionsCopies). A file at the path again is read before the next launch, which carries its
// words with no restart.
func TestARolesPromptFileRenamedAfterBootLaunchesWithTheWordsBootRead(t *testing.T) {
	t.Parallel()
	s, promptFile := bootedChecker(t)
	prompt := func(issue string) string {
		t.Helper()
		spec, err := launchOf(t, s, issue, "checker")
		if err != nil {
			t.Fatalf("the checker's spawn spec on %s: %v", issue, err)
		}
		composed, err := runtime.ComposePrompt(spec.Prompt)
		if err != nil {
			t.Fatalf("the checker's prompt on %s: %v", issue, err)
		}
		return composed
	}

	if err := os.Rename(promptFile, promptFile+".renamed"); err != nil {
		t.Fatal(err)
	}
	if got := prompt("S1-2"); !strings.Contains(got, checkerWords) {
		t.Errorf("the launch after the rename lacks the words boot read, %q:\n%s", checkerWords, got)
	}

	const edited = "You are the checker. Report each failing check by name."
	writeInstructions(t, promptFile, edited+"\n")
	if got := prompt("S1-3"); !strings.Contains(got, edited) || strings.Contains(got, checkerWords) {
		t.Errorf("the launch after a new file at the path, want it to hold %q and not %q:\n%s", edited, checkerWords, got)
	}
}
