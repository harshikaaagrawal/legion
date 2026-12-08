package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/notify"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/prompts"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/tmux"
	"github.com/sjawhar/legion/daemon/internal/runtime/workerbin"
	"github.com/sjawhar/legion/daemon/internal/supervise"

	"github.com/sjawhar/envoy/listenerwire"
)

// TestRigLaunch is the label's own code for the skill-scenario rig's launches
// (packages/pi-legion/scripts/skill-scenarios/label-texts.sh launch): the system prompt, the pane's
// environment and the gh files of one claim's launch, each made as this label's daemon and its
// tmux runtime make them, and the publish of each notice of the request to the run's Envoy
// listener, as the outbox's notice executor publishes it. With RIG_TEXTS_REQUEST and
// RIG_TEXTS_ANSWER it reads the launch request (scored-runs-contracts.ts, LaunchRequest) and
// writes the launch answer; with neither it runs its own cases. It reads those two variables and
// sets none, so it runs beside the package's other tests.
func TestRigLaunch(t *testing.T) {
	t.Parallel()
	request, answer := os.Getenv("RIG_TEXTS_REQUEST"), os.Getenv("RIG_TEXTS_ANSWER")
	if (request == "") != (answer == "") {
		t.Fatalf("RIG_TEXTS_REQUEST is %q and RIG_TEXTS_ANSWER is %q: give both or neither", request, answer)
	}
	if request != "" {
		data, err := os.ReadFile(request)
		if err != nil {
			t.Fatal(err)
		}
		req, err := decodeRigLaunchRequest(data)
		if err != nil {
			t.Fatalf("the launch request %s: %v", request, err)
		}
		encoded, err := json.MarshalIndent(rigLaunch(t, req), "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(answer, append(encoded, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}

	// An owner's launch, with a planted line in the deployment's instructions and one notice:
	// the prompt file holds the planted line once, and the listener is asked once to keep the
	// notice for the architect's role topic, opting out of the hand-off as the daemon's own
	// publishes do.
	t.Run("an owner's launch", func(t *testing.T) {
		t.Parallel()
		listener := newLaunchListener(t)
		req := rigOwnLaunch(t, listener.URL)
		got := rigLaunch(t, req)

		prompt, err := os.ReadFile(got.SystemPromptFile)
		if err != nil {
			t.Fatal(err)
		}
		if held := strings.Count(string(prompt), rigPlantedInstructions); held != 1 {
			t.Errorf("the prompt file %s holds the planted instructions %d times, want once", got.SystemPromptFile, held)
		}
		token, err := claim.NewToken("rig", req.Claim.Issue, claim.RoleArchitect)
		if err != nil {
			t.Fatal(err)
		}
		topic := notify.RoleTopicPrefix + string(token)
		if publishes := listener.publishes(); len(publishes) != 1 || publishes[0].Topic != topic || !publishes[0].Keep || !publishes[0].OptedOut || publishes[0].Bearer != "Bearer rig-envoy-token" {
			t.Errorf("the listener received %+v, want one publish on %s, kept, opted out of the hand-off, with the run's Envoy bearer", publishes, topic)
		}
		if len(got.Published) != 1 || got.Published[0].Topic != topic || got.Published[0].Key != record.OutboxKey(req.Notices[0].Row) {
			t.Errorf("the answer's publishes = %+v, want one on %s under row %d's key", got.Published, topic, req.Notices[0].Row)
		}
		if got.Env["LEGION_PROJECT"] != "rig" || got.Env["LEGION_ROLE"] != string(claim.RoleArchitect) || got.Env["LEGION_BOOT_TOKEN_FILE"] != req.BootTokenFile {
			t.Errorf("the pane's environment = %v, want the claim's project, role and the rig's boot token file", got.Env)
		}
	})

	t.Run("a controller's launch", func(t *testing.T) {
		t.Parallel()
		listener := newLaunchListener(t)
		req := rigOwnLaunch(t, listener.URL)
		controllerNotice := rigTick(t)
		req.Claim = rigLaunchClaim{Role: string(claim.RoleController)}
		req.Notices = []rigLaunchNotice{controllerNotice}
		encoded, err := json.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}
		req, err = decodeRigLaunchRequest(encoded)
		if err != nil {
			t.Fatalf("decode controller request: %v", err)
		}
		got := rigLaunch(t, req)

		prompt, err := os.ReadFile(got.SystemPromptFile)
		if err != nil {
			t.Fatal(err)
		}
		part, err := os.ReadFile(filepath.Join(req.StateDir, "prompts", "shared", "controller-root.md"))
		if err != nil {
			t.Fatal(err)
		}
		controllerHeading, _, _ := strings.Cut(string(part), "\n")
		for _, line := range []string{controllerHeading, rigPlantedInstructions} {
			if held := strings.Count(string(prompt), line); held != 1 {
				t.Errorf("the prompt file %s holds %q %d times, want once", got.SystemPromptFile, line, held)
			}
		}
		for name, want := range map[string]string{
			"LEGION_CONTROLLER": "1", "LEGION_ROLE": "controller", "LEGION_SLACK_CHANNELS": "",
			"LEGION_PROJECT": "rig", "LEGION_BOOT_TOKEN_FILE": req.BootTokenFile,
		} {
			if value, present := got.Env[name]; !present || value != want {
				t.Errorf("the pane's %s = %q (present: %t), want %q", name, value, present, want)
			}
		}
		for _, name := range []string{"LEGION_ISSUE", "LEGION_TREE"} {
			if value, present := got.Env[name]; present {
				t.Errorf("the pane has %s=%q, want no %s in a controller's pane", name, value, name)
			}
		}
		want := rigLaunchPublish{Topic: "notifications.role.legion-rig-controller", Message: "tick on RIG", Key: record.OutboxKey(controllerNotice.Row)}
		if !slices.Equal(got.Published, []rigLaunchPublish{want}) {
			t.Errorf("the answer's publishes = %+v, want %+v", got.Published, want)
		}
		publishes := listener.publishes()
		if len(publishes) != 1 || publishes[0].Topic != want.Topic || !publishes[0].Keep ||
			!publishes[0].OptedOut || publishes[0].Bearer != "Bearer rig-envoy-token" ||
			publishes[0].Message != want.Message || publishes[0].Key != want.Key {
			t.Fatalf("the listener received %+v, want %+v, kept, opted out of the hand-off, with the run's Envoy bearer", publishes, want)
		}
		var tick record.Notice
		if err := json.Unmarshal([]byte(publishes[0].Payload), &tick); err != nil || tick.Kind != record.TickNotice {
			t.Errorf("the listener's payload = %q, want the tick notice: %v", publishes[0].Payload, err)
		}
	})

	t.Run("a controller's launch refuses a tree's notice and a tree's launch a controller notice", func(t *testing.T) {
		t.Parallel()
		tree := rigOwnLaunch(t, "http://127.0.0.1:1")
		controller := tree
		controller.Claim = rigLaunchClaim{Role: string(claim.RoleController)}
		controller.Notices = []rigLaunchNotice{rigTick(t)}
		encode := func(t *testing.T, req rigLaunchRequest) []byte {
			t.Helper()
			data, err := json.Marshal(req)
			if err != nil {
				t.Fatal(err)
			}
			return data
		}
		for _, tc := range []struct {
			name   string
			claim  rigLaunchClaim
			notice rigLaunchNotice
			want   string
		}{
			{"tree with tick", tree.Claim, controller.Notices[0], "tick"},
			{"controller with catch-up", controller.Claim, tree.Notices[0], "catch-up"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				req := tree
				req.Claim = tc.claim
				req.Notices = []rigLaunchNotice{tc.notice}
				if _, err := decodeRigLaunchRequest(encode(t, req)); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("the launch request is answered %v, want a refusal naming %s", err, tc.want)
				}
			})
		}
		for _, field := range []string{"tree", "issue"} {
			t.Run("controller with "+field, func(t *testing.T) {
				data := bytes.Replace(encode(t, controller), []byte(`"role":"controller"`),
					[]byte(`"role":"controller","`+field+`":""`), 1)
				if _, err := decodeRigLaunchRequest(data); err == nil || !strings.Contains(err.Error(), field) {
					t.Errorf("the controller request is answered %v, want a refusal naming %s", err, field)
				}
			})
		}
	})

	// An owner's launch whose request names planGuidanceFile carries the deployment's plan guidance
	// as this label's daemon gives it, so that the owner walk's guided forms (A, C and D) launch
	// with it: the request is read, and its prompt file holds the copy's header, naming the
	// request's project, and the planted guidance once each. The same request without the field is
	// read too, and its prompt file holds neither, though the guided launch left the copy in the
	// state directory they share.
	t.Run("an owner's launch with planGuidanceFile holds the guidance", func(t *testing.T) {
		t.Parallel()
		guidance := filepath.Join(t.TempDir(), "guidance.md")
		if err := os.WriteFile(guidance, []byte(rigPlantedGuidance+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		unguided := rigOwnLaunch(t, newLaunchListener(t).URL)
		guided := unguided
		guided.PlanGuidanceFile = rigGuidanceFile(guidance)
		header := "# Plan guidance of this deployment ("
		for _, launch := range []struct {
			name string
			req  rigLaunchRequest
			want int
		}{{"with planGuidanceFile", guided, 1}, {"without it", unguided, 0}} {
			encoded, err := json.Marshal(launch.req)
			if err != nil {
				t.Fatal(err)
			}
			req, err := decodeRigLaunchRequest(encoded)
			if err != nil {
				t.Fatalf("the request %s is refused: %v", launch.name, err)
			}
			prompt, err := os.ReadFile(rigLaunch(t, req).SystemPromptFile)
			if err != nil {
				t.Fatal(err)
			}
			for _, phrase := range []string{header, header + req.Project + ")", rigPlantedGuidance} {
				if held := strings.Count(string(prompt), phrase); held != launch.want {
					t.Errorf("the prompt file of the request %s holds %q %d times, want %d", launch.name, phrase, held, launch.want)
				}
			}
		}
	})

	// A planGuidanceFile that is no absolute path, an empty one and null among them, is refused,
	// naming the field, as the rig's contract (absolutePath.optional()) refuses it.
	t.Run("a planGuidanceFile that is no absolute path is refused, naming it", func(t *testing.T) {
		t.Parallel()
		encoded, err := json.Marshal(rigOwnLaunch(t, "http://127.0.0.1:1"))
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range []string{`"rig/guidance.md"`, `""`, `null`} {
			request := fmt.Appendf(nil, `%s,"planGuidanceFile":%s}`, bytes.TrimSuffix(encoded, []byte("}")), value)
			if _, err := decodeRigLaunchRequest(request); err == nil || !strings.Contains(err.Error(), "planGuidanceFile") {
				t.Errorf("the request whose planGuidanceFile is %s is answered %v, want a refusal naming planGuidanceFile", value, err)
			}
		}
	})
}

// rigPlantedInstructions is the planted line of the own case's deployment instructions.
const rigPlantedInstructions = "rig-planted-instructions-5d1e: a line of this deployment's own instructions."

// rigPlantedGuidance is the planted line of the guided case's plan guidance.
const rigPlantedGuidance = "rig-planted-guidance-8c2b: a line of this deployment's own plan guidance."

// rigOwnLaunch is the own case's launch request: the root architect of RIG-1, whose listener is
// envoyURL, with one catch-up notice, every file under a directory of the test's own.
func rigOwnLaunch(t *testing.T, envoyURL string) rigLaunchRequest {
	t.Helper()
	dir := t.TempDir()
	file := func(name, text string, mode os.FileMode) string {
		path := filepath.Join(dir, name)
		if err := execfile.Write(path, []byte(text), mode); err != nil {
			t.Fatal(err)
		}
		return path
	}
	payload, err := json.Marshal(record.Notice{Kind: "catch-up", CatchUp: &record.CatchUp{Generation: 1, Launch: 1, Gates: []record.CatchUpGate{},
		Issues: []record.CatchUpIssue{{Key: "RIG-1", Title: "The rig's root", Phase: phase.Admitted, Status: "in_progress"}}}})
	if err != nil {
		t.Fatal(err)
	}
	return rigLaunchRequest{
		Project: "RIG", StateDir: filepath.Join(dir, "state"), Workspace: filepath.Join(dir, "workspace"),
		DaemonURL: "http://127.0.0.1:1", EnvoyURL: envoyURL, EnvoyTokenFile: file("envoy-token", "rig-envoy-token\n", 0o600),
		NatsURLs: []string{"nats://127.0.0.1:4222"}, BootTokenFile: file("boot-token", "rig-boot-token", 0o600),
		GHToken: "rig-gh-token", GHPath: file("gh", "#!/bin/sh\nexit 0\n", 0o755), Path: "/usr/bin:/bin",
		Claim:      rigLaunchClaim{Tree: "RIG-1", Issue: "RIG-1", Role: string(claim.RoleArchitect)},
		Repository: "rig-owner/rig-repo", DefaultBranch: "trunk",
		InstructionsFile: file("instructions.md", rigPlantedInstructions+"\n", 0o600),
		Notices:          []rigLaunchNotice{{Issue: "RIG-1", Kind: "catch-up", Row: 17, Payload: payload}},
	}
}

func rigTick(t *testing.T) rigLaunchNotice {
	t.Helper()
	payload, err := json.Marshal(record.ControllerNotice{Kind: record.TickNotice})
	if err != nil {
		t.Fatal(err)
	}
	return rigLaunchNotice{Issue: "RIG", Kind: string(record.TickNotice), Row: 18, Payload: payload}
}

// rigLaunchRequest is texts/launch-request.json (LaunchRequest in
// packages/pi-legion/scripts/skill-scenarios/scored-runs-contracts.ts).
type rigLaunchRequest struct {
	Project          string            `json:"project"`
	StateDir         string            `json:"stateDir"`
	Workspace        string            `json:"workspace"`
	DaemonURL        string            `json:"daemonUrl"`
	EnvoyURL         string            `json:"envoyUrl"`
	EnvoyTokenFile   string            `json:"envoyTokenFile"`
	NatsURLs         []string          `json:"natsUrls"`
	BootTokenFile    string            `json:"bootTokenFile"`
	GHToken          string            `json:"ghToken"`
	GHPath           string            `json:"ghPath"`
	Path             string            `json:"path"`
	Claim            rigLaunchClaim    `json:"claim"`
	Repository       string            `json:"repository"`
	DefaultBranch    string            `json:"defaultBranch"`
	InstructionsFile string            `json:"instructionsFile"`
	Notices          []rigLaunchNotice `json:"notices"`
	PlanGuidanceFile rigGuidanceFile   `json:"planGuidanceFile,omitempty"`
}

// rigGuidanceFile is a launch request's planGuidanceFile as the rig's contract holds it
// (absolutePath.optional()): "" when the request names none, else an absolute path. Its decode
// refuses any other value naming the field, an empty string and null among them, so no request
// decodeRigLaunchRequest answers holds one.
type rigGuidanceFile string

func (f *rigGuidanceFile) UnmarshalJSON(data []byte) error {
	var path *string
	if err := json.Unmarshal(data, &path); err != nil || path == nil || !filepath.IsAbs(*path) {
		return fmt.Errorf("planGuidanceFile is %s, want an absolute path", data)
	}
	*f = rigGuidanceFile(*path)
	return nil
}

type rigLaunchClaim struct {
	Tree  string `json:"tree,omitempty"`
	Issue string `json:"issue,omitempty"`
	Role  string `json:"role"`
}

func (c *rigLaunchClaim) UnmarshalJSON(data []byte) error {
	// A controller names neither field, not even as an empty string or null.
	var wire struct {
		Tree  json.RawMessage `json:"tree"`
		Issue json.RawMessage `json:"issue"`
		Role  string          `json:"role"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return err
	}
	c.Role = wire.Role
	if claim.Role(c.Role) == claim.RoleController {
		if wire.Tree != nil {
			return errors.New("a controller claim must not name a tree")
		}
		if wire.Issue != nil {
			return errors.New("a controller claim must not name an issue")
		}
		return nil
	}
	if wire.Tree != nil {
		if err := json.Unmarshal(wire.Tree, &c.Tree); err != nil {
			return fmt.Errorf("claim.tree: %w", err)
		}
	}
	if wire.Issue != nil {
		if err := json.Unmarshal(wire.Issue, &c.Issue); err != nil {
			return fmt.Errorf("claim.issue: %w", err)
		}
	}
	return nil
}

type rigLaunchNotice struct {
	Issue   string          `json:"issue"`
	Kind    string          `json:"kind"`
	Row     int64           `json:"row"`
	Payload json.RawMessage `json:"payload"`
}

// rigLaunchAnswer is texts/launch-answer.json (LaunchAnswer).
type rigLaunchAnswer struct {
	SystemPromptFile string             `json:"systemPromptFile"`
	Env              map[string]string  `json:"env"`
	Published        []rigLaunchPublish `json:"published"`
}

type rigLaunchPublish struct {
	Topic   string `json:"topic"`
	Message string `json:"message"`
	Key     string `json:"key"`
}

// decodeRigLaunchRequest reads a launch request, refusing a field this test does not handle by its
// name, and a path the test binary would read from its own package directory: each path field's,
// and planGuidanceFile's when the request names one (rigGuidanceFile).
func decodeRigLaunchRequest(data []byte) (rigLaunchRequest, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var req rigLaunchRequest
	if err := decoder.Decode(&req); err != nil {
		return rigLaunchRequest{}, err
	}
	if decoder.More() {
		return rigLaunchRequest{}, errors.New("the request holds more than one JSON value")
	}
	for name, path := range map[string]string{"stateDir": req.StateDir, "workspace": req.Workspace, "envoyTokenFile": req.EnvoyTokenFile,
		"bootTokenFile": req.BootTokenFile, "ghPath": req.GHPath, "instructionsFile": req.InstructionsFile} {
		if !filepath.IsAbs(path) {
			return rigLaunchRequest{}, fmt.Errorf("%s is %q, want an absolute path", name, path)
		}
	}
	role := claim.Role(req.Claim.Role)
	for _, queued := range req.Notices {
		controller, architect := rigNoticeAudience(record.NoticeKind(queued.Kind))
		if (role == claim.RoleController && !controller) || (role != claim.RoleController && !architect) {
			return rigLaunchRequest{}, fmt.Errorf("notice row %d: %s is not a notice for the %s", queued.Row, queued.Kind, role)
		}
	}
	return req, nil
}

// The kinds outbox.controllerNotice sends, including those that can also go to an architect.
// The controller row codec also accepts tree-only kinds, so decoding the row cannot check its
// audience. The architect row codec still validates the rest of the tree's kinds.
func rigNoticeAudience(kind record.NoticeKind) (controller, architect bool) {
	switch kind {
	case record.TriageNotice, record.SlotFreeNotice, record.TodoNotice, record.TickNotice,
		record.ParkedDecisionNotice, record.UpdateStalledNotice, record.TreeStalledNotice,
		record.ArchitectStalledNotice, record.MemoryGuardKillNotice, record.ProjectPausedNotice,
		record.ProjectResumedNotice, record.IntakeGaveUpNotice:
		return true, false
	case "held", "worker-died", "worker-stalled", "session-store-fault",
		record.WorkspaceKeptNotice, record.WorkspaceTakenNotice, record.ProviderErrorsNotice,
		record.ClaimWriteRefusedNotice:
		return true, true
	default:
		return false, true
	}
}

// rigLaunch makes req's launch as this label makes a launch of its claim:
//
//   - the spawn spec from a specs built as boot builds it, of the request's project, state
//     directory, deployment instructions, repository and default branch, the design-gate steps of
//     a deployment that leaves `gates.design` unset, the run's Envoy bearer as the launch secret,
//     and the repository's owner as the one owner the role's App reaches; it has no owner reader,
//     so the claim is addressed to its tree's architect;
//   - when the request names planGuidanceFile, the deployment's plan guidance as boot gives it:
//     the file read (config.Config.ReadPlanGuidance), its copy written under the state directory
//     headed with the request's project (config.WritePlanGuidance), and that copy as the specs'
//     plan guidance, which SpawnSpec gives an owner's launch alone (OwnsPlan);
//   - the system prompt composed and written as the tmux runtime writes it (runtime.ComposePrompt,
//     runtime.WriteSystemPrompt);
//   - the claim's gh files (ghconfig.WriteBundle, under runtime.GHConfigDir), its launch secret's
//     file, and the pane's variables (tmux.PaneVariables), with the rig's boot token file and the
//     PATH workerbin.Path makes;
//   - each notice published to the claim's role topic as its outbox executor publishes it, using
//     the row's role-specific payload and key. The rig asks the listener to keep the notice
//     because the launch comes after the publish.
func rigLaunch(t *testing.T, req rigLaunchRequest) rigLaunchAnswer {
	t.Helper()
	ctx := context.Background()
	project, err := claim.ProjectToken(req.Project)
	if err != nil {
		t.Fatal(err)
	}
	role := claim.Role(req.Claim.Role)
	var token claim.Token
	if role == claim.RoleController {
		token = claim.ControllerToken(project)
	} else {
		token, err = claim.NewToken(project, req.Claim.Issue, role)
		if err != nil {
			t.Fatal(err)
		}
	}
	repo, err := ghrepo.Parse("the launch request's repository", req.Repository)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(req.GHPath); err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("ghPath %s is no executable file: %v", req.GHPath, err)
	}
	if err := os.MkdirAll(req.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	composer, err := prompts.New(req.StateDir)
	if err != nil {
		t.Fatalf("compose the label's prompts: %v", err)
	}
	envoyToken, err := config.ReadSecretPointer("envoyTokenFile", req.EnvoyTokenFile)
	if err != nil {
		t.Fatal(err)
	}
	guidance := ""
	if req.PlanGuidanceFile != "" {
		contents, err := config.Config{PlanGuidancePath: string(req.PlanGuidanceFile)}.ReadPlanGuidance()
		if err != nil {
			t.Fatal(err)
		}
		if err := config.WritePlanGuidance(contents, req.StateDir, req.Project); err != nil {
			t.Fatal(err)
		}
		guidance = config.PlanGuidanceCopy(req.StateDir)
	}
	owner := strings.ToLower(repo.Owner())
	s := specs{
		stateDir: req.StateDir, project: project, prompts: composer, instructions: req.InstructionsFile,
		planGuidance: guidance,
		designSteps:  config.Gates{}.Steps(), secrets: map[string]string{"ENVOY_TOKEN": envoyToken},
		repository: func(context.Context, string) (launchRepository, error) {
			return launchRepository{Repo: repo, DefaultBranch: req.DefaultBranch}, nil
		},
		appOwners: func(claim.Role) []string { return []string{owner} },
	}
	c := supervise.Claim{Token: token, Project: project, Tree: req.Claim.Tree, Issue: req.Claim.Issue, Role: role, Generation: 1}
	spec, err := s.SpawnSpec(ctx, c)
	if err != nil {
		t.Fatalf("the spawn spec of %s: %v", token, err)
	}
	spec.Claim, spec.Project, spec.Tree, spec.Issue, spec.Role, spec.Generation = c.Token, c.Project, c.Tree, c.Issue, c.Role, c.Generation

	text, err := runtime.ComposePrompt(spec.Prompt)
	if err != nil {
		t.Fatal(err)
	}
	promptFile, err := runtime.WriteSystemPrompt(req.StateDir, string(token), text)
	if err != nil {
		t.Fatal(err)
	}
	files := []runtime.SecretFile{{Variable: "LEGION_BOOT_TOKEN", Path: req.BootTokenFile}}
	names := make([]string, 0, len(spec.Secrets))
	for name := range spec.Secrets {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		files = append(files, runtime.SecretFile{Variable: name, Value: spec.Secrets[name],
			Path: filepath.Join(runtime.SecretsDir(req.StateDir), string(token)+"-"+strings.ToLower(name))})
	}
	if err := runtime.WriteSecretFiles(req.StateDir, files[1:]); err != nil {
		t.Fatal(err)
	}
	ghRoot := runtime.GHConfigDir(req.StateDir, token)
	bundle := ghconfig.Bundle{Default: owner, Dirs: map[string]ghconfig.Rendered{owner: ghconfig.Render(req.GHToken, "", time.Time{})}}
	if _, err := ghconfig.WriteBundle(ghRoot, bundle); err != nil {
		t.Fatalf("write the claim's gh files: %v", err)
	}
	variables, err := tmux.PaneVariables(spec, tmux.PaneInputs{StateDir: req.StateDir, Workspace: req.Workspace, DaemonURL: req.DaemonURL,
		EnvoyURL: req.EnvoyURL, NATSURLs: req.NatsURLs, GHOwnersDir: ghRoot, GHDefault: owner, GH: req.GHPath}, files)
	if err != nil {
		t.Fatal(err)
	}
	answer := rigLaunchAnswer{SystemPromptFile: promptFile, Env: map[string]string{"PATH": workerbin.Path(req.Path, req.StateDir)},
		Published: []rigLaunchPublish{}}
	for _, variable := range variables {
		name, value, _ := strings.Cut(variable, "=")
		answer.Env[name] = value
	}

	if len(req.Notices) > 0 && role != claim.RoleArchitect && role != claim.RoleController {
		t.Fatalf("the launch request gives %d notices to the %s: a notice reaches an architect or controller", len(req.Notices), role)
	}
	outboxKind := record.OutboxKindNotice
	if role == claim.RoleController {
		outboxKind = record.OutboxKindControllerNotice
	}
	for _, queued := range req.Notices {
		decoded, err := record.DecodeOutboxPayload(record.OutboxRow{ID: queued.Row, Kind: outboxKind, Issue: queued.Issue, Payload: queued.Payload})
		if err != nil {
			t.Fatalf("notice row %d: %v", queued.Row, err)
		}
		var published record.Notice
		var key string
		switch notice := decoded.(type) {
		case record.Notice:
			published, key = notice.Published(queued.Row)
		case record.ControllerNotice:
			published, key = record.Notice(notice), record.OutboxKey(queued.Row)
		default:
			t.Fatalf("notice row %d holds an unexpected payload type %T", queued.Row, decoded)
		}
		if string(published.Kind) != queued.Kind {
			t.Fatalf("notice row %d holds %+v, want a notice of kind %s", queued.Row, decoded, queued.Kind)
		}
		topic, message := notify.RoleTopicPrefix+string(token), noticeSummary(published.Kind, queued.Issue)
		if err := rigPublishKept(ctx, req.EnvoyURL, envoyToken, topic, message, published, key); err != nil {
			t.Fatalf("publish notice row %d: %v", queued.Row, err)
		}
		answer.Published = append(answer.Published, rigLaunchPublish{Topic: topic, Message: message, Key: key})
	}
	return answer
}

// rigLaunchSession is the session the rig's launch publishes its notices as. The listener keeps a
// copy for a role nobody holds yet only for a publish that names its source session, since the
// dead letter of a copy that expires goes to that session alone (#5412,
// packages/envoy/listenerwire PublishRequest). The daemon's own kept role messages name none and
// wait for a holder instead (publishKeptToRole), which a rig whose notice must already be waiting
// when the owner's session starts cannot do: the owner is launched after this publish.
const rigLaunchSession = "rig-launch"

// rigPublishKept publishes one notice to a role's topic with keep and handoff: false, as
// notify.HTTPPublisher does, and with the rig's own source session (rigLaunchSession). 200 and 202
// are both taken: the first is a live holder's, the second the listener's keep for the holder to
// come.
func rigPublishKept(ctx context.Context, envoyURL, envoyToken, topic, message string, payload any, key string) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode the notice payload for %s: %w", topic, err)
	}
	text := string(encoded)
	keep := true
	body, err := json.Marshal(listenerwire.PublishRequest{
		MessageBody: listenerwire.MessageBody{Message: message, Payload: &text, DedupeKey: key, SourceSession: rigLaunchSession, Handoff: new(false)},
		Topic:       topic,
		Keep:        &keep,
	})
	if err != nil {
		return fmt.Errorf("encode the notice for %s: %w", topic, err)
	}
	route := strings.TrimRight(envoyURL, "/") + "/v1/messages/publish"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, route, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build the publish of %s: %w", topic, err)
	}
	request.Header.Set("Content-Type", "application/json")
	if envoyToken != "" {
		request.Header.Set("Authorization", "Bearer "+envoyToken)
	}
	// A transport of its own: httptest.Server.Close closes http.DefaultTransport's idle
	// connections, and the listeners of TestRigLaunch's parallel subtests close beside this
	// publish (docs/testing/a-request-on-httpdefaulttransport-beside-other-tests-servers.md).
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	answer, err := (&http.Client{Timeout: time.Minute, Transport: transport}).Do(request)
	if err != nil {
		return fmt.Errorf("publish %s: %w", topic, err)
	}
	defer answer.Body.Close()
	if answer.StatusCode != http.StatusOK && answer.StatusCode != http.StatusAccepted {
		said, _ := io.ReadAll(io.LimitReader(answer.Body, 2048))
		return fmt.Errorf("publish %s: listener returned %s: %s", topic, answer.Status, strings.TrimSpace(string(said)))
	}
	return nil
}

// launchListener stands in for an Envoy listener's publish route, keeping each message it is given.
type launchListener struct {
	*httptest.Server
	mu   sync.Mutex
	seen []launchListenerPublish
}

// launchListenerPublish is one publish a launchListener was given: its topic, whether it asked to
// be kept, whether its body carried "handoff": false (OptedOut), and its Authorization header.
type launchListenerPublish struct {
	Topic    string
	Keep     bool
	OptedOut bool
	Bearer   string
	Message  string
	Key      string
	Payload  string
}

func newLaunchListener(t *testing.T) *launchListener {
	t.Helper()
	l := &launchListener{}
	l.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body listenerwire.PublishRequest
		if r.Method != http.MethodPost || r.URL.Path != "/v1/messages/publish" || json.NewDecoder(r.Body).Decode(&body) != nil {
			http.Error(w, "not a publish", http.StatusBadRequest)
			return
		}
		var payload string
		if body.Payload != nil {
			payload = *body.Payload
		}
		l.mu.Lock()
		l.seen = append(l.seen, launchListenerPublish{Topic: body.Topic, Keep: body.Keep != nil && *body.Keep,
			OptedOut: body.Handoff != nil && !*body.Handoff, Bearer: r.Header.Get("Authorization"),
			Message: body.Message, Key: body.DedupeKey, Payload: payload})
		l.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(l.Close)
	return l
}

func (l *launchListener) publishes() []launchListenerPublish {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.seen)
}
