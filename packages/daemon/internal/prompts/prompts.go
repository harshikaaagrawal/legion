// Package prompts composes the role instructions the daemon gives an OMP pane, from the role
// prompts it embeds.
package prompts

import (
	"bytes"
	"embed"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/promptrefs"
)

// roleParts are the shared role prompts: each role's own part, the phase workers' cores and the
// mechanics fragments (Compose), and the controller's prompt (ControllerPromptPaths).
//
//go:embed roles
var roleParts embed.FS

//go:embed go/*.md
var goParts embed.FS

// Parts is the ordered role-prompt files a launch concatenates before its addressing and
// deployment-instruction fragments (runtime.ComposePrompt). The whole text rides one file that one
// --append-system-prompt names, because OMP applies only the final occurrence of that flag.
type Parts struct {
	RolePromptPaths []string
}

// Composer keeps state-local copies of the shared role prompts and the daemon's additions.
type Composer struct {
	sharedDir string
	goDir     string
}

// eachPart calls visit with every file of an embedded prompt directory, by its path below that
// directory, in lexical order.
func eachPart(parts embed.FS, dir string, visit func(name string, body []byte) error) error {
	return fs.WalkDir(parts, dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := parts.ReadFile(path)
		if err != nil {
			return err
		}
		return visit(strings.TrimPrefix(path, dir+"/"), body)
	})
}

// RoleReferences are the task agents and skills the shared role prompts name, each file named
// `roles/<file>`: the daemon hands these prompts to every worker, so a gate or an image probe
// resolves what they name beside the plugin's own.
func RoleReferences() promptrefs.Names {
	names := promptrefs.New()
	if err := eachPart(roleParts, "roles", func(name string, body []byte) error {
		names.Text("roles/"+name, body)
		return nil
	}); err != nil {
		panic(fmt.Sprintf("prompts: read the embedded role prompts: %v", err))
	}
	return names
}

// New snapshots the embedded role prompts and the daemon's own parts below stateDir wherever the
// file there does not already hold them. The caller constructs it during daemon boot, and `legion
// controller start` for the controller's prompt. The files stay across restarts, since a resumed
// pane reads its prompt from the snapshot by path. The daemon owns these files; an operator's own
// texts are the deployment `instructions`, for every agent, and `plan_guidance`, for an owner alone.
// A file already holding the current content is left as it is, so an ordinary restart changes
// nothing, and one an older daemon wrote is rewritten.
func New(stateDir string) (*Composer, error) {
	sharedDir := filepath.Join(stateDir, "prompts", "shared")
	if err := eachPart(roleParts, "roles", func(name string, body []byte) error {
		return syncPrompt(filepath.Join(sharedDir, name), body, "shared role prompt")
	}); err != nil {
		return nil, err
	}
	goDir := filepath.Join(stateDir, "prompts", "go")
	if err := eachPart(goParts, "go", func(name string, body []byte) error {
		return syncPrompt(filepath.Join(goDir, name), body, "Go daemon prompt")
	}); err != nil {
		return nil, err
	}
	return &Composer{sharedDir: sharedDir, goDir: goDir}, nil
}

func syncPrompt(path string, body []byte, kind string) error {
	written, err := os.ReadFile(path)
	if err == nil && bytes.Equal(written, body) {
		return nil
	}
	if err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("inspect %s %s: %w", kind, path, err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create %s directory %s: %w", kind, filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		return fmt.Errorf("write %s %s: %w", kind, path, err)
	}
	return nil
}

// ControllerPromptPaths are the controller's prompt files, in order: its shared role part, then the
// daemon's part for how it was launched — headless in a pod or tmux pane the daemon supervises
// (`controller: daemon`), or in the operator's terminal by `legion controller start`.
func (c *Composer) ControllerPromptPaths(headless bool) ([]string, error) {
	if c == nil {
		return nil, fmt.Errorf("controller role prompt: nil composer")
	}
	launch := "controller-interactive.md"
	if headless {
		launch = "controller-headless.md"
	}
	return []string{filepath.Join(c.sharedDir, "controller-root.md"), filepath.Join(c.goDir, launch)}, nil
}

// Part is the daemon's prompt part name, as boot snapshotted it: what a backend's launch is told
// after its role's parts (runtime.BackendInfo.PromptPart).
func (c *Composer) Part(name string) string {
	return filepath.Join(c.goDir, name)
}

// composition is the parts Compose gives one role, each by its path below its directory: the
// shared role parts, then this daemon's parts, the role's own and then the part its kind shares.
// isRoot changes the architect's alone.
type composition struct {
	shared, daemon func(isRoot bool) []string
}

// compositions are the roles Compose takes, each with its composition. It is the one list of those
// roles: Compose reads a role's parts here and ComposedRoles lists its roles, so a role added here
// is composed and listed with no second edit.
var compositions = map[claim.Role]composition{
	claim.RoleArchitect: {
		shared: func(isRoot bool) []string { return []string{architectPart(isRoot)} },
		daemon: func(isRoot bool) []string { return []string{architectPart(isRoot), "architect-common.md"} },
	},
	claim.RolePlanner:     stepComposition(claim.RolePlanner),
	claim.RoleImplementer: stepComposition(claim.RoleImplementer),
	claim.RoleTester:      stepComposition(claim.RoleTester),
	claim.RoleReviewer:    stepComposition(claim.RoleReviewer),
	claim.RoleMerger: {
		shared: func(bool) []string { return []string{"mechanics/headless.md", "merger.md"} },
		daemon: func(bool) []string { return []string{"merger.md", "worker-common.md"} },
	},
}

// architectPart is the architect's own part, of the shared parts and of this daemon's alike: the
// root architect's at a tree's root, else the sub-architect's.
func architectPart(isRoot bool) string {
	if isRoot {
		return "architect-root.md"
	}
	return "architect.md"
}

const workerCommon = "worker-common.md"

// stepComposition is the composition of one of Legion's step roles: the phase workers' common
// core, the role's own core, the headless mechanics and the role's own shared part, then this
// daemon's part of the role and worker-common.md.
func stepComposition(role claim.Role) composition {
	name := string(role) + ".md"
	daemonParts := []string{name, workerCommon}
	return composition{
		shared: func(bool) []string {
			return []string{"core/common.md", filepath.Join("core", name), "mechanics/headless.md", name}
		},
		daemon: func(bool) []string { return daemonParts },
	}
}

// ComposedRoles are the roles Compose takes, in lexical order.
func ComposedRoles() []claim.Role {
	return slices.Sorted(maps.Keys(compositions))
}

// Compose returns the shared role parts followed by this daemon's parts: the role's own, then the
// text every owner (architect-common.md, which ComposeSubOwner joins for a sub-owner too) or every
// phase worker (worker-common.md) shares. An owner's composition is the compositions row of
// claim.RoleArchitect, the role claim.OwnsPlan names. The runtime appends addressing, an owner's
// plan guidance and the deployment instructions after these paths.
func (c *Composer) Compose(role claim.Role, isRoot bool) (Parts, error) {
	if c == nil {
		return Parts{}, fmt.Errorf("compose role prompt: nil composer")
	}
	composed, ok := compositions[role]
	if !ok {
		return Parts{}, fmt.Errorf("compose role prompt: unsupported role %q", role)
	}
	return c.parts(composed.shared(isRoot), composed.daemon(isRoot)), nil
}

// subOwnerRoles are the roles the `owner` of a task can name for its sub-owner, each a role of
// compositions: the one list of them, which ComposeSubOwner composes and its refusal names. A role
// added to compositions is no sub-owner's role until it is added here too.
var subOwnerRoles = []claim.Role{claim.RoleArchitect, claim.RolePlanner, claim.RoleImplementer, claim.RoleTester, claim.RoleReviewer}

// ComposeSubOwner returns the prompt parts of the sub-owner of a task whose `owner` names role:
// the shared parts Compose gives that role, the sub-architect's for architect, then the owners'
// part (architect-common.md), then the sub-owner's own (sub-owner.md). The role is one of
// subOwnerRoles, and any other role answers an error that names it and lists subOwnerRoles.
// Neither the role's own part of this daemon nor worker-common.md is joined: a sub-owner writes
// the parts of its task and works no step.
func (c *Composer) ComposeSubOwner(role claim.Role) (Parts, error) {
	if c == nil {
		return Parts{}, fmt.Errorf("compose sub-owner prompt: nil composer")
	}
	composed, composable := compositions[role]
	if !composable || !slices.Contains(subOwnerRoles, role) {
		names := make([]string, len(subOwnerRoles))
		for i, subOwner := range subOwnerRoles {
			names[i] = string(subOwner)
		}
		return Parts{}, fmt.Errorf("compose sub-owner prompt: role %q has no sub-owner's prompt; a sub-owner's role is %s or %s",
			role, strings.Join(names[:len(names)-1], ", "), names[len(names)-1])
	}
	return c.parts(composed.shared(false), []string{"architect-common.md", "sub-owner.md"}), nil
}

// parts is the snapshot path of each shared part, then of each of this daemon's parts, in order.
func (c *Composer) parts(shared, daemonParts []string) Parts {
	paths := make([]string, 0, len(shared)+len(daemonParts))
	for _, part := range shared {
		paths = append(paths, filepath.Join(c.sharedDir, part))
	}
	for _, part := range daemonParts {
		paths = append(paths, filepath.Join(c.goDir, part))
	}
	return Parts{RolePromptPaths: paths}
}

// ComposeStep is the prompt of a step of a role the deployment defines: the headless mechanics
// every phase worker is told (shared's mechanics/headless.md), then promptFile, the daemon's copy
// of the role's own prompt (`roles.<name>.prompt_file`), then this daemon's part every phase worker
// ends with (worker-common.md, Legion's own words, the SEPARATE-POD line among them). The runtime
// appends addressing and deployment instructions after these paths, as it does to Compose's.
func (c *Composer) ComposeStep(promptFile string) Parts {
	return c.composeStep(promptFile, []string{workerCommon})
}

// ComposeStepWithPrompt replaces the built-in step role's job text and keeps its daemon parts.
// The role is one of the four steps that `role_prompt_files` allows.
func (c *Composer) ComposeStepWithPrompt(role claim.Role, promptFile string) Parts {
	return c.composeStep(promptFile, compositions[role].daemon(false))
}

func (c *Composer) composeStep(promptFile string, daemonParts []string) Parts {
	paths := make([]string, 0, 2+len(daemonParts))
	paths = append(paths, filepath.Join(c.sharedDir, "mechanics", "headless.md"), promptFile)
	for _, part := range daemonParts {
		paths = append(paths, c.Part(part))
	}
	return Parts{RolePromptPaths: paths}
}
