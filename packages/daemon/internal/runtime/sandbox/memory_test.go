package sandbox

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjawhar/legion/daemon/internal/bootprobe"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// memoryDir is where the operator mounts the ConfigMap holding the project's memory overlays, and
// memoryOverlays are the `memory.config_files` of every test here, in the order the operator wrote
// them.
const memoryDir = "/etc/legion-memory"

var memoryOverlays = []string{memoryDir + "/memory.yml", memoryDir + "/recall.yml"}

// memoryMount is that ConfigMap's volume and its mount at dir, which the operator's pod block adds
// to every pod, as the volume holding a role's own overlays does (roleconfig_test).
func memoryMount(dir string) (corev1.Volume, corev1.VolumeMount) {
	volume := corev1.Volume{Name: "operator-memory", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
		LocalObjectReference: corev1.LocalObjectReference{Name: "legion-memory"},
	}}}
	return volume, corev1.VolumeMount{Name: volume.Name, MountPath: dir, ReadOnly: true}
}

// memoryRuntime is the test runtime over the operator's pod, which mounts the memory ConfigMap at
// memoryDir and names roleFiles as role_config_files, given files as the project's memory
// overlays. A nil list is a daemon whose project names no `memory` block at all, whose arms
// name no file (memoryVariants).
func memoryRuntime(t *testing.T, files []string) *Runtime {
	t.Helper()
	return runtimeWithOptions(t, func(o *Options) {
		volume, mount := memoryMount(memoryDir)
		o.Pod.Volumes = append(o.Pod.Volumes, volume)
		o.Pod.VolumeMounts = append(o.Pod.VolumeMounts, mount)
		o.RoleConfigFiles = roleFiles
		o.ExperimentVariants = memoryVariants(files)
	})
}

// memoryVariants are the two arms the `memory` block declares
// (config.Project.ExperimentsDeclared): memory, carrying the block's overlays and the key the
// operator wrote them under, and none, carrying nothing, both marked as the block's own
// (runtime.Variant.MemoryBlock). A nil list stands for a project that names neither the block nor
// `experiments.memory`: every project declares the memory experiment, and such a project declares
// it at mode off with two arms that name no file, which add no PI_CONFIG_FILES value and no mount
// (runtime.RoleOverlayValues), so the runtime is handed nothing it would read.
func memoryVariants(files []string) []runtime.Variant {
	if files == nil {
		return nil
	}
	return []runtime.Variant{
		{Experiment: "memory", Name: "memory", ConfigFiles: files, ConfigFilesField: "projects.LEGION.memory.config_files", MemoryBlock: true},
		{Experiment: "memory", Name: "none", MemoryBlock: true},
	}
}

// memorySpec is a launch for an issue whose tree was drawn into the memory group: the block's own
// memory arm, as the draw hands it to a launch.
func memorySpec(t *testing.T) runtime.SpawnSpec {
	t.Helper()
	spec := workerSpec(t)
	spec.Variants = memoryVariants(memoryOverlays)[:1]
	return spec
}

// A role whose tree was drawn into the memory group is told the project's memory overlays last in
// PI_CONFIG_FILES: the operator's own first, then the role's own, then the memory block's, in the
// order the operator wrote them, and the shim hands that value to Oh My Pi untouched. A launch for
// a tree in no memory group is told the operator's and the role's own alone.
func TestAMemoryGroupRoleIsToldTheMemoryOverlaysLast(t *testing.T) {
	t.Parallel()
	r := memoryRuntime(t, memoryOverlays)
	own := operatorPod().Env["PI_CONFIG_FILES"] + ":" + strings.Join(roleFiles[claim.RoleTester], ":")
	if got, want := envOf(workerOf(t, r, memorySpec(t)))["PI_CONFIG_FILES"], own+":"+strings.Join(memoryOverlays, ":"); got != want {
		t.Errorf("the memory-group tester's PI_CONFIG_FILES = %q, want %q", got, want)
	}
	if got := envOf(workerOf(t, r, workerSpec(t)))["PI_CONFIG_FILES"]; got != own {
		t.Errorf("a no-memory tester's PI_CONFIG_FILES = %q, want %q", got, own)
	}
}

// The system prompt file a memory-group role's start command carries ends with the project's
// memory instructions: the role prompts, the addressing sentence, the deployment's own
// instructions, then the memory's, each separated by a blank line and its trailing newlines
// dropped (an owner's launch carries the deployment's plan guidance between its addressing and the
// deployment's instructions; this launch is a phase worker's, which carries none). A launch given
// none ends at the deployment's own.
func TestTheMemoryInstructionsAreTheLastFragmentOfTheSystemPrompt(t *testing.T) {
	t.Parallel()
	r := memoryRuntime(t, memoryOverlays)
	spec := memorySpec(t)
	memory := filepath.Join(t.TempDir(), "memory.md")
	if err := os.WriteFile(memory, []byte("Read the tree's memory.\n\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spec.Prompt.VariantInstructionsPaths = []string{memory}
	want := "You are the tester.\n\n" + spec.Prompt.Addressing + "\n\nDeployment instructions.\n\nRead the tree's memory."
	if _, got := systemPromptOf(t, spec.Role, launcherCommand(launchOf(t, r, spec), r)); got != want {
		t.Errorf("the memory-group role's system prompt =\n%q\nwant\n%q", got, want)
	}
	spec.Prompt.VariantInstructionsPaths = nil
	if _, got := systemPromptOf(t, spec.Role, launcherCommand(launchOf(t, r, spec), r)); got != strings.TrimSuffix(want, "\n\nRead the tree's memory.") {
		t.Errorf("a launch told no memory instructions = %q, want the prompt to end at the deployment's own", got)
	}
}

// A pod created before the memory ConfigMap was mounted holds none of the memory overlays, so the
// launch that keeps it tells its memory-group role the operator's and the role's own alone: Oh My
// Pi refuses to start on an entry that is not there, and a role that never starts does no work in
// the pod its launch keeps. The launch's reading of that pod names each memory overlay as left
// out, under the key the operator wrote them, and the memory arm as not carried. A pod built with
// the mount records the memory overlays among the arms' files it was made to hold, and its role is
// told the whole list.
func TestAKeptPodBuiltBeforeTheMemoryMountIsToldNoMemoryOverlay(t *testing.T) {
	t.Parallel()
	before := runtimeWithOptions(t, func(o *Options) { o.RoleConfigFiles = roleFiles })
	after := memoryRuntime(t, memoryOverlays)
	own := slices.Concat([]string{operatorPod().Env["PI_CONFIG_FILES"]}, roleFiles[claim.RoleTester])
	var memoryLeftOut []string
	for _, file := range memoryOverlays {
		memoryLeftOut = append(memoryLeftOut, memoryOverlayField+" "+file+": "+addedSinceReason)
	}
	for _, tc := range []struct {
		name       string
		built      *Runtime
		told       []string
		leftOut    []string
		notCarried []string
	}{
		{"a pod built before the memory mount", before, own, memoryLeftOut, []string{"memory/memory"}},
		{"a pod built with it", after, slices.Concat(own, memoryOverlays), nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := memorySpec(t)
			s := &sandbox{Spec: sandboxSpec{PodTemplate: tc.built.podTemplate(launchOf(t, tc.built, spec))}}
			l := launchOf(t, after, spec)
			kept, readable := after.keptBy(s, "", l)
			if !readable {
				t.Fatal("keptBy could not read the pod's template")
			}
			if !slices.Equal(kept.told, tc.told) {
				t.Errorf("the kept pod's role is told %q, want %q", kept.told, tc.told)
			}
			if !slices.Equal(kept.leftOut, tc.leftOut) {
				t.Errorf("the kept launch leaves out %q, want %q", kept.leftOut, tc.leftOut)
			}
			if !slices.Equal(kept.notCarried, tc.notCarried) {
				t.Errorf("the kept launch does not carry %q, want %q", kept.notCarried, tc.notCarried)
			}
			l.kept = &kept
			if got, want := envOf(corev1.Container{Env: after.roleOperatorEnv(l)})["PI_CONFIG_FILES"], strings.Join(tc.told, ":"); got != want {
				t.Errorf("the kept launch's PI_CONFIG_FILES = %q, want %q", got, want)
			}
		})
	}
}

// A pod holding the memory overlays tells a launch whose tree is in no memory group nothing: the
// launch's own memory group decides what its PI_CONFIG_FILES names, not what the pod it keeps
// holds, so a role of a tree the daemon never drew into the group is told the operator's and its
// own overlays alone — the files a memory-group role of the same pod would be told last are left
// out of its value. It is the other half of the kept pod above: there the launch was a
// memory-group one and the pod held no memory overlay; here the pod holds them and the launch is
// in no group.
func TestAKeptPodHoldingTheMemoryOverlaysTellsALaunchInNoMemoryGroupNone(t *testing.T) {
	t.Parallel()
	r := memoryRuntime(t, memoryOverlays)
	own := slices.Concat([]string{operatorPod().Env["PI_CONFIG_FILES"]}, roleFiles[claim.RoleTester])
	inGroupLaunch := launchOf(t, r, memorySpec(t))
	s := &sandbox{Spec: sandboxSpec{PodTemplate: r.podTemplate(inGroupLaunch)}}
	inGroup, readable := r.keptBy(s, "", inGroupLaunch)
	if !readable {
		t.Fatal("keptBy could not read the pod's template")
	}
	if want := slices.Concat(own, memoryOverlays); !slices.Equal(inGroup.told, want) {
		t.Fatalf("a memory-group launch over the kept pod is told %q, want %q: the launch below is told none of a pod that holds them", inGroup.told, want)
	}
	l := launchOf(t, r, workerSpec(t))
	kept, readable := r.keptBy(s, "", l)
	if !readable {
		t.Fatal("keptBy could not read the pod's template")
	}
	if !slices.Equal(kept.told, own) || len(kept.leftOut) > 0 || len(kept.notCarried) > 0 {
		t.Errorf("the no-memory launch over a memory pod is told %q, leaves out %q and does not carry %q, want %q told and nothing left out",
			kept.told, kept.leftOut, kept.notCarried, own)
	}
	l.kept = &kept
	if got, want := envOf(corev1.Container{Env: r.roleOperatorEnv(l)})["PI_CONFIG_FILES"], strings.Join(own, ":"); got != want {
		t.Errorf("the no-memory launch over a memory pod reads PI_CONFIG_FILES = %q, want %q", got, want)
	}
}

// Moving a memory overlay's mount is drift for every issue pod of the deployment, the pod of a
// tree in no memory group among them: any tree may be drawn into the group, so one update round
// over the whole pod replaces it rather than a later launch replacing it under the roles working
// in it. The drift names the key and the file. The file does not move the controller's pod: the
// controller runs in no tree, so no memory group names it those files (movedRoleOverlays, which
// this test reads), while the changed mount still drifts that pod's shape, which
// TestALaunchReplacesAPodNoRoundCoversWhoseShapeHasDrifted holds. Restarting on the same
// configuration is no move.
func TestAMovedMemoryOverlaysMountDriftsEveryIssuePodOfTheDeployment(t *testing.T) {
	t.Parallel()
	at := func(dir string) func(*Options) {
		return func(o *Options) {
			volume, mount := memoryMount(dir)
			o.Pod.Volumes = append(o.Pod.Volumes, volume)
			o.Pod.VolumeMounts = append(o.Pod.VolumeMounts, mount)
			o.ExperimentVariants = memoryVariants([]string{dir + "/memory.yml"})
		}
	}
	before, after := runtimeWithOptions(t, at("/etc/a")), runtimeWithOptions(t, at("/etc/b"))
	worker := workerSpec(t)
	pod := podOf(t, before, worker)
	got, moved := after.movedRoleOverlays(pod, worker.Role)
	if want := "memory.config_files /etc/b/memory.yml"; !moved || got.where != want {
		t.Errorf("%s: moved %v %+v, want a move of %s", worker.Role, moved, got, want)
	}
	if got, moved := before.movedRoleOverlays(pod, worker.Role); moved {
		t.Errorf("%s: the same configuration moved %+v", worker.Role, got)
	}

	controller := controllerSpec(t)
	if got, moved := after.movedRoleOverlays(podOf(t, before, controller), controller.Role); moved {
		t.Errorf("the controller's pod moved %+v, want no move: it is in no tree and names no memory overlay", got)
	}
}

// The `memory` block's own arm keeps the drift's name it had before any experiment was declared,
// `memory.config_files`, and that name is the block's alone: the same arm declared under
// `experiments.memory` is no arm of the block (runtime.Variant.MemoryBlock), so its moved overlay
// is named by the key the operator wrote it under, as every arm of the `experiments` key is.
func TestAMovedOverlayOfExperimentsMemoryIsNamedByItsOwnKey(t *testing.T) {
	t.Parallel()
	const field = "projects.LEGION.experiments.memory.variants.memory.config_files"
	at := func(dir string) func(*Options) {
		return func(o *Options) {
			volume, mount := memoryMount(dir)
			o.Pod.Volumes = append(o.Pod.Volumes, volume)
			o.Pod.VolumeMounts = append(o.Pod.VolumeMounts, mount)
			o.ExperimentVariants = []runtime.Variant{
				{Experiment: "memory", Name: "memory", ConfigFiles: []string{dir + "/memory.yml"}, ConfigFilesField: field},
				{Experiment: "memory", Name: "none"},
			}
		}
	}
	before, after := runtimeWithOptions(t, at("/etc/a")), runtimeWithOptions(t, at("/etc/b"))
	worker := workerSpec(t)
	got, moved := after.movedRoleOverlays(podOf(t, before, worker), worker.Role)
	if want := field + " /etc/b/memory.yml"; !moved || got.where != want {
		t.Errorf("%s: moved %v %+v, want a move of %s", worker.Role, moved, got, want)
	}
}

// The image probe is told every workflow role's whole PI_CONFIG_FILES, the role's own overlays and
// then the project's memory overlays, since any tree may be drawn into the memory group, so a file
// the mounts lack refuses the boot rather than that role's first launch. The controller runs in no
// tree, so its value is its own overlays alone, and a project at mode off is probed with the
// command a deployment with no memory block is.
func TestTheImageProbeReadsEveryWorkflowRolesMemoryOverlays(t *testing.T) {
	t.Parallel()
	command := func(r *Runtime) []string {
		return containerNamed(t, r.probeManifest("legion-probe", ImageProbe{Contract: 5, RoleReferences: testRoleReferences}, time.Time{}).Spec.PodTemplate.Spec, probeContainer).Command
	}
	base := command(runtimeWithRoleFiles(t, nil))
	if slices.Contains(base, bootprobe.RoleConfigFilesFlag) {
		t.Fatalf("the probe of a deployment that names no overlay at all is told %q", base)
	}
	roleOnly := slices.Clone(base)
	for _, role := range memoryRuntime(t, nil).launcherRoles() {
		if files := roleFiles[role]; len(files) > 0 {
			roleOnly = append(roleOnly, bootprobe.RoleConfigFilesFlag, bootprobe.RoleConfigFilesValue(string(role), files))
		}
	}
	if got := command(memoryRuntime(t, nil)); !slices.Equal(got, roleOnly) {
		t.Errorf("a project at mode off is probed with %q, want the roles' own overlays alone: %q", got, roleOnly)
	}
	want := slices.Clone(base)
	for _, role := range claim.Roles {
		files := slices.Concat(roleFiles[role], memoryOverlays)
		want = append(want, bootprobe.RoleConfigFilesFlag, bootprobe.RoleConfigFilesValue(string(role), files))
	}
	want = append(want, bootprobe.RoleConfigFilesFlag, bootprobe.RoleConfigFilesValue(string(claim.RoleController), roleFiles[claim.RoleController]))
	if got := command(memoryRuntime(t, memoryOverlays)); !slices.Equal(got, want) {
		t.Errorf("the probe's command = %q, want %q", got, want)
	}
}

// A launch for an issue whose tree carries no memory group builds, under a deployment whose
// project names the block, the pod a deployment that names none builds, byte for byte, and starts
// exactly the process in it: the overlays reach only the roles of the trees the draw gave them, so
// moving a project onto memory changes no other pod. Memory before the block and after it are the
// same pod.
func TestNoMemoryBeforeOrAfterTheBlockBuildsTheSamePod(t *testing.T) {
	t.Parallel()
	with, without := memoryRuntime(t, memoryOverlays), memoryRuntime(t, nil)
	spec := workerSpec(t)
	if got, want := podOf(t, with, spec), podOf(t, without, spec); !reflect.DeepEqual(got, want) {
		t.Errorf("a no-memory tree's pod under the block =\n%+v\nwant the one a daemon with no block builds:\n%+v", got, want)
	}
	if got, want := workerOf(t, with, spec), workerOf(t, without, spec); !reflect.DeepEqual(got, want) {
		t.Errorf("a no-memory tree's process under the block =\n%+v\nwant the one a daemon with no block starts:\n%+v", got, want)
	}
}

// configure refuses a memory overlay PI_CONFIG_FILES cannot name, as it refuses a role's own.
func TestConfigureRefusesAMemoryOverlayPIConfigFilesCannotName(t *testing.T) {
	t.Parallel()
	for _, file := range []string{"memory.yml", "/etc/a:b.yml"} {
		opts := testOptions()
		opts.ExperimentVariants = memoryVariants([]string{file})
		want := `sandbox runtime: the overlay "` + file + `" of experiment memory variant memory is not an absolute path PI_CONFIG_FILES can name`
		if _, err := configure(opts); err == nil || err.Error() != want {
			t.Errorf("configure with the memory overlay %q = %v, want %q", file, err, want)
		}
	}
}
