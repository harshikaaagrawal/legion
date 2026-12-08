package gcp_test

import (
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/infra/gcp"
	"github.com/sjawhar/envoy/infra/internal/pulumitest"
)

// seedPointer is where every seeded reader of this package finds its nkey user seed: the file
// NATS_NKEY_SEED_FILE names, in the read-only mount of its pod's seed volume, nats-seed.
const seedPointer = "/var/run/secrets/envoy/nats-seed"

// seedStatMarker is the synthetic seed the shell row's file holds: no line seed-stat prints holds
// it, so output that holds it is output that read the file.
const seedStatMarker = "synthetic-nkey-content-4c7a91e0"

// seedReader is a container of a component's render that reads its pod's NATS credential: the
// Deployment whose pod runs it, its name, and the image the component's input gives it.
type seedReader struct{ deployment, container, image string }

func (r seedReader) String() string { return r.deployment + "/" + r.container }

// clusteredSeedReaders and dispatchSeedReaders are the containers that read the NATS credential in
// a clustered hub's render and in a Dispatch render: the session listener's, and the app's and the
// listener's.
var (
	clusteredSeedReaders = []seedReader{{clusteredListenerName, "listener", listenerImage}}
	dispatchSeedReaders  = []seedReader{
		{"example-dispatch", "envoy-dispatch", dispatchEnvoyImage},
		{"example-dispatch-listener", "envoy-listener", dispatchEnvoyImage},
	}
)

// seedComponent is one render of a component under the mocks, the containers of it that read its
// NATS credential, and whether the seed reaches them from a Kubernetes Secret (the clustered hub's
// listener) rather than through the Secret Manager add-on's CSI driver (Dispatch).
type seedComponent struct {
	name        string
	m           *pulumitest.Mocks
	readers     []seedReader
	secretRoute bool
}

// renderDispatch renders gcp:Dispatch from args under the mocks, failing the test on an error.
func renderDispatch(t *testing.T, args *gcp.DispatchArgs) *pulumitest.Mocks {
	t.Helper()
	m, err := runDispatch(t, args, true)
	require.NoError(t, err)
	return m
}

// withUnrelatedCSISecrets gives args the two other secrets the app mounts through the CSI driver,
// the Azure key and the answerer's token, neither of them a seed.
func withUnrelatedCSISecrets(args *gcp.DispatchArgs) *gcp.DispatchArgs {
	setAzureKey(args)
	setChatEndpoint(args)
	return args
}

// dispatchBesideCSISecrets names the Dispatch render with the app's two other CSI secrets
// (withUnrelatedCSISecrets) among seededComponents and tokenComponents.
const dispatchBesideCSISecrets = "gcp:Dispatch beside its other CSI secrets"

// componentNamed is the component of components named name.
func componentNamed(t *testing.T, components []seedComponent, name string) seedComponent {
	t.Helper()
	i := slices.IndexFunc(components, func(c seedComponent) bool { return c.name == name })
	require.GreaterOrEqual(t, i, 0, "a component named %s", name)
	return components[i]
}

// seededComponents renders, in the seeded mode, every component of this package that mounts an
// nkey user seed: gcp:ClusteredNatsHub's session listener at each place it can be declared
// (clusteredListenerPlacements), whose pod mounts the seed from the operator's Secret, and
// gcp:Dispatch, whose app and listener pods mount it through the CSI driver, alone and beside the
// app's two other CSI secrets.
func seededComponents(t *testing.T) []seedComponent {
	t.Helper()
	var out []seedComponent
	for _, placement := range clusteredListenerPlacements() {
		args := withoutTailnet(clusteredArgs())
		placement.edit(args)
		out = append(out, seedComponent{placement.name, runClusteredHub(t, args), clusteredSeedReaders, true})
	}
	return append(out,
		seedComponent{"gcp:Dispatch", renderDispatch(t, dispatchArgs()), dispatchSeedReaders, false},
		seedComponent{dispatchBesideCSISecrets, renderDispatch(t, withUnrelatedCSISecrets(dispatchArgs())), dispatchSeedReaders, false},
	)
}

// tokenComponents renders the same components in the token mode, natsAudience in the seed's place:
// each reader presents its pod's projected ServiceAccount token, and no pod mounts a seed.
func tokenComponents(t *testing.T) []seedComponent {
	t.Helper()
	var out []seedComponent
	for _, placement := range clusteredListenerPlacements() {
		out = append(out, seedComponent{placement.name, runClusteredHub(t, tokenClusteredHub(placement.edit)), clusteredSeedReaders, false})
	}
	return append(out,
		seedComponent{"gcp:Dispatch", renderDispatch(t, dispatchServiceIdentityArgs()), dispatchSeedReaders, false},
		seedComponent{dispatchBesideCSISecrets, renderDispatch(t, withUnrelatedCSISecrets(dispatchServiceIdentityArgs())), dispatchSeedReaders, false},
	)
}

// readerNames is each of readers as <deployment>/<container>.
func readerNames(readers []seedReader) []string {
	names := make([]string, 0, len(readers))
	for _, r := range readers {
		names = append(names, r.String())
	}
	return names
}

// credentialReaders is every container of every Deployment m registered whose environment names
// variable, each as <deployment>/<container>: an inventory of the rendered pods, not of the code.
func credentialReaders(t *testing.T, m *pulumitest.Mocks, variable string) []string {
	t.Helper()
	var readers []string
	for _, r := range registrationsOf(m, deploymentType) {
		for _, item := range deploymentPodTemplate(t, m, r.Name)["spec"].(map[string]any)["containers"].([]any) {
			container := item.(map[string]any)
			env, _ := container["env"].([]any)
			for _, entry := range env {
				if entry.(map[string]any)["name"] == variable {
					readers = append(readers, r.Name+"/"+container["name"].(string))
				}
			}
		}
	}
	return readers
}

// seedStatOf is deployment's seed-stat init container, which its pod runs exactly once.
func seedStatOf(t *testing.T, m *pulumitest.Mocks, deployment string) map[string]any {
	t.Helper()
	return podInitContainer(t, deploymentPodTemplate(t, m, deployment), "seed-stat")
}

// requireNoSeedStat requires deployment's pod, which mounts no seed, to run no seed-stat.
func requireNoSeedStat(t *testing.T, m *pulumitest.Mocks, deployment string) {
	t.Helper()
	items, _ := deploymentPodTemplate(t, m, deployment)["spec"].(map[string]any)["initContainers"].([]any)
	for _, item := range items {
		require.NotEqual(t, "seed-stat", item.(map[string]any)["name"], "%s's pod mounts no seed and runs no seed-stat", deployment)
	}
}

// mountAt is container's one volume mount at dir.
func mountAt(t *testing.T, container map[string]any, dir string) map[string]any {
	t.Helper()
	var found []map[string]any
	for _, item := range container["volumeMounts"].([]any) {
		if mount := item.(map[string]any); mount["mountPath"] == dir {
			found = append(found, mount)
		}
	}
	require.Len(t, found, 1, "%s mounts one volume at %s", container["name"], dir)
	return found[0]
}

// requireSeedMount requires container, reader's, to keep its seed pointer, seedPointer, and its
// read-only mount of the seed volume at the pointer's directory, and answers that mount.
func requireSeedMount(t *testing.T, container map[string]any, reader seedReader) map[string]any {
	t.Helper()
	require.Equal(t, seedPointer, containerEnv(t, container)["NATS_NKEY_SEED_FILE"], "%s keeps its seed pointer", reader)
	mount := mountAt(t, container, path.Dir(seedPointer))
	require.Equal(t, map[string]any{"name": "nats-seed", "mountPath": path.Dir(seedPointer), "readOnly": true}, mount,
		"%s mounts its seed volume read-only", reader)
	return mount
}

// seedStatScript is the one shell line seed-stat runs, out of its command, /bin/sh -c <line>
// seed-stat <seedPointer>: the line, its $0, and its one positional argument, the reader's seed
// file.
func seedStatScript(t *testing.T, seedStat map[string]any) string {
	t.Helper()
	command, _ := seedStat["command"].([]any)
	require.Len(t, command, 5, "seed-stat runs /bin/sh -c <line> seed-stat <seed path>: %q", command)
	require.Equal(t, []any{"/bin/sh", "-c", "seed-stat", seedPointer}, []any{command[0], command[1], command[3], command[4]},
		"seed-stat runs its line under /bin/sh with no option but -c, the seed's path its one argument")
	script, ok := command[2].(string)
	require.True(t, ok, "seed-stat's line is a string: %v", command[2])
	return script
}

// csiSecretVolume is the pod volume volume as Dispatch mounts a secret through the Secret Manager
// add-on's CSI driver: read-only, from the class example-dispatch-<volume>, and nothing else.
func csiSecretVolume(volume string) map[string]any {
	return map[string]any{"name": volume, "csi": map[string]any{
		"driver": "secrets-store-gke.csi.k8s.io", "readOnly": true,
		"volumeAttributes": map[string]any{"secretProviderClass": "example-dispatch-" + volume},
	}}
}

// csiSecretClassSpec is the spec of the SecretProviderClass that mounts secret's latest version as
// the one file file, and names nothing else: no mode, filePermission or fsGroup.
func csiSecretClassSpec(secret, file string) map[string]any {
	return map[string]any{"provider": "gke", "parameters": map[string]any{
		"secrets": "- resourceName: " + secret + "/versions/latest\n  path: " + file + "\n",
	}}
}

// contentReaders are commands and shell words that read or copy a file's content, which
// seed-stat's line names none of.
var contentReaders = []string{
	"cat", "head", "tail", "dd", "cp", "base64", "od", "xxd", "hexdump", "strings", "less", "more",
	"sed", "awk", "grep", "tac", "nl", "tee", "xargs", "read", "source", ".",
}

// requireMetadataOnly holds script, seed-stat's line, to metadata: it prints the uid and the
// groups it runs as (id -u, id -G) and, for each path, GNU stat's type, numeric owner and group and
// octal mode of the file the path names, through any symlink (stat -L); it names no command that
// reads a file's content and no input redirection, sets no shell option such as -e, and ends in
// exit 0, so a path it cannot stat never fails the container.
func requireMetadataOnly(t *testing.T, script string) {
	t.Helper()
	require.NotContains(t, script, "\n", "seed-stat runs one shell line")
	require.Contains(t, script, `"$(id -u)"`, "seed-stat prints the uid it runs as")
	require.Contains(t, script, `"$(id -G)"`, "seed-stat prints every group it runs in")
	require.Contains(t, script, `stat -L -c 'seed-stat path=%n type=%F uid=%u gid=%g mode=%a'`, "seed-stat prints each path's type, owner, group and mode")
	require.True(t, strings.HasSuffix(script, "; exit 0"), "seed-stat's line ends in exit 0: %s", script)
	require.NotContains(t, script, "<", "seed-stat redirects no file into a command")
	words := regexp.MustCompile(`[A-Za-z0-9_.]+`).FindAllString(script, -1)
	require.NotContains(t, words, "set", "seed-stat sets no shell option")
	for _, reader := range contentReaders {
		require.NotContains(t, words, reader, "seed-stat names no command that reads a file's content")
	}
}

// groupSet is values sorted, each once.
func groupSet(values []string) []string {
	set := slices.Clone(values)
	slices.Sort(set)
	return slices.Compact(set)
}

// processGroups is the groups this test runs in, as id -G prints them: its effective group and
// each supplementary one.
func processGroups(t *testing.T) []string {
	t.Helper()
	supplementary, err := os.Getgroups()
	require.NoError(t, err)
	groups := []string{strconv.Itoa(os.Getegid())}
	for _, g := range supplementary {
		groups = append(groups, strconv.Itoa(g))
	}
	return groupSet(groups)
}

// requireSeedStatRuns runs script, seed-stat's rendered line, under the package's test shell
// (gcp.ShellCommand), as /bin/sh -c runs it in the pod, with seed-stat as its $0 and, in the seed
// path's place, three paths of a scratch directory: a synthetic seed, a symlink to it, which is
// what a Secret volume's file is, and a path that does not exist, last, so the line's last stat
// fails. It requires the uid and groups the shell runs as, one line per path with the file's real
// type, numeric owner and group and octal mode, the symlink's those of its target, a failure line
// for the missing path, no trace of the synthetic seed on either stream, nothing on stderr and
// exit 0.
func requireSeedStatRuns(t *testing.T, script string) {
	t.Helper()
	dir := t.TempDir()
	seed := filepath.Join(dir, "nats-seed")
	require.NoError(t, os.WriteFile(seed, []byte(seedStatMarker+"\n"), 0o600))
	link := filepath.Join(dir, "seed-link")
	require.NoError(t, os.Symlink(seed, link))
	missing := filepath.Join(dir, "missing")
	info, err := os.Stat(seed)
	require.NoError(t, err)
	owner, ok := info.Sys().(*syscall.Stat_t)
	require.True(t, ok, "the synthetic seed's owner and group")
	attributes := "type=regular file uid=" + strconv.FormatUint(uint64(owner.Uid), 10) +
		" gid=" + strconv.FormatUint(uint64(owner.Gid), 10) + " mode=" + strconv.FormatUint(uint64(info.Mode().Perm()), 8)

	cmd := gcp.ShellCommand(t, "-c", script, "seed-stat", seed, link, missing)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	var stdout, stderr strings.Builder
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	require.NoError(t, cmd.Run(), "seed-stat exits 0 with a path it cannot stat last (stderr %q)", stderr.String())
	require.NotContains(t, stdout.String()+stderr.String(), seedStatMarker, "seed-stat prints nothing of the seed")
	require.Empty(t, stderr.String(), "seed-stat writes nothing to stderr")

	lines := strings.Split(strings.TrimSuffix(stdout.String(), "\n"), "\n")
	require.Len(t, lines, 4, "one line for the reader and one for each path: %q", stdout.String())
	ids, ok := strings.CutPrefix(lines[0], "seed-stat reader uid=")
	require.True(t, ok, "the first line names the reader: %q", lines[0])
	uid, groups, ok := strings.Cut(ids, " groups=")
	require.True(t, ok, "the first line names the reader's groups: %q", lines[0])
	require.Equal(t, strconv.Itoa(os.Geteuid()), uid, "the uid the reader runs as")
	require.Equal(t, processGroups(t), groupSet(strings.Fields(groups)), "the groups the reader runs in")
	require.Equal(t, []string{
		"seed-stat path=" + seed + " " + attributes,
		"seed-stat path=" + link + " " + attributes,
		"seed-stat path=" + missing + " stat=failed",
	}, lines[1:], "each path's type, owner, group and mode, the symlink's its target's, and the missing path's failure")
}

// requireSecretSeedRoute holds the session listener's seed Secret volume in m, a clustered hub's
// seeded render, to the mount the unchanged seed policy accepts (packages/daemon/internal/config's
// ReadGroupSecretPointer holds it): defaultMode 0440 and the pod's fsGroup 999, the uid and group
// the listener runs as, together, so the kubelet gives the file to root and to the reader's group:
// read by its owner and by the reader through that group alone, and closed to group write and to
// others. The Secret and the one key it projects as nats-seed stay what they were.
func requireSecretSeedRoute(t *testing.T, m *pulumitest.Mocks) {
	t.Helper()
	template := deploymentPodTemplate(t, m, clusteredListenerName)
	require.Equal(t, map[string]any{"name": "nats-seed", "secret": map[string]any{
		"secretName": "envoy-hub-listener-seed", "defaultMode": float64(0o440),
		"items": []any{map[string]any{"key": "seed", "path": "nats-seed"}},
	}}, podVolumes(t, template)["nats-seed"], "the seed's Secret volume renders mode 0440")
	require.Equal(t, map[string]any{
		"fsGroup": float64(999), "runAsUser": float64(999), "runAsGroup": float64(999), "runAsNonRoot": true,
		"seccompProfile": map[string]any{"type": "RuntimeDefault"},
	}, template["spec"].(map[string]any)["securityContext"], "the pod's fsGroup is the group the listener runs as")
}

// requireCSISeedRoute holds Dispatch's seed, in m, a seeded render, to the managed CSI mount's
// documented fields alone: the app's and the listener's nats-seed volume names the driver,
// read-only, and the seed's class; the class names the secret and the file it mounts it as, and
// no mode, filePermission or fsGroup; neither pod sets an fsGroup or copies the seed into an
// emptyDir.
func requireCSISeedRoute(t *testing.T, m *pulumitest.Mocks) {
	t.Helper()
	for _, reader := range dispatchSeedReaders {
		template := deploymentPodTemplate(t, m, reader.deployment)
		volumes := podVolumes(t, template)
		require.Equal(t, csiSecretVolume("nats-seed"), volumes["nats-seed"],
			"%s mounts the seed through the managed driver with the fields it always had", reader)
		for name, volume := range volumes {
			require.NotContains(t, volume, "emptyDir", "%s copies no seed: its volume %s is no emptyDir", reader, name)
		}
		security, _ := template["spec"].(map[string]any)["securityContext"].(map[string]any)
		require.NotContains(t, security, "fsGroup", "%s's pod sets no fsGroup on the CSI route", reader)
	}
	require.Equal(t, csiSecretClassSpec("projects/example-project/secrets/example-nats-seed", "nats-seed"),
		m.Named(t, secretProviderClassType, "example-dispatch-nats-seed").Inputs.Mappable()["spec"],
		"the seed's class names the secret and its file alone: no mode, filePermission or fsGroup")
}

// requireOtherDispatchSecrets holds the app's secrets other than its NATS credential, in m, a
// Dispatch render with the Azure key and the answerer's token (withUnrelatedCSISecrets), to what
// they always were: the projected account token the app presents to the listener, and the two
// CSI secrets, each with its volume, its read-only mount in envoy-dispatch and its class.
func requireOtherDispatchSecrets(t *testing.T, m *pulumitest.Mocks) {
	t.Helper()
	template := deploymentPodTemplate(t, m, "example-dispatch")
	volumes := podVolumes(t, template)
	require.Equal(t, map[string]any{"name": "envoy-listener-account-token", "projected": map[string]any{"sources": []any{map[string]any{
		"serviceAccountToken": map[string]any{"audience": "http://example-dispatch-listener.dispatch.svc.cluster.local:9020", "expirationSeconds": float64(3600), "path": "token"},
	}}}}, volumes["envoy-listener-account-token"], "the app's account token keeps its audience, life and path")
	app := podContainer(t, template, "envoy-dispatch")
	require.Equal(t, map[string]any{"name": "envoy-listener-account-token", "mountPath": "/var/run/secrets/envoy-listener", "readOnly": true},
		mountAt(t, app, "/var/run/secrets/envoy-listener"), "the app mounts its account token where it did")
	for _, other := range []struct{ volume, file, secret, dir string }{
		{"azure-embed-key", "key", azureEmbedKeySecret, "/var/run/secrets/azure-embed"},
		{"chat-token", "token", chatTokenSecret, "/var/run/secrets/chat-token"},
	} {
		require.Equal(t, csiSecretVolume(other.volume), volumes[other.volume], "the app's %s volume keeps its fields", other.volume)
		require.Equal(t, map[string]any{"name": other.volume, "mountPath": other.dir, "readOnly": true}, mountAt(t, app, other.dir),
			"the app mounts %s where it did", other.volume)
		require.Equal(t, csiSecretClassSpec(other.secret, other.file),
			m.Named(t, secretProviderClassType, "example-dispatch-"+other.volume).Inputs.Mappable()["spec"],
			"the %s class keeps its fields", other.volume)
	}
}

// Each producer of this package that mounts an nkey user seed runs seed-stat before its reader:
// an init container on the reader's own image, by the digest the component already deploys, with
// the reader's resources and security context and nothing else, that mounts the reader's seed
// volume alone, read-only where the reader mounts it, and prints, for the path the reader's
// NATS_NKEY_SEED_FILE names, the file's type, numeric owner and group and octal mode, through the
// Secret volume's symlink, and the uid and groups it runs as; it reads no file's content and always
// exits 0. inventory walks every Deployment of each render and requires the seed readers to be
// exactly the listed ones, each beside its seed-stat, so a seeded reader added without one fails
// it; shell runs the rendered line on a synthetic seed, a symlink to it and a missing path;
// token-mode holds that a render that mounts no seed runs no seed-stat; secret-route and
// csi-route hold each route's permission fields, as TestSeedMountPermissions does.
//
// Controls: drop seed-stat from one pod (gcp/dispatch_kube.go, the listener's InitContainers) and
// inventory fails; add a cat of "$path" before the exit and metadata-command and shell fail; take
// the final exit 0 and the failed-stat printf out of the line and shell fails on its exit; give
// seed-stat another image and reader-identity fails.
func TestSeedStatInitContainer(t *testing.T) {
	t.Parallel()
	seeded := seededComponents(t)
	t.Run("inventory", func(t *testing.T) {
		for _, c := range seeded {
			t.Run(c.name, func(t *testing.T) {
				require.ElementsMatch(t, readerNames(c.readers), credentialReaders(t, c.m, "NATS_NKEY_SEED_FILE"), "the containers that read a seed file")
				for _, reader := range c.readers {
					seedStatOf(t, c.m, reader.deployment)
				}
			})
		}
	})
	t.Run("reader-identity", func(t *testing.T) {
		for _, c := range seeded {
			t.Run(c.name, func(t *testing.T) {
				for _, reader := range c.readers {
					container := podContainer(t, deploymentPodTemplate(t, c.m, reader.deployment), reader.container)
					seedStat := seedStatOf(t, c.m, reader.deployment)
					require.Contains(t, reader.image, "@sha256:", "the component's input pins %s's image by digest", reader)
					require.Equal(t, reader.image, container["image"], "%s runs the component's image input", reader)
					require.Equal(t, reader.image, seedStat["image"], "seed-stat runs %s's own image, at its digest", reader)
					require.Equal(t, container["resources"], seedStat["resources"], "seed-stat takes %s's resources", reader)
					require.Equal(t, container["securityContext"], seedStat["securityContext"], "seed-stat runs with %s's security context", reader)
					fields := []string{"command", "image", "name", "resources", "volumeMounts"}
					if _, ok := container["securityContext"]; ok {
						fields = append(fields, "securityContext")
					}
					require.ElementsMatch(t, fields, slices.Collect(maps.Keys(seedStat)),
						"seed-stat sets nothing else: no environment, port, probe, lifecycle or restartPolicy")
				}
			})
		}
	})
	t.Run("read-only-path", func(t *testing.T) {
		for _, c := range seeded {
			t.Run(c.name, func(t *testing.T) {
				for _, reader := range c.readers {
					template := deploymentPodTemplate(t, c.m, reader.deployment)
					mount := requireSeedMount(t, podContainer(t, template, reader.container), reader)
					require.Contains(t, podVolumes(t, template), "nats-seed", "%s's pod holds the seed volume", reader)
					require.Equal(t, []any{mount}, seedStatOf(t, c.m, reader.deployment)["volumeMounts"],
						"seed-stat mounts %s's seed volume alone, read-only, where the reader mounts it", reader)
				}
			})
		}
	})
	t.Run("metadata-command", func(t *testing.T) {
		for _, c := range seeded {
			t.Run(c.name, func(t *testing.T) {
				for _, reader := range c.readers {
					requireMetadataOnly(t, seedStatScript(t, seedStatOf(t, c.m, reader.deployment)))
				}
			})
		}
	})
	t.Run("shell", func(t *testing.T) {
		scripts := map[string]bool{}
		for _, c := range seeded {
			for _, reader := range c.readers {
				scripts[seedStatScript(t, seedStatOf(t, c.m, reader.deployment))] = true
			}
		}
		require.Len(t, scripts, 1, "every producer renders the one seed-stat line")
		for script := range scripts {
			requireSeedStatRuns(t, script)
		}
	})
	t.Run("token-mode", func(t *testing.T) {
		for _, c := range tokenComponents(t) {
			t.Run(c.name, func(t *testing.T) {
				require.Empty(t, credentialReaders(t, c.m, "NATS_NKEY_SEED_FILE"), "no container reads a seed file")
				require.ElementsMatch(t, readerNames(c.readers), credentialReaders(t, c.m, "NATS_SERVICE_TOKEN_FILE"), "the readers present the projected token")
				for _, r := range registrationsOf(c.m, deploymentType) {
					requireNoSeedStat(t, c.m, r.Name)
				}
			})
		}
	})
	t.Run("secret-route", func(t *testing.T) {
		for _, c := range seeded {
			if c.secretRoute {
				t.Run(c.name, func(t *testing.T) { requireSecretSeedRoute(t, c.m) })
			}
		}
	})
	t.Run("csi-route", func(t *testing.T) {
		for _, c := range seeded {
			if !c.secretRoute {
				t.Run(c.name, func(t *testing.T) { requireCSISeedRoute(t, c.m) })
			}
		}
	})
}

// The seed mounts' permissions, by route. The clustered hub's listener, at each place it can be
// declared, renders its seed Secret with defaultMode 0440 and its pod with fsGroup 999, the uid
// and group the listener runs as, which no container overrides, and keeps its pointer and its
// read-only mount; Dispatch's app and listener keep the managed CSI mount's documented fields
// alone, with no seed copy. Nothing else moves: in the token mode each reader's projected token
// keeps its audience, life, path and account, its pod gains no fsGroup and no seed-stat, and the
// app's account token and its two other CSI secrets keep their volumes, mounts and classes.
//
// Controls: drop the Secret's defaultMode or the pod's fsGroup (gcp/clusteredhub_listener.go), or
// render 0644 or 0460, and secret fails; change the projected token's audience or life
// (gcp/nats_credential.go, natsTokenCredential) and unrelated fails.
func TestSeedMountPermissions(t *testing.T) {
	t.Parallel()
	seeded := seededComponents(t)
	t.Run("secret", func(t *testing.T) {
		for _, c := range seeded {
			if !c.secretRoute {
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				requireSecretSeedRoute(t, c.m)
				listener := podContainer(t, deploymentPodTemplate(t, c.m, clusteredListenerName), "listener")
				require.Equal(t, seedPointer, containerEnv(t, listener)["NATS_NKEY_SEED_FILE"], "the listener keeps its seed pointer")
				require.Equal(t, []any{map[string]any{"name": "nats-seed", "mountPath": path.Dir(seedPointer), "readOnly": true}}, listener["volumeMounts"],
					"the listener mounts the seed read-only, and nothing else")
				require.Equal(t, map[string]any{"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"ALL"}}}, listener["securityContext"],
					"no container overrides the pod's uid or group")
			})
		}
	})
	t.Run("csi", func(t *testing.T) {
		for _, c := range seeded {
			if c.secretRoute {
				continue
			}
			t.Run(c.name, func(t *testing.T) {
				requireCSISeedRoute(t, c.m)
				for _, reader := range c.readers {
					requireSeedMount(t, podContainer(t, deploymentPodTemplate(t, c.m, reader.deployment), reader.container), reader)
				}
			})
		}
	})
	t.Run("unrelated", func(t *testing.T) {
		tokens := tokenComponents(t)
		for _, c := range tokens {
			t.Run("the token mode of "+c.name, func(t *testing.T) {
				for _, reader := range c.readers {
					audience := dispatchNatsAudience
					if reader.deployment == clusteredListenerName {
						audience = clusteredNatsAudience
					}
					template := deploymentPodTemplate(t, c.m, reader.deployment)
					spec := template["spec"].(map[string]any)
					require.Equal(t, map[string]any{"name": "nats-token", "projected": map[string]any{"sources": []any{map[string]any{
						"serviceAccountToken": map[string]any{"audience": audience, "expirationSeconds": float64(3600), "path": "nats-token"},
					}}}}, podVolumes(t, template)["nats-token"], "%s's projected token keeps its audience, life and path", reader)
					require.Equal(t, reader.deployment, spec["serviceAccountName"], "%s presents its own account's token", reader)
					security, _ := spec["securityContext"].(map[string]any)
					require.NotContains(t, security, "fsGroup", "%s's pod takes no group for a seed it does not mount", reader)
					requireNoSeedStat(t, c.m, reader.deployment)
				}
			})
		}
		for _, mode := range []struct {
			name string
			c    seedComponent
		}{
			{"seeded", componentNamed(t, seeded, dispatchBesideCSISecrets)},
			{"token", componentNamed(t, tokens, dispatchBesideCSISecrets)},
		} {
			t.Run("gcp:Dispatch's other secrets, "+mode.name, func(t *testing.T) {
				requireOtherDispatchSecrets(t, mode.c.m)
			})
		}
	})
}
