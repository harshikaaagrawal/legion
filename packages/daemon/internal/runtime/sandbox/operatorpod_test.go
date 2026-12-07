package sandbox

//ci:reads deploy/kubernetes/operator-route/pod.yml operatorRouteFixture
//ci:reads packages/contracts/fixtures/dispatch-public-url.json TestCheckPodHoldsDispatchPublicURLToTheAgentsRule reads it through ../../../../contracts/fixtures
//ci:reads packages/daemon/docker/worker.Dockerfile TestTheRuntimeRefusesAnOperatorPodCollidingWithLegionsOwn

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// operatorRouteFixture is the Go live harnesses' operator pod (deploy/kubernetes/operator-route/
// pod.yml) with its token audience and its ServiceAccount filled in, as an operator and each live
// harness run fill in their gateway's and their own: config.ReadPodFile refuses either placeholder
// itself. The account is the string config's own operatorRouteAccount holds, written out here
// because a test constant of that package is not reachable from this one.
func operatorRouteFixture(t *testing.T) Pod {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "..", "deploy", "kubernetes", "operator-route", "pod.yml"))
	if err != nil {
		t.Fatal(err)
	}
	filled := bytes.ReplaceAll(raw, []byte("${MODEL_TOKEN_AUDIENCE}"), []byte("operator-audience"))
	filled = bytes.ReplaceAll(filled, []byte("${POD_SERVICE_ACCOUNT}"), []byte("operator-account"))
	path := filepath.Join(t.TempDir(), "pod.yml")
	if err := os.WriteFile(path, filled, 0o600); err != nil {
		t.Fatal(err)
	}
	fixture, err := config.ReadPodFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return Pod(fixture)
}

// CheckPod refuses, naming both, an operator variable the runtime, the worker image, or every
// launch sets, or one that places Oh My Pi's sessions; a volume Legion names, or a claim named as
// Legion's own claims are; a mount at, under, or above a path Legion mounts, the image owns, a tool
// runs from, or the state home Legion reserves in the image's home directory; a provider key
// naming any variable already set in the agent's environment, or whose pointer is; a provider key
// reading a providers secret's key, which would export that secret into Oh My Pi's environment;
// and, under dispatch_token_broker, a provider key named for a Dispatch credential. It passes the
// Go live harnesses' operator pod, an operator's claim whose name only resembles one of Legion's,
// and an operator's own settings overlay and a baseline variable it may override.
func TestCheckPodRefusesWhatCollidesWithLegionsOwn(t *testing.T) {
	t.Parallel()
	mountAt := func(path string) Pod {
		return Pod{
			Volumes:      []corev1.Volume{{Name: "creds", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "legion-creds"}}}},
			VolumeMounts: []corev1.VolumeMount{{Name: "creds", MountPath: path, ReadOnly: true}},
		}
	}
	env := func(name, value string) Pod { return Pod{Env: map[string]string{name: value}} }
	envSets := func(name, who string) string { return "runtime.kubernetes.pod.env sets " + name + ", which " + who }
	overlaps := func(path, owned string, image bool) string {
		if image {
			return "runtime.kubernetes.pod.volume_mounts[0].mount_path " + path + " overlaps " + owned + ", which the worker image owns: a mount may be neither at, under, nor above one of the image's"
		}
		return "runtime.kubernetes.pod.volume_mounts[0].mount_path " + path + " overlaps " + owned + ", which Legion mounts in every pod: a mount may be neither at, under, nor above one of Legion's"
	}
	throughLinks := func(path, owned, spelled, against string) string {
		return "runtime.kubernetes.pod.volume_mounts[0].mount_path " + path + " overlaps " + owned + " (spelled " + spelled + " against " + against +
			", through the worker image's directory links), which Legion mounts in every pod: a mount may be neither at, under, nor above one of Legion's"
	}
	overlapsStateHome := func(path string) string {
		return "runtime.kubernetes.pod.volume_mounts[0].mount_path " + path + " overlaps /home/legion/.local/state, which Legion reserves in the image's home directory: a mount may be neither at, under, nor above Legion's reserved state home"
	}
	keyNames := func(name, who string) string {
		return "provider_keys names " + name + ", which " + who + ": a provider key must name a variable nothing else in the pod sets"
	}
	keyPointer := func(name, who string) string {
		return "provider_keys names " + name + ", whose pointer " + name + "_FILE " + who + ": the shim skips a key whose pointer the pod sets"
	}
	sharedDispatchToken := func(name string) string {
		return "provider_keys names " + name + ", a Dispatch credential, under dispatch_token_broker: each role trades its pod's identity for its own Dispatch token, so the providers Secret may hold no shared one; remove the key"
	}
	const (
		byRuntime    = "Legion's runtime sets in every pod"
		byImage      = "the worker image sets (packages/daemon/docker/worker.Dockerfile ENV)"
		byIdentity   = "every launch sets (the git identity the role's GitHub App commits as)"
		byRoles      = "every launch sets (the identities of the issue's roles, which the push step reads)"
		byEnvoy      = "every launch sets (the pointer to the launch secret ENVOY_TOKEN)"
		bySessions   = "the pod baseline sets, and it decides where Oh My Pi keeps the session a resume reads"
		byStore      = "Legion sets to place the sessions a resume reads (runtime.kubernetes.session_store)"
		byOverlays   = "the runtime composes in every pod from the operator's own overlays and the role's own (role_config_files)"
		byOperator   = "runtime.kubernetes.pod.env sets"
		byController = "Legion's runtime sets for the controller it launches, from the project's slack_channels alone"
		byClaude     = "Legion's runtime sets for a role it launches on Claude Code (worker_backends)"
		byBroker     = "Legion's runtime sets in every pod that carries an exchange identity under dispatch_token_broker"
		byResume     = "Legion's runtime sets on every launch that resumes a recorded Oh My Pi session, to hold it to that session"
		byProbe      = "Legion's runtime sets in the image probe's pod, to tell legion probe-image it is the daemon's boot run"
		byLauncher   = "Legion's pod launcher sets on every role it starts, to name the bytecode of the shared leak check its install built"
	)
	fixture := operatorRouteFixture(t)
	for _, tc := range []struct {
		name string
		pod  Pod
		keys map[string]string
		// exchange is what the deployment's pods trade, NoExchange unless the case names it:
		// dispatch_token_broker is ExchangeAndBroker, since configure takes the setting only
		// beside an exchange audience.
		exchange PodExchange
		want     string
	}{
		{name: "a variable the runtime sets", pod: env("LEGION_TREE", "LEGSMOKE-1"), want: envSets("LEGION_TREE", byRuntime)},
		{name: "the session REST budget", pod: env(ghconfig.SessionRESTBudgetVariable, "1"), want: envSets(ghconfig.SessionRESTBudgetVariable, byRuntime)},
		{name: "a provider key for the session REST budget", keys: map[string]string{ghconfig.SessionRESTBudgetVariable: "budget"},
			want: keyNames(ghconfig.SessionRESTBudgetVariable, byRuntime)},
		{name: "the pod's PATH", pod: env("PATH", "/usr/bin"), want: envSets("PATH", byRuntime)},
		// Claude Code's two: a worker's configuration directory is placed by the launch, on the
		// issue's volume, and its scheduled prompts are off so the clock prompts no role
		// (mainEnvironment).
		{name: "a Claude Code worker's configuration directory", pod: env("CLAUDE_CONFIG_DIR", "/etc/operator/claude"),
			want: envSets("CLAUDE_CONFIG_DIR", byClaude)},
		{name: "Claude Code's scheduled prompts", pod: env("CLAUDE_CODE_DISABLE_CRON", "0"),
			want: envSets("CLAUDE_CODE_DISABLE_CRON", byClaude)},
		// Every other variable of Claude Code's own is the operator's to set, as the model route's
		// are, its background tasks among them: the runtime turns those on by setting nothing, and
		// a task that finishes wakes a turn the bridge reports to the daemon.
		{name: "Claude Code's background tasks", pod: env("CLAUDE_CODE_DISABLE_BACKGROUND_TASKS", "0")},
		{name: "an operator's Claude Code setting", pod: env("CLAUDE_CODE_USE_FOUNDRY", "1")},
		// A resumed Oh My Pi is held to the session it resumes (mainEnvironment): the operator's pod
		// may neither turn that off nor set it on the fresh launches.
		{name: "what holds a resumed Oh My Pi to its session", pod: env("OMP_SESSION_EXCLUSIVE", "0"),
			want: envSets("OMP_SESSION_EXCLUSIVE", byResume)},
		{name: "a provider key for what holds a resumed Oh My Pi to its session", keys: map[string]string{"OMP_SESSION_EXCLUSIVE": "exclusive"},
			want: keyNames("OMP_SESSION_EXCLUSIVE", byResume)},
		{name: "the image's HOME", pod: env("HOME", "/tmp/elsewhere"), want: envSets("HOME", byImage)},
		{name: "the AWS CLI CA bundle", pod: env("AWS_CA_BUNDLE", "/tmp/roots.pem"), want: envSets("AWS_CA_BUNDLE", byImage)},
		{name: "the image's profile", pod: env("OMP_PROFILE", "other"), want: envSets("OMP_PROFILE", byImage)},
		{name: "the Oh My Pi the probe proves", pod: env("LEGION_OMP_PATH", "/usr/bin/true"), want: envSets("LEGION_OMP_PATH", byImage)},
		{name: "Oh My Pi's config root", pod: env("PI_CONFIG_DIR", ".elsewhere"), want: envSets("PI_CONFIG_DIR", bySessions)},
		{name: "Oh My Pi's session store", pod: env("OMP_SESSION_STORAGE", "sql"), want: envSets("OMP_SESSION_STORAGE", byStore)},
		{name: "Oh My Pi's session database", pod: env("OMP_SESSION_SQL_DSN_FILE", "/etc/operator/dsn"), want: envSets("OMP_SESSION_SQL_DSN_FILE", byStore)},
		{name: "the name the session database's URL is mounted under", pod: env("OMP_SESSION_SQL_DSN", "postgres://operator.internal.example/sessions"),
			want: envSets("OMP_SESSION_SQL_DSN", "is the name the providers volume mounts the session database's URL under (runtime.kubernetes.session_store)")},
		// Nothing of Legion's sets Oh My Pi's config root override, but it moves the agent
		// directory and every session path with it, so the operator's pod may not set it either.
		{name: "Oh My Pi's config root override", pod: env("OMP_CONFIG_ROOT", "/var/lib/operator/omp"),
			want: envSets("OMP_CONFIG_ROOT", "replaces the config root Oh My Pi keeps the agent directory and a session's path key under (Legion's runtime sets none)")},
		{name: "a variable of the App's git identity", pod: env("JJ_USER", "operator"), want: envSets("JJ_USER", byIdentity)},
		// Every workflow launch sets the identities of the issue's roles, which the push step of
		// `legion jj` reads: an operator's value, or a provider key's, would forge another role's
		// author.
		{name: "the identities of the issue's roles", pod: env("LEGION_ROLE_IDENTITIES", `{"implementer":{"name":"x","email":"x@example.invalid"}}`),
			want: envSets("LEGION_ROLE_IDENTITIES", byRoles)},
		{name: "a provider key for the identities of the issue's roles", keys: map[string]string{"LEGION_ROLE_IDENTITIES": "identities"},
			want: keyNames("LEGION_ROLE_IDENTITIES", byRoles)},
		{name: "a variable pointing at a launch secret", pod: env("ENVOY_TOKEN_FILE", "/etc/envoy"), want: envSets("ENVOY_TOKEN_FILE", byEnvoy)},
		// The daemon names its controller's Slack channels from the project's slack_channels alone: an
		// operator's value would have the controller hear another project's mentions.
		{name: "the controller's Slack channels", pod: env("LEGION_SLACK_CHANNELS", "C00000001"), want: envSets("LEGION_SLACK_CHANNELS", byController)},
		{name: "a provider key for the controller's Slack channels", keys: map[string]string{"LEGION_SLACK_CHANNELS": "channels"},
			want: keyNames("LEGION_SLACK_CHANNELS", byController)},
		// The runtime sets LEGION_IMAGE_PROBE_RUN in the image probe's pod alone (probeOwned), to
		// tell legion probe-image it is the daemon's boot run: only the daemon sets it, so the
		// operator's pod env may not, and no provider key may name it.
		{name: "the image probe's run", pod: env("LEGION_IMAGE_PROBE_RUN", "build"), want: envSets("LEGION_IMAGE_PROBE_RUN", byProbe)},
		{name: "a provider key for the image probe's run", keys: map[string]string{"LEGION_IMAGE_PROBE_RUN": "run"},
			want: keyNames("LEGION_IMAGE_PROBE_RUN", byProbe)},
		// The pod's launcher tells every role the bytecode pair of the shared leak check its install
		// built (launcherOwned): the operator's pod env may not name another, and a provider key,
		// which the shim exports after the launcher's own, may not replace it.
		{name: "the leak check's bytecode pair", pod: env("LEGION_LEAK_CHECKER_BYTECODE_SHA256", "cpython-313:"+strings.Repeat("6f", 32)),
			want: envSets("LEGION_LEAK_CHECKER_BYTECODE_SHA256", byLauncher)},
		{name: "a provider key for the leak check's bytecode pair", keys: map[string]string{"LEGION_LEAK_CHECKER_BYTECODE_SHA256": "bytecode"},
			want: keyNames("LEGION_LEAK_CHECKER_BYTECODE_SHA256", byLauncher)},
		// DISPATCH_TOKEN_BROKER is Legion's word to a role only under dispatch_token_broker: a
		// deployment without the setting tells no role it, so it stays the operator's to set, as it
		// was before the setting existed.
		{name: "the Dispatch broker's word under dispatch_token_broker", pod: env("DISPATCH_TOKEN_BROKER", "1"), exchange: ExchangeAndBroker,
			want: envSets("DISPATCH_TOKEN_BROKER", byBroker)},
		{name: "a provider key for the Dispatch broker's word under dispatch_token_broker", keys: map[string]string{"DISPATCH_TOKEN_BROKER": "broker"},
			exchange: ExchangeAndBroker, want: keyNames("DISPATCH_TOKEN_BROKER", byBroker)},
		{name: "the Dispatch broker's word without dispatch_token_broker", pod: env("DISPATCH_TOKEN_BROKER", "1")},
		// Under dispatch_token_broker each role trades its pod's identity for its own Dispatch
		// token, so a provider key named for either Dispatch credential is refused for that reason
		// here, before any pod starts, and not only by the shim at each start. Without the broker,
		// this refusal does not apply: each key is refused as before, since the runtime sets
		// DISPATCH_TOKEN_FILE in every pod.
		{name: "a provider key for the Dispatch token under dispatch_token_broker", keys: map[string]string{"DISPATCH_TOKEN": "dispatch"},
			exchange: ExchangeAndBroker, want: sharedDispatchToken("DISPATCH_TOKEN")},
		{name: "a provider key for the Dispatch token's pointer under dispatch_token_broker", keys: map[string]string{"DISPATCH_TOKEN_FILE": "dispatch"},
			exchange: ExchangeAndBroker, want: sharedDispatchToken("DISPATCH_TOKEN_FILE")},
		{name: "a provider key for the Dispatch token with the exchange and no broker", keys: map[string]string{"DISPATCH_TOKEN": "dispatch"},
			exchange: ExchangeIdentity, want: keyPointer("DISPATCH_TOKEN", byRuntime)},
		{name: "a provider key for the Dispatch token's pointer with the exchange and no broker", keys: map[string]string{"DISPATCH_TOKEN_FILE": "dispatch"},
			exchange: ExchangeIdentity, want: keyNames("DISPATCH_TOKEN_FILE", byRuntime)},
		{name: "a provider key for the Dispatch token's pointer with no exchange", keys: map[string]string{"DISPATCH_TOKEN_FILE": "dispatch"},
			want: keyNames("DISPATCH_TOKEN_FILE", byRuntime)},
		{name: "a volume Legion names", pod: Pod{Volumes: []corev1.Volume{
			{Name: "creds", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "legion-creds"}}},
			{Name: "launcher-tester", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "a"}}},
		}}, want: "runtime.kubernetes.pod.volumes[1].name launcher-tester is a volume Legion puts in every pod"},
		{name: "an issue's own claim", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: IssueClaimName("legion-acme-acme-7-architect")}}},
		}}, want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name issue-legion-acme-acme-7 is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own"},
		{name: "a repository cache's own claim", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: cacheClaimName("legion-acme-cache-acme-widgets-1234abcd")}}},
		}}, want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name cache-legion-acme-cache-acme-widgets-1234abcd is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own"},
		{name: "a tree's claim of the earlier layout", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "tree-legion-share-share-1-architect"}}},
		}}, want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name tree-legion-share-share-1-architect is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own"},
		{name: "an issue pod's own disk", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: SandboxName("legion-acme-acme-7-architect") + "-" + issueVolume}}},
		}}, want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name legion-acme-acme-7-issue is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own"},
		// An issue pod's test database on a disk of its own (runtime.kubernetes.test_postgres_disk)
		// is a generic ephemeral volume too, its claim named for the pod and testPGVolume.
		{name: "an issue pod's test database disk", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: SandboxName("legion-acme-acme-7-architect") + "-" + testPGVolume}}},
		}}, want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name legion-acme-acme-7-testpg is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own"},
		{name: "an operator's claim ending in testpg", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "operator-testpg"}}},
		}}},
		{name: "an operator's claim naming testpg short of its end", pod: Pod{Volumes: []corev1.Volume{
			{Name: "share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "legion-shared-testpg-data"}}},
		}}},
		{name: "a mount at a path Legion mounts", pod: mountAt("/var/run/legion/launcher"), want: overlaps("/var/run/legion/launcher", "/var/run/legion/launcher", false)},
		// This release refuses it: role-init binds the pod's test server log there.
		{name: "a mount at the test server log's path", pod: mountAt("/var/run/legion/testpg.log"),
			want: overlaps("/var/run/legion/testpg.log", "/var/run/legion/testpg.log", false)},
		{name: "a mount under a path Legion mounts", pod: mountAt("/legion/operator"), want: overlaps("/legion/operator", "/legion", false)},
		{name: "a mount above a path Legion mounts", pod: mountAt("/var/run/legion"), want: overlaps("/var/run/legion", "/var/run/legion/agent-secrets", false)},
		{name: "a mount at the root", pod: mountAt("/"), want: overlaps("/", "/home/legion/.config", false)},
		{name: "a mount where an issue pod holds the home's volumes", pod: mountAt("/var/run/legion/home"),
			want: overlaps("/var/run/legion/home", "/var/run/legion/home", false)},
		{name: "a mount under where an issue pod holds the home's volumes", pod: mountAt("/var/run/legion/home/operator"),
			want: overlaps("/var/run/legion/home/operator", "/var/run/legion/home", false)},
		// The image's /var/run is a link to /run, so the kubelet mounts these where Legion mounts
		// its own: each is refused, naming Legion's path and the spelling it reached.
		{name: "a mount at the roles directory spelled through /run", pod: mountAt("/run/legion/roles"),
			want: throughLinks("/run/legion/roles", "/var/run/legion/roles", "/run/legion/roles", "/run/legion/roles")},
		{name: "a mount under the home's volumes spelled through /run", pod: mountAt("/run/legion/home/operator"),
			want: throughLinks("/run/legion/home/operator", "/var/run/legion/home", "/run/legion/home/operator", "/run/legion/home")},
		{name: "a mount under a role's private directory spelled through /run", pod: mountAt("/run/legion/roles/implementer/private"),
			want: throughLinks("/run/legion/roles/implementer/private", "/var/run/legion/roles", "/run/legion/roles/implementer/private", "/run/legion/roles")},
		{name: "a mount above Legion's paths spelled through /run", pod: mountAt("/run/legion"),
			want: throughLinks("/run/legion", "/var/run/legion/agent-secrets", "/run/legion", "/run/legion/agent-secrets")},
		{name: "a mount at the image's git spelled through /bin", pod: mountAt("/bin/git"),
			want: "runtime.kubernetes.pod.volume_mounts[0].mount_path /bin/git overlaps /usr/bin/git (spelled /bin/git against /bin/git, through the worker image's directory links), which the worker image owns: a mount may be neither at, under, nor above one of the image's"},
		{name: "a mount under a path the image owns", pod: mountAt("/opt/omp/bin"), want: overlaps("/opt/omp/bin", "/opt/omp", true)},
		{name: "a mount over a database the image owns", pod: mountAt("/home/legion/.omp/profiles/legion/agent/agent.db"),
			want: overlaps("/home/legion/.omp/profiles/legion/agent/agent.db", "/home/legion/.omp/profiles/legion/agent/agent.db", true)},
		// /usr/local/bin holds the bun a Claude role's MCP server runs on (imageOwnedPaths) beside
		// gh and jj (the Tools), and the refusal names the first of them it finds. Claude Code is
		// not among them: the image carries none, and a role's install of it sits under /legion.
		{name: "a mount above the image's bun, gh and jj", pod: mountAt("/usr/local/bin"), want: overlaps("/usr/local/bin", "/usr/local/bin/bun", true)},
		{name: "a mount at the image's Claude Code pin", pod: mountAt("/opt/legion/claude-code"), want: overlaps("/opt/legion/claude-code", "/opt/legion", true)},
		{name: "a mount at the image's bun", pod: mountAt("/usr/local/bin/bun"), want: overlaps("/usr/local/bin/bun", "/usr/local/bin/bun", true)},
		{name: "a mount at the image's jj", pod: mountAt("/usr/local/bin/jj"), want: overlaps("/usr/local/bin/jj", "/usr/local/bin/jj", true)},
		{name: "a mount at the image's git", pod: mountAt("/usr/bin/git"), want: overlaps("/usr/bin/git", "/usr/bin/git", true)},
		{name: "a mount at Legion's reserved state home", pod: mountAt("/home/legion/.local/state"), want: overlapsStateHome("/home/legion/.local/state")},
		{name: "a mount under Legion's reserved state home", pod: mountAt("/home/legion/.local/state/tester"), want: overlapsStateHome("/home/legion/.local/state/tester")},
		{name: "a mount above Legion's reserved state home", pod: mountAt("/home/legion/.local"), want: overlapsStateHome("/home/legion/.local")},
		{name: "a provider key the runtime sets", keys: map[string]string{"PATH": "search_path"}, want: keyNames("PATH", byRuntime)},
		{name: "a provider key the image sets", keys: map[string]string{"HOME": "home"}, want: keyNames("HOME", byImage)},
		{name: "a provider key whose pointer the runtime sets", keys: map[string]string{"DISPATCH_TOKEN": "dispatch"},
			want: keyPointer("DISPATCH_TOKEN", byRuntime)},
		{name: "a provider key for the settings overlays", keys: map[string]string{"PI_CONFIG_FILES": "overlays"},
			want: keyNames("PI_CONFIG_FILES", byOverlays)},
		{name: "a provider key for the config root", keys: map[string]string{"PI_CONFIG_DIR": "root"}, want: keyNames("PI_CONFIG_DIR", bySessions)},
		{name: "a provider key for the session store", keys: map[string]string{"OMP_SESSION_STORAGE": "store"},
			want: keyNames("OMP_SESSION_STORAGE", byStore)},
		{name: "a provider key for the session database's URL", keys: map[string]string{"OMP_SESSION_SQL_DSN": "dsn"},
			want: "provider_keys names OMP_SESSION_SQL_DSN, the file the providers volume mounts the session database's URL as (runtime.kubernetes.session_store): two of the volume's items would share that path"},
		{name: "a provider key of the App's git identity", keys: map[string]string{"GIT_AUTHOR_NAME": "author"},
			want: keyNames("GIT_AUTHOR_NAME", byIdentity)},
		{name: "a provider key a launch secret's pointer names", keys: map[string]string{"ENVOY_TOKEN": "envoy"},
			want: keyPointer("ENVOY_TOKEN", byEnvoy)},
		{name: "a provider key the pod's env also sets", pod: env("OPENAI_BASE_URL", "https://gateway.internal.example"),
			keys: map[string]string{"OPENAI_BASE_URL": "openai_base_url"}, want: keyNames("OPENAI_BASE_URL", byOperator)},
		{name: "a provider key whose pointer the pod's env sets", pod: env("GEMINI_API_KEY_FILE", "/var/run/operator/gemini"),
			keys: map[string]string{"GEMINI_API_KEY": "gemini"}, want: keyPointer("GEMINI_API_KEY", byOperator)},
		{name: "a provider key reading a providers secret's key", keys: map[string]string{"FOO": "NATS_NKEY_SEED"},
			want: "provider_keys names FOO from the providers Secret's key NATS_NKEY_SEED, which the pod mounts as the launch secret NATS_NKEY_SEED: the shim would export that secret into Oh My Pi's environment as FOO"},
		{name: "a provider key reading the session database's URL", keys: map[string]string{"DATABASE_URL": "SESSION_DSN"},
			want: "provider_keys names DATABASE_URL from the providers Secret's key SESSION_DSN, which holds the session database's URL (runtime.kubernetes.session_dsn_secret): the shim would export that URL into Oh My Pi's environment as DATABASE_URL"},
		{name: "the live harnesses' operator pod", pod: fixture, keys: map[string]string{"ANTHROPIC_API_KEY": "anthropic"}},
		{name: "an operator's own overlays, which the role's are composed after",
			pod: Pod{Env: map[string]string{"PI_CONFIG_FILES": "/etc/operator/overlay.yml"}}},
		// The attributes the operator's whole deployment is billed under, which every launch's
		// issue and role are composed after (roleOperatorEnv): the operator's to set, as the
		// overlays are.
		{name: "an operator's own spend attributes, which the launch's issue and role are composed after",
			pod: Pod{Env: map[string]string{runtime.SpendAttributesVariable: operatorSpendAttributes}}},
		// Dispatch's dashboard as people open it, which the dispatch command links to in place of the
		// in-cluster DISPATCH_URL the runtime hands every agent.
		{name: "Dispatch's public dashboard", pod: env("DISPATCH_PUBLIC_URL", "https://dispatch.example.org")},
		{name: "a public dashboard with no scheme", pod: env("DISPATCH_PUBLIC_URL", "dispatch.example.org"),
			want: `runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to "dispatch.example.org", which is not an http or https URL with no userinfo, a host that is a DNS name of ASCII letters, digits and hyphens, a dotted-quad IPv4 address or a bracketed IPv6 address, and any port from 1 to 65535: boot accepts only a dashboard address every agent's dispatch command reads`},
		{name: "a public dashboard on another scheme", pod: env("DISPATCH_PUBLIC_URL", "ftp://dispatch.example.org"),
			want: `runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to "ftp://dispatch.example.org", which is not an http or https URL with no userinfo, a host that is a DNS name of ASCII letters, digits and hyphens, a dotted-quad IPv4 address or a bracketed IPv6 address, and any port from 1 to 65535: boot accepts only a dashboard address every agent's dispatch command reads`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckPod(tc.pod, claim.Roles, tc.keys, testOptions().Tools, []string{"ENVOY_TOKEN", "NATS_NKEY_SEED"}, []string{"NATS_NKEY_SEED"}, postgresStore, tc.exchange)
			switch {
			case tc.want == "" && err != nil:
				t.Fatalf("CheckPod = %v, want no refusal", err)
			case tc.want != "" && (err == nil || err.Error() != tc.want):
				t.Fatalf("CheckPod = %v, want %q", err, tc.want)
			}
		})
	}
}

// CheckPod prints no provider_keys variable that holds a token's run, in any case: providerVarName
// takes capitals, so an upper-case token pasted where the variable goes, such as an access key's id,
// passes the loader. Each refusal that names a variable runs three times: with two such ids, one
// whose base32 suffix holds no digit, which it names as a variable that holds a token's run, and
// with an ordinary variable, which it names as written. The refusal is compared whole, so a
// refusal that held the id would fail it.
func TestCheckPodNamesATokenShapedProviderVariableByNoText(t *testing.T) {
	t.Parallel()
	// Made up, and joined so that no scanner of this file reads an access key id in them.
	const pasted, pasted32 = "AKIA" + "MADEUP0123456789", "AKIA" + "QWERTYUIOPASDFGH"
	const ordinary = "OPENAI_API_KEY"
	for _, tc := range []struct {
		name string
		// env is the operator's pod env for the variable, nil for none.
		env func(variable string) map[string]string
		// key is the key of the providers Secret the variable reads.
		key string
		// want is the refusal, where {variable} is the variable as named and {pointer} its pointer.
		want string
	}{
		{"the pod's env sets it", func(v string) map[string]string { return map[string]string{v: "x"} }, "openai",
			"provider_keys names {variable}, which runtime.kubernetes.pod.env sets: a provider key must name a variable nothing else in the pod sets"},
		{"the pod's env sets its pointer", func(v string) map[string]string { return map[string]string{v + "_FILE": "/var/run/operator/key"} }, "openai",
			"provider_keys names {variable}, whose pointer {pointer} runtime.kubernetes.pod.env sets: the shim skips a key whose pointer the pod sets"},
		{"it reads a providers secret's key", nil, "NATS_NKEY_SEED",
			"provider_keys names {variable} from the providers Secret's key NATS_NKEY_SEED, which the pod mounts as the launch secret NATS_NKEY_SEED: the shim would export that secret into Oh My Pi's environment as {variable}"},
		{"it reads the session database's URL", nil, "SESSION_DSN",
			"provider_keys names {variable} from the providers Secret's key SESSION_DSN, which holds the session database's URL (runtime.kubernetes.session_dsn_secret): the shim would export that URL into Oh My Pi's environment as {variable}"},
	} {
		for _, run := range []struct{ label, variable, shown, pointer string }{
			{"a token", pasted, "a variable that holds a token's run", "(its name and _FILE)"},
			{"a base32 token with no digit", pasted32, "a variable that holds a token's run", "(its name and _FILE)"},
			{"an ordinary name", ordinary, ordinary, ordinary + "_FILE"},
		} {
			t.Run(tc.name+" as "+run.label, func(t *testing.T) {
				var pod Pod
				if tc.env != nil {
					pod.Env = tc.env(run.variable)
				}
				want := strings.NewReplacer("{variable}", run.shown, "{pointer}", run.pointer).Replace(tc.want)
				err := CheckPod(pod, claim.Roles, map[string]string{run.variable: tc.key}, testOptions().Tools, []string{"ENVOY_TOKEN", "NATS_NKEY_SEED"},
					[]string{"NATS_NKEY_SEED"}, postgresStore, NoExchange)
				if err == nil || err.Error() != want {
					t.Fatalf("CheckPod = %v, want %q", err, want)
				}
			})
		}
	}
}

// CheckPod accepts only DISPATCH_PUBLIC_URL values the agents' dispatch command accepts: both read
// packages/contracts/fixtures/dispatch-public-url.json, where boot accepts `valid` alone and the
// agents' test accepts `valid` and `agentsOnly`, so a value the daemon lets through at load never
// turns Dispatch off in every agent (a numeric last label that is no IPv4 address, invalid
// punycode, a forbidden host character, a zone, an empty hostname, a port out of range).
func TestCheckPodHoldsDispatchPublicURLToTheAgentsRule(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "contracts", "fixtures", "dispatch-public-url.json"))
	if err != nil {
		t.Fatalf("read the public-URL fixture: %v", err)
	}
	var fixture struct{ Valid, Invalid, AgentsOnly []string }
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("parse the public-URL fixture: %v", err)
	}
	check := func(value string) error {
		return CheckPod(Pod{Env: map[string]string{"DISPATCH_PUBLIC_URL": value}}, claim.Roles, nil, testOptions().Tools,
			[]string{"ENVOY_TOKEN", "NATS_NKEY_SEED"}, []string{"NATS_NKEY_SEED"}, postgresStore, NoExchange)
	}
	for _, value := range fixture.Valid {
		if err := check(value); err != nil {
			t.Errorf("CheckPod(%q) = %v, want it accepted", value, err)
		}
	}
	// A value that can hold no userinfo, query or fragment is quoted as written; one that holds
	// an "@", "?" or "#" is printed without them (redact.URL), as the fixture's userinfo row shows.
	const refusal = ", which is not an http or https URL with no userinfo, a host that is a DNS name of ASCII letters, digits and hyphens, a dotted-quad IPv4 address or a bracketed IPv6 address, and any port from 1 to 65535: boot accepts only a dashboard address every agent's dispatch command reads"
	for _, value := range append(fixture.Invalid, fixture.AgentsOnly...) {
		shown := fmt.Sprintf("%+q", value)
		if strings.ContainsAny(value, "@?#") {
			shown = redact.URL(value)
		}
		if want := "runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to " + shown + refusal; check(value) == nil || check(value).Error() != want {
			t.Errorf("CheckPod(%q) = %v, want %q", value, check(value), want)
		}
	}
	// A made-up user name and a password holding a "'": the refusal holds neither, and names the
	// URL by its scheme and the mark of a URL with credentials.
	const password, user = "madeUpDash'boardPassword0123", "madeUpDashboardUser0123"
	err = check("https://" + user + ":" + password + "@dispatch.example.org:0")
	if want := "runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to https://" + redact.URLWithCredentials + refusal; err == nil || err.Error() != want {
		t.Errorf("CheckPod(a dashboard URL with userinfo) = %v, want %q", err, want)
	}
	// A made-up credential holding a "/" or a "?" written as the user puts an "@" past the host, its
	// head read as the host: refused, and named as a URL that is not printed.
	for _, value := range []string{"https://madeUpDashHead0123/madeUpDashTail0123@dispatch.example.org", "https://madeUpDashHead0123?madeUpDashTail0123@dispatch.example.org"} {
		err := check(value)
		if want := "runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to " + redact.URLNotPrinted + refusal; err == nil || err.Error() != want {
			t.Errorf("CheckPod(%q) = %v, want %q", value, err, want)
		}
	}
}

// The runtime refuses to start on an operator pod that collides with Legion's own, and on a
// provider key colliding with one of Options.LaunchSecrets' pointers, before anything touches the
// cluster.
func TestTheRuntimeRefusesAnOperatorPodCollidingWithLegionsOwn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*Options)
		want   string
	}{
		{"an image variable", func(o *Options) { o.Pod.Env = map[string]string{"HOME": "/tmp"} },
			"sandbox runtime: runtime.kubernetes.pod.env sets HOME, which the worker image sets (packages/daemon/docker/worker.Dockerfile ENV)"},
		{"the identities of the issue's roles", func(o *Options) {
			o.Pod.Env = map[string]string{"LEGION_ROLE_IDENTITIES": `{"implementer":{"name":"x","email":"x@example.invalid"}}`}
		}, "sandbox runtime: runtime.kubernetes.pod.env sets LEGION_ROLE_IDENTITIES, which every launch sets (the identities of the issue's roles, which the push step reads)"},
		{"a launch secret's pointer", func(o *Options) {
			o.LaunchSecrets, o.ProviderKeys = []string{"ENVOY_TOKEN"}, map[string]string{"ENVOY_TOKEN": "envoy"}
		}, "sandbox runtime: provider_keys names ENVOY_TOKEN, whose pointer ENVOY_TOKEN_FILE every launch sets (the pointer to the launch secret ENVOY_TOKEN): the shim skips a key whose pointer the pod sets"},
		{"a provider key reading a providers secret's key", func(o *Options) {
			o.LaunchSecrets, o.ProvidersSecrets = []string{"ENVOY_TOKEN", "NATS_NKEY_SEED"}, []string{"NATS_NKEY_SEED"}
			o.ProviderKeys = map[string]string{"FOO": "NATS_NKEY_SEED"}
		}, "sandbox runtime: provider_keys names FOO from the providers Secret's key NATS_NKEY_SEED, which the pod mounts as the launch secret NATS_NKEY_SEED: the shim would export that secret into Oh My Pi's environment as FOO"},
		{"the session database's URL key a providers secret", func(o *Options) {
			o.LaunchSecrets, o.ProvidersSecrets = []string{"ENVOY_TOKEN", "NATS_NKEY_SEED"}, []string{"NATS_NKEY_SEED"}
			o.SessionStore = ompsessions.Store{Kind: ompsessions.StorePostgres, DSNSecret: "NATS_NKEY_SEED"}
		}, "sandbox runtime: runtime.kubernetes.session_dsn_secret NATS_NKEY_SEED is the providers Secret's key the pod mounts as the launch secret NATS_NKEY_SEED: name a key of its own for the session database's URL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := testOptions()
			tc.change(&opts)
			if _, err := configure(opts); err == nil || err.Error() != tc.want {
				t.Fatalf("configure = %v, want %q", err, tc.want)
			}
		})
	}
}

// ImageEnv is exactly what the worker image's final stage sets with ENV: a variable the image adds
// and the list lacks is one an operator could override unrefused; one the list keeps that the
// image dropped is refused for nothing.
func TestImageEnvIsWhatTheWorkerImageSets(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "daemon", "docker", "worker.Dockerfile"))
	if err != nil {
		t.Fatal(err)
	}
	// The final stage's instructions, each joined across its continuation lines.
	var instructions []string
	var current strings.Builder
	scanner := bufio.NewScanner(bytes.NewReader(raw))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if current.Len() == 0 && (line == "" || strings.HasPrefix(line, "#")) {
			continue
		}
		if continued, ok := strings.CutSuffix(line, "\\"); ok {
			current.WriteString(continued + " ")
			continue
		}
		current.WriteString(line)
		instruction := current.String()
		current.Reset()
		if strings.HasPrefix(instruction, "FROM ") {
			instructions = nil
		}
		instructions = append(instructions, instruction)
	}
	var set []string
	for _, instruction := range instructions {
		fields, ok := strings.CutPrefix(instruction, "ENV ")
		if !ok {
			continue
		}
		for _, pair := range strings.Fields(fields) {
			name, _, ok := strings.Cut(pair, "=")
			if !ok {
				t.Fatalf("ENV %q is not NAME=value pairs", fields)
			}
			set = append(set, name)
		}
	}
	slices.Sort(set)
	if len(set) == 0 || !slices.Equal(set, ImageEnv) {
		t.Errorf("the worker image's final stage sets %v, and ImageEnv is %v", set, ImageEnv)
	}
}
