package config

//ci:reads deploy/kubernetes/operator-route/pod.yml `packages/daemon/internal/config/kubernetes_test.go#operatorRoutePod` reads it under ../../../.. for the tests of the operator route's placeholders

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/sjawhar/legion/daemon/internal/ompsessions"
)

const workerImage = "ghcr.io/cybermonklabs/legion-worker@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// kubernetesFile is the smallest file `runtime: kubernetes` loads: every key a pod needs to reach
// the daemon, Envoy, NATS, and Dispatch, and the required members of the block. The App
// keys are commands that fail, so a passing LoadForValidation also shows it never ran them. The
// block comes last, so a test appends a member of it by appending a four-space-indented line.
const kubernetesFile = `project: LEGSMOKE
state_dir: /var/lib/legion
postgres_dsn: postgres://legion@127.0.0.1:5432/legion
bind: 10.0.0.5
daemon_url: http://10.0.0.5:13370
envoy_url: http://envoy-listener.internal.example:9020
nats_urls: [nats://nats.internal.example:4222]
envoy_token_file: /var/run/legion/ENVOY_TOKEN
operator_token_file: /var/run/legion/OPERATOR_TOKEN
dispatch_url: https://dispatch.internal.example
dispatch_token_file: /var/run/legion/DISPATCH_TOKEN
projects:
  LEGSMOKE: {}
github_apps:
  implement: { app_id: "1", private_key_command: "exit 1" }
  review: { app_id: "2", private_key_command: "exit 1" }
runtime:
  kubernetes:
    namespace: legion
    image: ` + workerImage + `
    storage_class: gp2
    session_store: postgres
    session_dsn_secret: SESSION_DSN
`

// kubernetesWith is kubernetesFile with one line replaced; it panics when the line is not there,
// so a table row cannot pass by editing nothing.
func kubernetesWith(line, replacement string) string {
	if !strings.Contains(kubernetesFile, line) {
		panic("kubernetesFile has no line " + line)
	}
	return strings.Replace(kubernetesFile, line, replacement, 1)
}

// sessionStoreLines are kubernetesFile's session store: the postgres one, with its key.
const sessionStoreLines = "    session_store: postgres\n    session_dsn_secret: SESSION_DSN\n"

// withSessionStore is kubernetesFile with its session store replaced by lines.
func withSessionStore(lines string) string { return kubernetesWith(sessionStoreLines, lines) }

// sessionStoreRefusal is the one answer a store that keeps sessions as files gets, an omitted key
// included: a file session would die with the pod's disk.
const sessionStoreRefusal = "runtime.kubernetes.session_store must name a store that keeps sessions in a database, and is required (INFRA-80):" +
	" an issue pod's disk is the pod's own ephemeral volume, deleted with the pod, so a session kept as a file on it ('pvc', also what an omitted session_store means) dies with it," +
	" and the next launch finds no session to resume, so the claim starts a fresh agent without that conversation (internal/supervise's startFresh)"

func TestLoadForValidationSettlesEveryMemberOfTheKubernetesBlock(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+`    issue_volume: 30Gi
    kubeconfig: kube/legion-daemon
    context: legion-daemon@example
    setup: [/bin/sh, -c, 'omp plugin marketplace add acme/agent-skills']
    idle_release: {idle_minutes: 20, backstop_minutes: 120}
    sandbox:
      type: microvm
      canary_issues: [LEGSMOKE-7]
      microvm:
        compute_class: example-microvm
        runtime_class: legion-microvm-roomy
        default_memory: 512
        metadata:
          workload_pool: `+testWorkloadPool+`
          identity_provider: `+testIdentityProvider+`
    repository_cache:
      volume: 50Gi
      refresh_minutes: 5
      retain_hours: 24
      resources: {cpu: 2}
    scheduling:
      node_selector: {karpenter.k8s.aws/instance-family: m7i, zone: 4}
      tolerations:
        - {key: dedicated, operator: Equal, value: legion, effect: NoSchedule}
        - {key: spot, operator: Exists, effect: NoExecute}
      priority_class: legion-workers
    resources:
      issue: {cpu: 4, memory: 24Gi, ephemeral_storage: 10Gi, ephemeral_storage_request: 10Gi}
    pod:
      env: {PI_CONFIG_FILES: /etc/legion-operator/overlay.yml, CLAUDE_CODE_USE_FOUNDRY: 0, GEMINI_API_KEY_FILE: /var/run/operator/gemini}
      service_account: legion-worker
      volumes:
        - name: operator-config
          config_map: {name: legion-operator, items: [{key: models.yml, path: models.yml}, {key: overlay.yml, path: overlay.yml}]}
        - name: operator-token
          projected:
            sources:
              - service_account_token: {audience: operator-audience, expiration_seconds: 3600, path: token}
              - secret: {name: legion-operator-ca, items: [{key: ca.crt, path: ca.crt}]}
              - config_map: {name: legion-operator-routes}
        - name: operator-creds
          secret: {name: legion-operator-creds}
        - name: team-share
          persistent_volume_claim: {name: team-share}
        - name: nas
          nfs: {server: nas.internal.example, path: /exports/builds}
      volume_mounts:
        - {volume: operator-config, mount_path: /home/legion/.omp/profiles/legion/agent/models.yml, sub_path: models.yml}
        - {volume: operator-config, mount_path: /etc/legion-operator/overlay.yml, sub_path: overlay.yml}
        - {volume: operator-token, mount_path: /var/run/operator}
        - {volume: operator-creds, mount_path: /etc/legion-operator/creds, read_only: false}
        - {volume: team-share, mount_path: /mnt/team}
        - {volume: nas, mount_path: /mnt/nas, read_only: false}
provider_keys: {ANTHROPIC_API_KEY: anthropic_api_key}
`)

	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}

	resources := DefaultResources()
	resources.Issue = Reservation{CPU: "4", CPURequest: "4", Memory: "24Gi", MemoryRequest: "24Gi", EphemeralStorage: "10Gi", EphemeralStorageRequest: "10Gi"}
	want := Runtime{Name: "kubernetes", Kubernetes: &Kubernetes{
		Namespace:    "legion",
		Image:        workerImage,
		StorageClass: "gp2",
		IssueVolume:  "30Gi",
		Kubeconfig:   filepath.Join(filepath.Dir(path), "kube/legion-daemon"),
		Context:      "legion-daemon@example",
		// A store that keeps sessions in a database is required under this runtime, so the one
		// kubernetesFile names settles on every load of the block.
		SessionStore: ompsessions.Store{Kind: ompsessions.StorePostgres, DSNSecret: "SESSION_DSN"},
		Setup:        []string{"/bin/sh", "-c", "omp plugin marketplace add acme/agent-skills"},
		Scheduling: Scheduling{
			NodeSelector: map[string]string{"karpenter.k8s.aws/instance-family": "m7i", "zone": "4"},
			Tolerations: []Toleration{
				{Key: "dedicated", Operator: "Equal", Value: "legion", Effect: "NoSchedule"},
				{Key: "spot", Operator: "Exists", Effect: "NoExecute"},
			},
			PriorityClass: "legion-workers",
		},
		// The issue pod's entry sets each field it names, a raised limit alone requested in full;
		// the controller's reservation, which the file leaves out, is the default.
		Resources: resources,
		Pod: PodConfig{
			Env: map[string]string{
				"PI_CONFIG_FILES": "/etc/legion-operator/overlay.yml", "CLAUDE_CODE_USE_FOUNDRY": "0",
				"GEMINI_API_KEY_FILE": "/var/run/operator/gemini",
			},
			ServiceAccount: "legion-worker",
			Volumes: []corev1.Volume{
				{Name: "operator-config", VolumeSource: corev1.VolumeSource{ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "legion-operator"},
					Items:                []corev1.KeyToPath{{Key: "models.yml", Path: "models.yml"}, {Key: "overlay.yml", Path: "overlay.yml"}},
				}}},
				{Name: "operator-token", VolumeSource: corev1.VolumeSource{Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
					{ServiceAccountToken: &corev1.ServiceAccountTokenProjection{Audience: "operator-audience", ExpirationSeconds: new(int64(3600)), Path: "token"}},
					{Secret: &corev1.SecretProjection{
						LocalObjectReference: corev1.LocalObjectReference{Name: "legion-operator-ca"}, Items: []corev1.KeyToPath{{Key: "ca.crt", Path: "ca.crt"}},
					}},
					{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "legion-operator-routes"}}},
				}}}},
				{Name: "operator-creds", VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{SecretName: "legion-operator-creds"}}},
				{Name: "team-share", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "team-share", ReadOnly: true}}},
				{Name: "nas", VolumeSource: corev1.VolumeSource{NFS: &corev1.NFSVolumeSource{Server: "nas.internal.example", Path: "/exports/builds"}}},
			},
			VolumeMounts: []corev1.VolumeMount{
				{Name: "operator-config", MountPath: "/home/legion/.omp/profiles/legion/agent/models.yml", SubPath: "models.yml", ReadOnly: true},
				{Name: "operator-config", MountPath: "/etc/legion-operator/overlay.yml", SubPath: "overlay.yml", ReadOnly: true},
				{Name: "operator-token", MountPath: "/var/run/operator", ReadOnly: true},
				{Name: "operator-creds", MountPath: "/etc/legion-operator/creds"},
				{Name: "team-share", MountPath: "/mnt/team", ReadOnly: true},
				{Name: "nas", MountPath: "/mnt/nas"},
			},
		},
		// The cache's reservation sets cpu alone, requested in full; the rest is the default's,
		// field by field.
		RepositoryCache: RepositoryCacheConfig{
			Volume: "50Gi", RefreshMinutes: 5, RetainHours: 24,
			Resources: Reservation{CPU: "2", CPURequest: "2", Memory: "4Gi", MemoryRequest: "4Gi", EphemeralStorage: "2Gi", EphemeralStorageRequest: "1Gi"},
		},
		IdleRelease: IdleReleaseConfig{IdleMinutes: 20, BackstopMinutes: 120},
		// A microVM project whose one canary runs in gVisor. The microvm block names no storage
		// class, so its pods' is runtime.kubernetes.storage_class, and names its own runtime class
		// and guest memory.
		Sandbox: SandboxConfig{Type: SandboxMicroVM, CanaryIssues: []string{"LEGSMOKE-7"}, MicroVM: &MicroVMConfig{
			ComputeClass: "example-microvm", RuntimeClass: "legion-microvm-roomy", DefaultMemory: 512, StorageClass: "gp2",
			Metadata: &MetadataConfig{WorkloadPool: testWorkloadPool, IdentityProvider: testIdentityProvider},
		}},
		// The file sets no memory_guard block, so the guard settles on at the wire's defaults.
		MemoryGuard: DefaultMemoryGuard(),
		// The file sets no volume_trim, so the whole block settles on the daemon's defaults.
		VolumeTrim: DefaultVolumeTrim(),
	}}
	if cfg.Runtime.Name != want.Name || cfg.Runtime.Kubernetes == nil {
		t.Fatalf("Runtime = %+v, want %q with its block", cfg.Runtime, want.Name)
	}
	if !reflect.DeepEqual(*cfg.Runtime.Kubernetes, *want.Kubernetes) {
		t.Errorf("kubernetes block =\n%+v\nwant\n%+v", *cfg.Runtime.Kubernetes, *want.Kubernetes)
	}
	if want := []ProviderKey{{Env: "ANTHROPIC_API_KEY", Secret: "anthropic_api_key"}}; !reflect.DeepEqual(cfg.ProviderKeys, want) {
		t.Errorf("ProviderKeys = %+v, want %+v: under runtime kubernetes each names a key of the providers Secret", cfg.ProviderKeys, want)
	}
}

// A share's source is read-only exactly when no volume_mounts entry mounts it writable, for a claim
// and an NFS export alike, and for a share mounted twice, once of each kind: the kubelet changes
// ownership on, and the node mounts `-o ro`, only by the source's readOnly. A ConfigMap's source is
// never touched.
func TestLoadForValidationSetsAShareReadOnlyAtItsSourceUnlessAMountWritesIt(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+`    pod:
      volumes:
        - {name: ro-claim, persistent_volume_claim: {name: ro-claim}}
        - {name: rw-claim, persistent_volume_claim: {name: rw-claim}}
        - {name: ro-nfs, nfs: {server: 10.0.0.2, path: /ro}}
        - {name: rw-nfs, nfs: {server: 10.0.0.2, path: /rw}}
        - {name: both, nfs: {server: 10.0.0.2, path: /both}}
        - {name: unmounted, persistent_volume_claim: {name: unmounted}}
        - {name: route, config_map: {name: legion-operator-route}}
      volume_mounts:
        - {volume: ro-claim, mount_path: /mnt/ro-claim}
        - {volume: rw-claim, mount_path: /mnt/rw-claim, read_only: false}
        - {volume: ro-nfs, mount_path: /mnt/ro-nfs, read_only: true}
        - {volume: rw-nfs, mount_path: /mnt/rw-nfs, read_only: false}
        - {volume: both, mount_path: /mnt/both-ro}
        - {volume: both, mount_path: /mnt/both-rw, read_only: false}
        - {volume: route, mount_path: /etc/legion-operator/route}
`), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, v := range cfg.Runtime.Kubernetes.Pod.Volumes {
		switch {
		case v.PersistentVolumeClaim != nil:
			got[v.Name] = v.PersistentVolumeClaim.ReadOnly
		case v.NFS != nil:
			got[v.Name] = v.NFS.ReadOnly
		case v.ConfigMap != nil && v.ConfigMap.DefaultMode != nil:
			t.Errorf("the ConfigMap volume's source was changed: %+v", v.ConfigMap)
		}
	}
	want := map[string]bool{"ro-claim": true, "rw-claim": false, "ro-nfs": true, "rw-nfs": false, "both": false, "unmounted": true}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("sources' readOnly = %v, want %v", got, want)
	}
}

// A Secret or ConfigMap volume's default_mode is the mode of every file it projects, written in
// octal digits with YAML 1.1's leading 0 (kubectl's spelling) or YAML 1.2's 0o, unquoted or as a
// string ("0440", the one octal spelling a block written as JSON can carry). It is what keeps a key
// file at Legion's own 0440 rather than Kubernetes' default 0644, which every user in the pod may
// read. Left out, the source carries none and Kubernetes' default stands. The loader keeps the mode
// as written; in a pod the kubelet adds group read under the pod's fsGroup, so 0400 and 0 reach the
// files as 0440.
func TestLoadForValidationReadsAVolumesDefaultModeInOctal(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+`    pod:
      volumes:
        - {name: key, secret: {name: legion-acme-providers, items: [{key: MODEL_KEY, path: key}], default_mode: 0440}}
        - {name: mode-0400, secret: {name: legion-operator-creds, default_mode: 0o400}}
        - {name: route, config_map: {name: legion-operator-route, default_mode: 0444}}
        - {name: mode-0, config_map: {name: legion-operator-roles, default_mode: 0}}
        - {name: json, secret: {name: legion-operator-json, default_mode: "0440"}}
        - {name: single, config_map: {name: legion-operator-single, default_mode: '0o640'}}
        - {name: tagged, secret: {name: legion-operator-tagged, default_mode: !!int 0440}}
        - {name: ca, secret: {name: legion-operator-ca}}
        - {name: roles, config_map: {name: legion-operator-overlays}}
        - {name: null-mode, secret: {name: legion-operator-null, default_mode: ~}}
`), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	mode := func(m *int32) string {
		if m == nil {
			return "unset"
		}
		return fmt.Sprintf("%#o", *m)
	}
	got := map[string]string{}
	for _, v := range cfg.Runtime.Kubernetes.Pod.Volumes {
		switch {
		case v.Secret != nil:
			got[v.Name] = mode(v.Secret.DefaultMode)
		case v.ConfigMap != nil:
			got[v.Name] = mode(v.ConfigMap.DefaultMode)
		}
	}
	want := map[string]string{
		"key": "0440", "mode-0400": "0400", "route": "0444", "mode-0": "0", "json": "0440", "single": "0640", "tagged": "0440",
		"ca": "unset", "roles": "unset", "null-mode": "unset",
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("volumes' defaultMode = %v, want %v", got, want)
	}
}

// modeRefusal is load's refusal of the first volume's default_mode under its source kind, got
// naming what the file holds there.
func modeRefusal(kind, got string) string {
	return "runtime.kubernetes.pod.volumes[0]." + kind + ".default_mode must be a file mode in octal digits with a leading 0 or 0o, " +
		`from 0 to 0777, such as 0440 or "0440"; got ` + got
}

// What a block that sets only its required members settles to: the issue volume at 50Gi, both
// pods' reservations at the daemon's default (an issue pod 2 CPU and 8Gi over an 80Gi disk limit
// and a 6Gi disk request, the controller's pod 1 CPU and 4Gi over a 10Gi limit and a 1Gi request),
// no scheduling (a pod selects no node label but a microVM pod's ComputeClass), in-cluster
// credentials, and nothing of the operator's in any pod.
func TestLoadForValidationDefaultsTheKubernetesBlock(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	block := cfg.Runtime.Kubernetes
	if block == nil {
		t.Fatalf("Runtime = %+v, want the kubernetes block", cfg.Runtime)
	}
	for _, tc := range []struct {
		name      string
		got, want any
	}{
		{"issue_volume", block.IssueVolume, "50Gi"},
		{"resources", block.Resources, PodResources{
			Issue:      Reservation{CPU: "2", CPURequest: "2", Memory: "8Gi", MemoryRequest: "8Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"},
			Controller: Reservation{CPU: "1", CPURequest: "1", Memory: "4Gi", MemoryRequest: "4Gi", EphemeralStorage: "10Gi", EphemeralStorageRequest: "1Gi"},
		}},
		{"scheduling", block.Scheduling, Scheduling{}},
		{"kubeconfig", block.Kubeconfig, ""},
		{"context", block.Context, ""},
		{"pod", block.Pod, PodConfig{}},
		{"session_store", block.SessionStore, ompsessions.Store{Kind: ompsessions.StorePostgres, DSNSecret: "SESSION_DSN"}},
		{"setup", block.Setup, []string(nil)},
		{"test_postgres", block.TestPostgres, false},
		{"repository_cache", block.RepositoryCache, RepositoryCacheConfig{
			Volume: "20Gi", RefreshMinutes: 10, RetainHours: 168,
			Resources: Reservation{CPU: "1", CPURequest: "1", Memory: "4Gi", MemoryRequest: "4Gi", EphemeralStorage: "2Gi", EphemeralStorageRequest: "1Gi"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !reflect.DeepEqual(tc.got, tc.want) {
				t.Errorf("%s = %#v, want %#v", tc.name, tc.got, tc.want)
			}
		})
	}
	if block.Resources != DefaultResources() {
		t.Errorf("DefaultResources() = %#v, want the settled block's %#v: it is what the sandbox tests and the live proof build from", DefaultResources(), block.Resources)
	}
}

// A pod's entry sets one field alone and keeps the others' defaults, so a partial entry still
// settles to a complete reservation: the pod stays Guaranteed with no memory the operator wrote,
// and bounded on the node's disk with no ephemeral storage the operator wrote.
func TestAPodSettingOnlyItsCPUKeepsTheDefaultMemory(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, "controller: daemon\n"+kubernetesFile+"    resources: {issue: {cpu: 4}, controller: {memory: 2Gi}}\n"), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	resources := cfg.Runtime.Kubernetes.Resources
	if got, want := resources.Issue, (Reservation{CPU: "4", CPURequest: "4", Memory: "8Gi", MemoryRequest: "8Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"}); got != want {
		t.Errorf("issue = %+v, want %+v: the file's cpu and the default memory and disk bound", got, want)
	}
	if got, want := resources.Controller, (Reservation{CPU: "1", CPURequest: "1", Memory: "2Gi", MemoryRequest: "2Gi", EphemeralStorage: "10Gi", EphemeralStorageRequest: "1Gi"}); got != want {
		t.Errorf("controller = %+v, want %+v: the default cpu and disk bound and the file's memory", got, want)
	}
}

// An issue pod's entry that sets only its memory takes the default's cpu, and its memory request
// settles to the file's own limit: `memory: 32Gi` alone is 2 CPU and 32Gi, each requested in full,
// so the pod stays Guaranteed over the default disk bound.
func TestAnIssuePodThatSetsOnlyItsMemoryTakesTheDefaultCPU(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    resources: {issue: {memory: 32Gi}}\n"), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	issue := cfg.Runtime.Kubernetes.Resources.Issue
	if want := (Reservation{CPU: "2", CPURequest: "2", Memory: "32Gi", MemoryRequest: "32Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"}); issue != want {
		t.Errorf("issue = %+v, want %+v: the default cpu and disk bound and the file's memory", issue, want)
	}
	if issue.Burstable() {
		t.Errorf("issue %+v reads Burstable, want Guaranteed", issue)
	}
}

// An explicit CPU or memory request may be below its pod's limit. The loader keeps that request
// rather than settling it to the limit, so the daemon renders a Burstable reservation; the field
// the file leaves out still settles its request to its limit, and the pod reads Burstable.
func TestAPodCanRequestLessMemoryThanItsLimit(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    resources: {issue: {memory: 32Gi, memory_request: 8Gi}}\n"), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	issue := cfg.Runtime.Kubernetes.Resources.Issue
	want := Reservation{CPU: "2", CPURequest: "2", Memory: "32Gi", MemoryRequest: "8Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"}
	if issue != want {
		t.Errorf("issue = %+v, want %+v", issue, want)
	}
	if !issue.Burstable() {
		t.Errorf("issue %+v reads Guaranteed, want Burstable", issue)
	}
	if controller := cfg.Runtime.Kubernetes.Resources.Controller; controller.Burstable() {
		t.Errorf("controller %+v reads Burstable, want the default's Guaranteed", controller)
	}
}

// The repository cache's reservation settles as a pod's: an explicit lower memory request is kept
// under its limit, a raised cpu limit alone is requested in full, and the rest is the default's.
func TestTheRepositoryCacheCanRequestLessMemoryThanItsLimit(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    repository_cache: {resources: {cpu: \"2\", memory: 16Gi, memory_request: 4Gi}}\n"), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	want := Reservation{CPU: "2", CPURequest: "2", Memory: "16Gi", MemoryRequest: "4Gi", EphemeralStorage: "2Gi", EphemeralStorageRequest: "1Gi"}
	if got := cfg.Runtime.Kubernetes.RepositoryCache.Resources; got != want {
		t.Errorf("the repository cache's reservation = %+v, want %+v", got, want)
	}
}

// The two repository_cache keys that keep the cache's packs in a Cloud Storage bucket are a pair.
// Both absent is off, with neither value and every other member at its default. Both supplied are
// read as written. One without the other is refused naming the missing key, a blank value and an
// unfilled `${…}` placeholder naming the key itself, a bucket that is no bucket's name naming the
// shape, and an account that is no ServiceAccount's name (a capital or an underscore, a slash, or
// past 253 characters) naming the key; the bucket or the account is named as written only where it
// has a key's shape. A cache account that is the one the issue
// pods run as is refused: the configured runtime.kubernetes.pod.service_account, or, where that is
// unset, the namespace's `default`, which is what every issue pod then runs as. The bucket's grant
// goes to the cache's account, and on that account it would reach every issue pod. So is the
// controller's own account, runtime.kubernetes.pod.controller_service_account, on which the grant
// would reach the controller's pod.
func TestRepositoryCacheBucketSettings(t *testing.T) {
	const key = "runtime.kubernetes.repository_cache"
	cache := func(members string) string { return kubernetesFile + "    repository_cache: {" + members + "}\n" }
	withPodAccount := func(account, members string) string {
		return kubernetesFile + "    pod: {service_account: " + account + "}\n    repository_cache: {" + members + "}\n"
	}
	for _, tc := range []struct {
		name, body      string
		bucket, account string
		want            string
	}{
		{name: "both absent", body: kubernetesFile},
		{name: "both absent beside the block's other members", body: cache("volume: 20Gi")},
		{name: "both supplied", body: cache("bucket: example-legion-packs, service_account: legion-cache"),
			bucket: "example-legion-packs", account: "legion-cache"},
		{name: "both supplied beside a pod account, the bucket dotted", body: withPodAccount("legion-worker", "bucket: packs.example_legion-2, service_account: legion-cache"),
			bucket: "packs.example_legion-2", account: "legion-cache"},
		{name: "the bucket alone", body: cache("bucket: example-legion-packs"),
			want: key + ".bucket needs " + key + ".service_account: the cache pods alone write the bucket, and they run as a ServiceAccount no other pod runs as to hold its grant alone"},
		{name: "the account alone", body: cache("service_account: legion-cache"),
			want: key + ".service_account needs " + key + ".bucket: the cache pods run as a ServiceAccount of their own only to write the bucket"},
		{name: "a blank bucket", body: cache(`bucket: "", service_account: legion-cache`), want: key + ".bucket must not be empty"},
		{name: "a blank account", body: cache(`bucket: example-legion-packs, service_account: " "`), want: key + ".service_account must not be empty"},
		{name: "a placeholder bucket", body: cache(`bucket: "${CACHE_BUCKET}", service_account: legion-cache`),
			want: key + `.bucket is an unfilled placeholder: put the Cloud Storage bucket's name in its place`},
		{name: "a placeholder account", body: cache(`bucket: example-legion-packs, service_account: "${CACHE_SERVICE_ACCOUNT}"`),
			want: key + `.service_account is an unfilled placeholder: put the ServiceAccount the cache pods run as in its place`},
		{name: "a bucket's address rather than its name", body: cache("bucket: gs://example-legion-packs, service_account: legion-cache"),
			want: key + `.bucket must be a Cloud Storage bucket's name: 3 to 222 lowercase letters, digits, dashes, underscores and dots, beginning and ending with a letter or a digit, with 1 to 63 of them between two dots`},
		{name: "a bucket in capitals", body: cache("bucket: Example-Legion-Packs, service_account: legion-cache"),
			want: key + `.bucket must be a Cloud Storage bucket's name: 3 to 222 lowercase letters, digits, dashes, underscores and dots, beginning and ending with a letter or a digit, with 1 to 63 of them between two dots`},
		{name: "a bucket part past 63 between two dots", body: cache("bucket: example." + strings.Repeat("p", 64) + ", service_account: legion-cache"),
			want: key + `.bucket must be a Cloud Storage bucket's name: 3 to 222 lowercase letters, digits, dashes, underscores and dots, beginning and ending with a letter or a digit, with 1 to 63 of them between two dots`},
		{name: "a bucket of a key's shape and two characters", body: cache("bucket: ab, service_account: legion-cache"),
			want: key + `.bucket "ab" must be a Cloud Storage bucket's name: 3 to 222 lowercase letters, digits, dashes, underscores and dots, beginning and ending with a letter or a digit, with 1 to 63 of them between two dots`},
		{name: "an account in capitals with an underscore", body: cache("bucket: example-legion-packs, service_account: Legion_Cache"),
			want: serviceAccountRefusal(key + ".service_account")},
		{name: "an account of a key's shape with an underscore", body: cache("bucket: example-legion-packs, service_account: legion_cache"),
			want: serviceAccountRefusal(key + `.service_account "legion_cache"`)},
		{name: "an account holding a slash", body: cache("bucket: example-legion-packs, service_account: a/b"),
			want: serviceAccountRefusal(key + ".service_account")},
		{name: "an account past 253 characters", body: cache("bucket: example-legion-packs, service_account: " + strings.Repeat("a", 300)),
			want: serviceAccountRefusal(key + ".service_account")},
		{name: "the configured pod account", body: withPodAccount("legion-worker", "bucket: example-legion-packs, service_account: legion-worker"),
			want: key + `.service_account "legion-worker" must differ from runtime.kubernetes.pod.service_account, the account the issue pods run as: the bucket's grant to it would reach every issue pod`},
		{name: "default where no pod account is set", body: cache("bucket: example-legion-packs, service_account: default"),
			want: key + `.service_account "default" must differ from the account the issue pods run as, the namespace's default while runtime.kubernetes.pod.service_account is unset: the bucket's grant to it would reach every issue pod`},
		{name: "the controller's own account", body: "controller: daemon\n" + kubernetesFile +
			"    pod: {service_account: legion-worker, controller_service_account: legion-controller}\n    repository_cache: {bucket: example-legion-packs, service_account: legion-controller}\n",
			want: key + `.service_account "legion-controller" must differ from runtime.kubernetes.pod.controller_service_account, the account the controller's pod runs as: the bucket's grant to it would reach the controller's pod`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if tc.want != "" {
				if err == nil || err.Error() != tc.want {
					t.Fatalf("LoadForValidation error =\n%v\nwant\n%q", err, tc.want)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadForValidation: %v", err)
			}
			got := cfg.Runtime.Kubernetes.RepositoryCache
			if got.Bucket != tc.bucket || got.ServiceAccount != tc.account {
				t.Errorf("the repository cache's bucket and account are %q and %q, want %q and %q", got.Bucket, got.ServiceAccount, tc.bucket, tc.account)
			}
			want := DefaultRepositoryCache()
			want.Bucket, want.ServiceAccount = tc.bucket, tc.account
			if !reflect.DeepEqual(got, want) {
				t.Errorf("the repository cache settles to %+v, want the defaults with the pair %+v", got, want)
			}
		})
	}
}

// serviceAccountRefusal is the loader's refusal of a value that is no ServiceAccount's name, named
// is the key, and the value quoted where it has a key's shape.
func serviceAccountRefusal(named string) string {
	return named + " is no ServiceAccount's name: a ServiceAccount is named with lowercase letters, digits, '-' and '.'," +
		" starting and ending with a letter or digit, in at most 253 characters"
}

// A cpu or memory request settles to the file's request where it set one, else to the file's limit
// where it set that, else to the default's request: a pod the file names for another field keeps
// the default's request shape, Burstable or not, rather than taking the default's limit.
func TestSettledRequestFallsBackToTheDefaultsRequest(t *testing.T) {
	for _, tc := range []struct{ name, request, limit, defaultRequest, want string }{
		{"the file's request", "8Gi", "32Gi", "6Gi", "8Gi"},
		{"the file's limit alone", "", "32Gi", "6Gi", "32Gi"},
		{"neither set: the default's request", "", "", "2Gi", "2Gi"},
	} {
		if got := settledRequest(tc.request, tc.limit, tc.defaultRequest); got != tc.want {
			t.Errorf("%s: settledRequest(%q, %q, %q) = %q, want %q", tc.name, tc.request, tc.limit, tc.defaultRequest, got, tc.want)
		}
	}
}

// A file that raises a limit alone settles its request to that limit, never to the default's
// smaller request: setting `memory: 24Gi` keeps the issue pod Guaranteed at 24Gi.
func TestAPodRaisingALimitAloneStaysGuaranteed(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    resources: {issue: {cpu: 4, memory: 24Gi}}\n"), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	issue := cfg.Runtime.Kubernetes.Resources.Issue
	if want := (Reservation{CPU: "4", CPURequest: "4", Memory: "24Gi", MemoryRequest: "24Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "6Gi"}); issue != want {
		t.Errorf("issue = %+v, want %+v", issue, want)
	}
	if issue.Burstable() {
		t.Errorf("issue %+v reads Burstable, want Guaranteed", issue)
	}
}

// A cpu or memory request is held to its settled limit, whichever side the file set, and must be a
// positive quantity; each refusal names the key, as `legion config check` prints it.
func TestAPodRequestMustBeAQuantityNoGreaterThanItsLimit(t *testing.T) {
	for _, tc := range []struct {
		name, resources, want string
	}{
		{
			name:      "memory request past its limit",
			resources: "issue: {memory: 32Gi, memory_request: 33Gi}",
			want:      "runtime.kubernetes.resources.issue.memory_request 33Gi exceeds memory 32Gi",
		},
		{
			name:      "memory request past the default limit",
			resources: "issue: {memory_request: 9Gi}",
			want:      "runtime.kubernetes.resources.issue.memory_request 9Gi exceeds memory 8Gi",
		},
		{
			name:      "cpu request past its limit",
			resources: "issue: {cpu: 4, cpu_request: 4500m}",
			want:      "runtime.kubernetes.resources.issue.cpu_request 4500m exceeds cpu 4",
		},
		{
			name:      "memory request is not a quantity",
			resources: "issue: {memory_request: several}",
			want:      "runtime.kubernetes.resources.issue.memory_request must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name:      "cpu request of zero",
			resources: "issue: {cpu_request: 0}",
			want:      "runtime.kubernetes.resources.issue.cpu_request must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    resources: {"+tc.resources+"}\n"), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("LoadForValidation error = %v, want %q", err, tc.want)
			}
		})
	}
}

// A pod's ephemeral-storage bound is the file's where it sets a side and the default for the side
// it leaves out: `ephemeral_storage` alone raises the limit over the default request, and
// `ephemeral_storage_request` alone raises the request under the default limit — the operator who
// knows the node's root volume reserves disk without restating the limit. Each setting is read as
// the file wrote it, since the daemon parses it into the container's requirements.
func TestAPodsEphemeralStorageBoundSettlesFieldByField(t *testing.T) {
	for _, tc := range []struct {
		resources string
		want      Reservation
	}{
		{"issue: {ephemeral_storage: 100Gi}", Reservation{CPU: "2", CPURequest: "2", Memory: "8Gi", MemoryRequest: "8Gi", EphemeralStorage: "100Gi", EphemeralStorageRequest: "6Gi"}},
		{"issue: {ephemeral_storage_request: 8Gi}", Reservation{CPU: "2", CPURequest: "2", Memory: "8Gi", MemoryRequest: "8Gi", EphemeralStorage: "80Gi", EphemeralStorageRequest: "8Gi"}},
	} {
		cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    resources: {"+tc.resources+"}\n"), noEnv)
		if err != nil {
			t.Fatalf("LoadForValidation %s: %v", tc.resources, err)
		}
		if got := cfg.Runtime.Kubernetes.Resources.Issue; got != tc.want {
			t.Errorf("%s: issue = %+v, want %+v", tc.resources, got, tc.want)
		}
	}
}

// `session_store` settles to the one kind with the one field that kind carries: `postgres` the
// providers Secret's key that holds the session database's whole URL, `cloudsql-iam` the Cloud SQL
// instance, database and IAM login each pod signs in as, and the Google service account, when the
// block names one, that the pod impersonates to sign in as that login, with the audience, when the
// block names one, of the token only the launcher reads that the pod impersonates it with. Any of
// Google's service account forms is taken, with its own login as `user`. `pvc` and an omitted
// store are refused (TestLoadForValidationRefusesUnderKubernetes): no issue disk holds a session.
func TestLoadForValidationSettlesTheSessionStore(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       ompsessions.Store
	}{
		{"postgres", withSessionStore("    session_store: postgres\n    session_dsn_secret: OMP_SESSIONS_URL\n"),
			ompsessions.Store{Kind: ompsessions.StorePostgres, DSNSecret: "OMP_SESSIONS_URL"}},
		{"cloudsql-iam", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "legion-sessions@example-project.iam",
			}}},
		{"cloudsql-iam with a domain-scoped project", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: \"example.com:example-project:us-central1:example-instance\", name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example.com:example-project:us-central1:example-instance", Name: "legion_sessions", User: "legion-sessions@example-project.iam",
			}}},
		{"cloudsql-iam impersonating a service account", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
			" impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "legion-sessions@example-project.iam",
				ImpersonateServiceAccount: "legion-sessions@example-project.iam.gserviceaccount.com",
			}}},
		{"cloudsql-iam impersonating a Compute Engine default service account", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: 123-compute@developer," +
			" impersonate_service_account: 123-compute@developer.gserviceaccount.com}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "123-compute@developer",
				ImpersonateServiceAccount: "123-compute@developer.gserviceaccount.com",
			}}},
		{"cloudsql-iam impersonating an App Engine default service account", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: example-project@appspot," +
			" impersonate_service_account: example-project@appspot.gserviceaccount.com}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "example-project@appspot",
				ImpersonateServiceAccount: "example-project@appspot.gserviceaccount.com",
			}}},
		{"cloudsql-iam impersonating a Google-managed service agent", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: service-123@gcp-sa-cloud-sql.iam," +
			" impersonate_service_account: service-123@gcp-sa-cloud-sql.iam.gserviceaccount.com}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "service-123@gcp-sa-cloud-sql.iam",
				ImpersonateServiceAccount: "service-123@gcp-sa-cloud-sql.iam.gserviceaccount.com",
			}}},
		{"cloudsql-iam impersonating a service account with the launcher's writer token", withSessionStore("    session_store: cloudsql-iam\n" +
			"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
			" impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com, writer_audience: \"" + testWriterAudience + "\"}\n"),
			ompsessions.Store{Kind: ompsessions.StoreCloudSQLIAM, Database: ompsessions.Database{
				Instance: "example-project:us-central1:example-instance", Name: "legion_sessions", User: "legion-sessions@example-project.iam",
				ImpersonateServiceAccount: "legion-sessions@example-project.iam.gserviceaccount.com",
				WriterAudience:            testWriterAudience,
			}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("LoadForValidation: %v", err)
			}
			if got := cfg.Runtime.Kubernetes.SessionStore; got != tc.want {
				t.Errorf("SessionStore = %#v, want %#v", got, tc.want)
			}
		})
	}
}

// testWriterAudience is a workload identity provider's full resource name, with placeholder ids.
const testWriterAudience = "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/legion-session-writer/providers/example-cluster"

// tokenRunWriterAudience is a workload identity provider's full resource name whose pool id holds a
// run of 8 or more hex digits, as a token does: a refusal names such an audience by its keys alone
// (writerAudienceNamed).
const tokenRunWriterAudience = "//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/writer-0a1b2c3d4e5f/providers/example-cluster"

// writerAudienceRefusal is the loader's answer to a writer_audience of another form than a
// provider's full resource name. It spells the whole rule out, the gcp- prefix Google keeps for
// itself included, so a refusal of a pool or provider id that starts with it says why.
func writerAudienceRefusal(_ string) string {
	return "runtime.kubernetes.session_database.writer_audience must be a workload identity provider's full resource name," +
		" //iam.googleapis.com/projects/<project number>/locations/global/workloadIdentityPools/<pool id>/providers/<provider id>," +
		" each id 4 to 32 characters of a-z, 0-9 and - that does not start with gcp-"
}

// brokerAudienceRefusal is the loader's answer to a writer_audience that is the broker's audience
// member (audience or exchange_audience): every role of a pod reads the broker's tokens.
func brokerAudienceRefusal(member string) string {
	return "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets." + member +
		" (both " + testWriterAudience + "): the broker's tokens are mounted where every role of a pod reads them, and the writer token is the launcher's alone"
}

// brokerHTTPSAudienceRefusal is the loader's answer to a writer_audience whose https: form is the
// broker's audience member: a provider whose allowed audiences are empty takes a token of that
// form as one of the writer audience itself.
func brokerHTTPSAudienceRefusal(member string) string {
	return "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets." + member +
		" (https:" + testWriterAudience + "), which a provider whose allowed audiences are empty takes as the same audience, its full resource name with the https: prefix:" +
		" the broker's tokens are mounted where every role of a pod reads them, and the writer token is the launcher's alone"
}

// `legion config check` (LoadForValidation) and the daemon's boot (Load) refuse the same
// writer_audience files with the same words, so no file the check passes fails the boot and no
// file the boot would refuse passes the check. Refused are: the member without
// `impersonate_service_account`, since the writer token signs in only by impersonating that
// account; a value that is not a provider's full resource name, a pool id that starts with
// Google's reserved `gcp-` among them; a blank value; the member under `postgres`, where
// `session_database` as a whole is inert and refused; a value that is the broker's `audience` or
// `exchange_audience`, whose tokens every role of a pod reads; a value that an operator's
// projected pod token carries, which every pod carries and a volume_mounts entry shows to every
// role of the pod, its refusal naming the volume and the source that carry it; and a value whose
// https: form is the audience of any of those tokens, which a provider whose allowed audiences are
// empty takes as the writer audience itself. A value whose pool id holds a token's run is named by
// the two keys alone. The App keys are commands that fail, so a boot load that got past the
// session store would fail on them instead.
func TestConfigCheckAndTheBootLoadRefuseAWriterAudienceWithoutTheAccountOrOfAnotherForm(t *testing.T) {
	const database = "{instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam"
	const account = ", impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com"
	for _, tc := range []struct {
		name, body, want string
	}{
		{
			name: "without impersonate_service_account",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + ", writer_audience: \"" + testWriterAudience + "\"}\n"),
			want: "runtime.kubernetes.session_database.writer_audience needs runtime.kubernetes.session_database.impersonate_service_account:" +
				" the writer token signs in to Cloud SQL only by impersonating that service account",
		},
		{
			name: "the pool's name, not the provider's",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account +
				", writer_audience: \"//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/legion-session-writer\"}\n"),
			want: writerAudienceRefusal("//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/legion-session-writer"),
		},
		{
			name: "a trailing slash",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "/\"}\n"),
			want: writerAudienceRefusal(testWriterAudience + "/"),
		},
		{
			name: "the project's id in place of its number",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account +
				", writer_audience: \"//iam.googleapis.com/projects/example-project/locations/global/workloadIdentityPools/legion-session-writer/providers/example-cluster\"}\n"),
			want: writerAudienceRefusal("//iam.googleapis.com/projects/example-project/locations/global/workloadIdentityPools/legion-session-writer/providers/example-cluster"),
		},
		{
			name: "the STS URL's scheme in front",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"https:" + testWriterAudience + "\"}\n"),
			want: writerAudienceRefusal("https:" + testWriterAudience),
		},
		{
			name: "a pool id that starts with gcp-",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account +
				", writer_audience: \"//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/gcp-session-writer/providers/example-cluster\"}\n"),
			want: writerAudienceRefusal("//iam.googleapis.com/projects/123456789012/locations/global/workloadIdentityPools/gcp-session-writer/providers/example-cluster"),
		},
		{
			name: "of another form and without impersonate_service_account",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + ", writer_audience: legion-session-writer}\n"),
			want: writerAudienceRefusal("legion-session-writer"),
		},
		{
			name: "blank",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \" \"}\n"),
			want: "runtime.kubernetes.session_database.writer_audience must not be empty",
		},
		{
			name: "under postgres",
			body: withSessionStore("    session_store: postgres\n    session_dsn_secret: SESSION_DSN\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n"),
			want: "runtime.kubernetes.session_database is not used when runtime.kubernetes.session_store is postgres; remove it",
		},
		{
			name: "the broker's audience",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"" + testWriterAudience + "\"\n"),
			want: brokerAudienceRefusal("audience"),
		},
		{
			name: "the broker's exchange audience",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      exchange_audience: \"" + testWriterAudience + "\"\n"),
			want: brokerAudienceRefusal("exchange_audience"),
		},
		{
			name: "the https: form on the broker's audience",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"https:" + testWriterAudience + "\"\n"),
			want: brokerHTTPSAudienceRefusal("audience"),
		},
		{
			name: "the https: form on the broker's exchange audience",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      exchange_audience: \"https:" + testWriterAudience + "\"\n"),
			want: brokerHTTPSAudienceRefusal("exchange_audience"),
		},
		{
			name: "the broker's audience, of a pool id holding a token's run",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + tokenRunWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"" + tokenRunWriterAudience + "\"\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value):" +
				" the broker's tokens are mounted where every role of a pod reads them, and the writer token is the launcher's alone",
		},
		{
			name: "the https: form on the broker's audience, of a pool id holding a token's run",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + tokenRunWriterAudience + "\"}\n" +
				"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
				"      audience: \"https:" + tokenRunWriterAudience + "\"\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.agent_secrets.audience (its https: form)," +
				" which a provider whose allowed audiences are empty takes as the same audience, its full resource name with the https: prefix:" +
				" the broker's tokens are mounted where every role of a pod reads them, and the writer token is the launcher's alone",
		},
		{
			name: "an operator's pod token in a projected volume's first source",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    pod:\n      volumes:\n        - name: operator-token\n" +
				"          projected: {sources: [{service_account_token: {audience: \"" + testWriterAudience + "\", expiration_seconds: 3600, path: token}}]}\n" +
				"      volume_mounts:\n        - {volume: operator-token, mount_path: /var/run/operator}\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.audience" +
				" (both " + testWriterAudience + "): every pod carries the operator's pod volumes, and a volume_mounts entry shows one to every role of the pod," +
				" and the writer token is the launcher's alone",
		},
		{
			name: "an operator's pod token in a projected volume's second source",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    pod:\n      volumes:\n        - name: operator-tokens\n" +
				"          projected: {sources: [{service_account_token: {audience: model-gateway.example.com, path: gateway}}," +
				" {service_account_token: {audience: \"" + testWriterAudience + "\", path: writer}}]}\n" +
				"      volume_mounts:\n        - {volume: operator-tokens, mount_path: /var/run/operator}\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.pod.volumes[0].projected.sources[1].service_account_token.audience" +
				" (both " + testWriterAudience + "): every pod carries the operator's pod volumes, and a volume_mounts entry shows one to every role of the pod," +
				" and the writer token is the launcher's alone",
		},
		{
			// A volume no volume_mounts entry names is refused all the same: every pod carries it,
			// and one later mount would show it to every role.
			name: "an operator's pod token in a volume no mount names",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    pod:\n      volumes:\n        - name: operator-token\n" +
				"          projected: {sources: [{service_account_token: {audience: \"" + testWriterAudience + "\", expiration_seconds: 3600, path: token}}]}\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.audience" +
				" (both " + testWriterAudience + "): every pod carries the operator's pod volumes, and a volume_mounts entry shows one to every role of the pod," +
				" and the writer token is the launcher's alone",
		},
		{
			name: "the https: form on an operator's pod token",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: " + database + account + ", writer_audience: \"" + testWriterAudience + "\"}\n" +
				"    pod:\n      volumes:\n        - name: operator-token\n" +
				"          projected: {sources: [{service_account_token: {audience: \"https:" + testWriterAudience + "\", expiration_seconds: 3600, path: token}}]}\n" +
				"      volume_mounts:\n        - {volume: operator-token, mount_path: /var/run/operator}\n"),
			want: "runtime.kubernetes.session_database.writer_audience must differ from runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.audience" +
				" (https:" + testWriterAudience + "), which a provider whose allowed audiences are empty takes as the same audience, its full resource name with the https: prefix:" +
				" every pod carries the operator's pod volumes, and a volume_mounts entry shows one to every role of the pod, and the writer token is the launcher's alone",
		},
	} {
		for _, loader := range []struct {
			name string
			load func(string, func(string) string) (Config, error)
		}{{"LoadForValidation", LoadForValidation}, {"Load", Load}} {
			t.Run(tc.name+"/"+loader.name, func(t *testing.T) {
				_, err := loader.load(writeConfigFile(t, tc.body), noEnv)
				if err == nil || err.Error() != tc.want {
					t.Fatalf("%s error =\n%v\nwant\n%q", loader.name, err, tc.want)
				}
			})
		}
	}
}

// A writer_audience that neither the broker's tokens nor an operator's pod token carries, in its
// own form or its https: form, passes `legion config check`: here the broker's audience is its own
// URL and the operator's projected token is a model gateway's. So each refusal of a role-readable
// token in TestConfigCheckAndTheBootLoadRefuseAWriterAudienceWithoutTheAccountOrOfAnotherForm is
// the audience's alone, not the broker's block's or the operator's volume's.
func TestConfigCheckTakesAWriterAudienceThatNoRoleReadableTokenCarries(t *testing.T) {
	body := withSessionStore("    session_store: cloudsql-iam\n" +
		"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions," +
		" user: legion-sessions@example-project.iam, impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com," +
		" writer_audience: \"" + testWriterAudience + "\"}\n" +
		"    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile +
		"      audience: \"https://secrets.internal.example\"\n" +
		"    pod:\n      volumes:\n        - name: operator-token\n" +
		"          projected: {sources: [{service_account_token: {audience: model-gateway.example.com, expiration_seconds: 3600, path: token}}]}\n" +
		"      volume_mounts:\n        - {volume: operator-token, mount_path: /var/run/operator}\n")
	if _, err := LoadForValidation(writeConfigFile(t, body), noEnv); err != nil {
		t.Fatalf("LoadForValidation of the file with the broker's and the operator's tokens of other audiences: %v", err)
	}
}

func TestLoadForValidationRefusesUnderKubernetes(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want string
		// contains is set where want is a part of the refusal and not all of it: the refusal must
		// hold want, and its other words are free.
		contains bool
	}{
		{
			name: "the kubernetes scalar with no block",
			body: kubernetesWith(kubernetesFile[strings.Index(kubernetesFile, "runtime:"):], "runtime: kubernetes\n"),
			want: "runtime.kubernetes is required when runtime is kubernetes",
		},
		{
			name: "the block is not a mapping",
			body: kubernetesWith(kubernetesFile[strings.Index(kubernetesFile, "runtime:"):], "runtime: {kubernetes: legion}\n"),
			want: "runtime.kubernetes must be a mapping",
		},
		{
			name: "an unknown member",
			body: kubernetesFile + "    frobnicate: 1\n",
			want: "unknown key runtime.kubernetes.frobnicate",
		},
		{
			name: "the removed gateway block",
			body: kubernetesFile + "    gateway:\n      url: https://middleman.internal.example\n      audience: operator-audience\n      service_account: legion-worker\n      token_expiry_seconds: 600\n",
			want: "runtime.kubernetes.gateway was removed (LEGION-270): configure pods with runtime.kubernetes.pod (docs/kubernetes.md, Operator configuration)",
		},
		{
			name: "a member named twice",
			body: kubernetesFile + "    namespace: other\n",
			want: "runtime.kubernetes names namespace twice",
		},
		{
			// A file on the daemon's disk reaches no pod: under kubernetes a provider key is a key of
			// the providers Secret every pod mounts.
			name: "a provider key naming a file",
			body: kubernetesFile + "provider_keys: {GEMINI_API_KEY: \"file:/SUAMADEUPPASTEDSEEDSHAPE0123456789ABCDEFGHIJKLMNOPQRSTUV\"}\n",
			want: "provider_keys.GEMINI_API_KEY names a file, which only runtime tmux reads: under runtime kubernetes a provider key is a key of the providers Secret",
		},
		{
			name: "namespace absent",
			body: kubernetesWith("    namespace: legion\n", ""),
			want: "runtime.kubernetes.namespace is required",
		},
		{
			name: "namespace blank",
			body: kubernetesWith("    namespace: legion\n", "    namespace: \"\"\n"),
			want: "runtime.kubernetes.namespace must not be empty",
		},
		{
			name: "image absent",
			body: kubernetesWith("    image: "+workerImage+"\n", ""),
			want: "runtime.kubernetes.image is required",
		},
		{
			name: "image by tag",
			body: kubernetesWith(workerImage, "ghcr.io/cybermonklabs/legion-worker:latest"),
			want: "runtime.kubernetes.image must be pinned by digest (@sha256:…)",
		},
		{
			name: "image with a short digest",
			body: kubernetesWith(workerImage, "ghcr.io/cybermonklabs/legion-worker@sha256:0"),
			want: "runtime.kubernetes.image must be pinned by digest (@sha256:…)",
		},
		{
			name: "storage_class absent",
			body: kubernetesWith("    storage_class: gp2\n", ""),
			want: "runtime.kubernetes.storage_class is required: the cluster has no default storage class for the issue volumes",
		},
		{
			name: "issue_volume not a quantity",
			body: kubernetesFile + "    issue_volume: twenty gigs\n",
			want: "runtime.kubernetes.issue_volume must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			// The runtime reads a zero volume as "use the default", so zero would be a silent 50Gi.
			name: "issue_volume zero",
			body: kubernetesFile + "    issue_volume: 0\n",
			want: "runtime.kubernetes.issue_volume must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "setup a string",
			body: kubernetesFile + "    setup: omp plugin install agent-skills\n",
			want: "runtime.kubernetes.setup must be an array of non-empty strings",
		},
		{
			name: "setup a mapping",
			body: kubernetesFile + "    setup: {command: omp}\n",
			want: "runtime.kubernetes.setup must be an array of non-empty strings",
		},
		{
			name: "setup a word that is no string",
			body: kubernetesFile + "    setup: [omp, 3]\n",
			want: "runtime.kubernetes.setup must be an array of non-empty strings",
		},
		{
			name: "setup an empty word",
			body: kubernetesFile + "    setup: [omp, \"\"]\n",
			want: "runtime.kubernetes.setup must be an array of non-empty strings",
		},
		{
			name: "setup naming no command",
			body: kubernetesFile + "    setup: []\n",
			want: "runtime.kubernetes.setup must name a command: leave it out to run none",
		},
		{
			name: "test_postgres a string",
			body: kubernetesFile + "    test_postgres: yes please\n",
			want: "runtime.kubernetes.test_postgres must be true or false",
		},
		{
			name: "test_postgres a mapping",
			body: kubernetesFile + "    test_postgres: {on: true}\n",
			want: "runtime.kubernetes.test_postgres must be true or false",
		},
		{
			name: "repository_cache volume zero",
			body: kubernetesFile + "    repository_cache: {volume: 0}\n",
			want: "runtime.kubernetes.repository_cache.volume must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "repository_cache retain_hours zero",
			body: kubernetesFile + "    repository_cache: {retain_hours: 0}\n",
			want: "runtime.kubernetes.repository_cache.retain_hours must be a positive integer",
		},
		{
			name: "repository_cache refresh_minutes zero",
			body: kubernetesFile + "    repository_cache: {refresh_minutes: 0}\n",
			want: "runtime.kubernetes.repository_cache.refresh_minutes must be a positive integer",
		},
		{
			name: "repository_cache an unknown member",
			body: kubernetesFile + "    repository_cache: {size: 20Gi}\n",
			want: "unknown key runtime.kubernetes.repository_cache.size",
		},
		{
			name: "repository_cache not a mapping",
			body: kubernetesFile + "    repository_cache: 20Gi\n",
			want: "runtime.kubernetes.repository_cache must be a mapping",
		},
		{
			name: "repository_cache ephemeral storage request past its limit",
			body: kubernetesFile + "    repository_cache: {resources: {ephemeral_storage: 1Gi, ephemeral_storage_request: 2Gi}}\n",
			want: "runtime.kubernetes.repository_cache.resources.ephemeral_storage_request 2Gi exceeds ephemeral_storage 1Gi",
		},
		{
			name: "repository_cache memory request past its limit",
			body: kubernetesFile + "    repository_cache: {resources: {memory: 4Gi, memory_request: 8Gi}}\n",
			want: "runtime.kubernetes.repository_cache.resources.memory_request 8Gi exceeds memory 4Gi",
		},
		{
			name: "repository_cache cpu request past the default limit",
			body: kubernetesFile + "    repository_cache: {resources: {cpu_request: \"2\"}}\n",
			want: "runtime.kubernetes.repository_cache.resources.cpu_request 2 exceeds cpu 1",
		},
		{
			// The tree-volume layout's key (LEGION-632): refused naming the key that replaced it, not
			// as a generic unknown key, so `legion config check` says what to edit.
			name: "the tree-volume layout's tree_volume",
			body: kubernetesFile + "    tree_volume: 30Gi\n",
			want: "runtime.kubernetes.tree_volume is now issue_volume: one volume per issue",
		},
		{
			name: "kubeconfig blank",
			body: kubernetesFile + "    kubeconfig: \"\"\n",
			want: "runtime.kubernetes.kubeconfig must not be empty",
		},
		{
			name: "context blank",
			body: kubernetesFile + "    kubeconfig: /home/legion/.kube/config\n    context: \" \"\n",
			want: "runtime.kubernetes.context must not be empty",
		},
		{
			name: "context without a kubeconfig",
			body: kubernetesFile + "    context: legion-daemon@example\n",
			want: "runtime.kubernetes.context names a kubeconfig context, so it requires runtime.kubernetes.kubeconfig",
		},
		{
			name: "scheduling not a mapping",
			body: kubernetesFile + "    scheduling: [legion]\n",
			want: "runtime.kubernetes.scheduling must be a mapping",
		},
		{
			name: "an unknown scheduling member",
			body: kubernetesFile + "    scheduling: {affinity: {}}\n",
			want: "unknown key runtime.kubernetes.scheduling.affinity",
		},
		{
			name: "node_selector not a mapping",
			body: kubernetesFile + "    scheduling: {node_selector: [legion]}\n",
			want: "runtime.kubernetes.scheduling.node_selector must be a mapping of strings",
		},
		{
			name:     "node_selector setting the Legion pool",
			body:     kubernetesFile + "    scheduling: {node_selector: {legion.dev/pool: other}}\n",
			want:     "legion.dev/pool",
			contains: true,
		},
		{
			name: "tolerations not an array",
			body: kubernetesFile + "    scheduling: {tolerations: {key: spot}}\n",
			want: "runtime.kubernetes.scheduling.tolerations must be an array",
		},
		{
			name: "a toleration that is not a mapping",
			body: kubernetesFile + "    scheduling: {tolerations: [spot]}\n",
			want: "runtime.kubernetes.scheduling.tolerations[0] must be a mapping",
		},
		{
			// A camelCase name is no key of the grammar, so it is named by its line.
			name: "a toleration with an unknown member",
			body: kubernetesFile + "    scheduling: {tolerations: [{key: spot, operator: Exists, effect: NoSchedule, tolerationSeconds: 5}]}\n",
			want: "unknown key at line 24 under runtime.kubernetes.scheduling.tolerations[0], whose name has no key's shape (lower-case letters, digits and _, from a letter, 40 at most, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits)",
		},
		{
			name: "a toleration with no key",
			body: kubernetesFile + "    scheduling: {tolerations: [{operator: Exists, effect: NoSchedule}]}\n",
			want: "runtime.kubernetes.scheduling.tolerations[0].key must not be empty",
		},
		{
			name: "a toleration with an unknown operator",
			body: kubernetesFile + "    scheduling: {tolerations: [{key: spot, operator: In, effect: NoSchedule}]}\n",
			want: "runtime.kubernetes.scheduling.tolerations[0].operator must be Equal or Exists",
		},
		{
			name: "a toleration with an unknown effect",
			body: kubernetesFile + "    scheduling: {tolerations: [{key: spot, operator: Exists, effect: Evict}]}\n",
			want: "runtime.kubernetes.scheduling.tolerations[0].effect must be NoSchedule, NoExecute, or PreferNoSchedule",
		},
		{
			name: "a toleration with a value under Exists",
			body: kubernetesFile + "    scheduling: {tolerations: [{key: spot, operator: Exists, value: yes, effect: NoSchedule}]}\n",
			want: "runtime.kubernetes.scheduling.tolerations[0].value must be omitted with operator Exists",
		},
		{
			name: "priority_class blank",
			body: kubernetesFile + "    scheduling: {priority_class: \"\"}\n",
			want: "runtime.kubernetes.scheduling.priority_class must not be empty",
		},
		{
			name: "resources not a mapping",
			body: kubernetesFile + "    resources: [issue]\n",
			want: "runtime.kubernetes.resources must be a mapping of issue and controller to each pod's cpu and memory reservation",
		},
		{
			// The TypeScript daemon's resource profiles are no pod.
			name: "resources keyed by a profile",
			body: kubernetesFile + "    resources: {small: {cpu: 500m}}\n",
			want: `runtime.kubernetes.resources key "small" must be issue or controller`,
		},
		{
			name: "a pod named twice",
			body: kubernetesFile + "    resources: {issue: {}, issue: {}}\n",
			want: "runtime.kubernetes.resources names issue twice",
		},
		{
			name: "a pod's resources not a mapping",
			body: kubernetesFile + "    resources: {issue: 500m}\n",
			want: "runtime.kubernetes.resources.issue must be a mapping of cpu and memory",
		},
		{
			name: "a pod's resources with an unknown member",
			body: kubernetesFile + "    resources: {issue: {claims: {}}}\n",
			want: "unknown key runtime.kubernetes.resources.issue.claims",
		},
		{
			// The earlier shape's nested mappings (LEGION-632): each refused naming the one
			// reservation that replaced them, never as a generic unknown key.
			name: "a pod's requests mapping",
			body: kubernetesFile + "    resources: {issue: {requests: {cpu: 500m, memory: 1Gi}}}\n",
			want: "runtime.kubernetes.resources.issue.requests is gone: a reservation is its cpu and memory limits, with cpu_request and memory_request below them where set",
		},
		{
			name: "a pod's limits mapping",
			body: kubernetesFile + "    resources: {controller: {cpu: 500m, limits: {memory: 2Gi}}}\ncontroller: daemon\n",
			want: "runtime.kubernetes.resources.controller.limits is gone: a reservation is its cpu and memory limits, with cpu_request and memory_request below them where set",
		},
		{
			// The settled request is held to the settled limit, whichever side the file set.
			name: "an ephemeral_storage_request past its ephemeral_storage",
			body: kubernetesFile + "    resources: {issue: {ephemeral_storage_request: 81Gi}}\n",
			want: "runtime.kubernetes.resources.issue.ephemeral_storage_request 81Gi exceeds ephemeral_storage 80Gi",
		},
		{
			name: "an ephemeral_storage_request past the ephemeral_storage set beside it",
			body: kubernetesFile + "    resources: {issue: {ephemeral_storage: 10Gi, ephemeral_storage_request: 11Gi}}\n",
			want: "runtime.kubernetes.resources.issue.ephemeral_storage_request 11Gi exceeds ephemeral_storage 10Gi",
		},
		{
			name: "an ephemeral_storage that is no quantity",
			body: kubernetesFile + "    resources: {issue: {ephemeral_storage: lots}}\n",
			want: "runtime.kubernetes.resources.issue.ephemeral_storage must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "a zero ephemeral_storage_request",
			body: kubernetesFile + "    resources: {issue: {ephemeral_storage_request: 0}}\n",
			want: "runtime.kubernetes.resources.issue.ephemeral_storage_request must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "a quantity that is not one",
			body: kubernetesFile + "    resources: {issue: {memory: lots}}\n",
			want: "runtime.kubernetes.resources.issue.memory must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "a negative quantity",
			body: kubernetesFile + "    resources: {issue: {cpu: -1}}\n",
			want: "runtime.kubernetes.resources.issue.cpu must be a positive Kubernetes quantity (e.g. 20Gi or 500m)",
		},
		{
			name: "the TypeScript role_profiles",
			body: kubernetesFile + "    role_profiles: {tester: large}\n",
			want: "unknown key runtime.kubernetes.role_profiles: an issue pod's reservation is runtime.kubernetes.resources.issue, its cpu and memory limits with optional lower cpu_request and memory_request, and a field absent there takes the daemon's default",
		},
		{
			name: "skills_repository naming a repository",
			body: kubernetesFile + "    skills_repository: acme/agent-skills\n",
			want: "runtime.kubernetes.skills_repository was removed: a role installs its skills with Oh My Pi's own commands in runtime.kubernetes.setup (docs/kubernetes.md, Configuration); delete the key",
		},
		{
			// describedMembers leaves a null member out, so the key written with no value is
			// refused too, rather than read as unset.
			name: "skills_repository with no value",
			body: kubernetesFile + "    skills_repository:\n",
			want: "runtime.kubernetes.skills_repository was removed: a role installs its skills with Oh My Pi's own commands in runtime.kubernetes.setup (docs/kubernetes.md, Configuration); delete the key",
		},
		{
			name: "session_store omitted",
			body: withSessionStore(""),
			want: sessionStoreRefusal,
		},
		{
			name: "session_store pvc, whose file sessions die with the pod's disk",
			body: kubernetesWith("    session_store: postgres\n", "    session_store: pvc\n"),
			want: sessionStoreRefusal,
		},
		{
			name: "session_store none of the two it takes, told neither pvc nor its own name",
			body: kubernetesWith("    session_store: postgres\n", "    session_store: s3\n"),
			want: "runtime.kubernetes.session_store must be 'postgres' or 'cloudsql-iam'",
		},
		{
			name: "session_store postgres without its key",
			body: kubernetesWith("    session_dsn_secret: SESSION_DSN\n", ""),
			want: "runtime.kubernetes.session_dsn_secret is required with runtime.kubernetes.session_store postgres: the key of the providers Secret that holds the session database's postgres:// URL",
		},
		{
			name: "session_store postgres with an empty key",
			body: kubernetesWith("    session_dsn_secret: SESSION_DSN\n", "    session_dsn_secret: \"\"\n"),
			want: "runtime.kubernetes.session_dsn_secret must not be empty",
		},
		{
			name: "session_store postgres with a key no Secret can hold",
			body: kubernetesWith("    session_dsn_secret: SESSION_DSN\n", "    session_dsn_secret: sessions/dsn\n"),
			want: `runtime.kubernetes.session_dsn_secret is not a Secret data key ([-._a-zA-Z0-9]+)`,
		},
		{
			// A DSN pasted where the key's name goes, its made-up password among it: the refusal
			// names the key alone and quotes none of the value.
			name: "session_store postgres with a DSN where its key goes",
			body: kubernetesWith("    session_dsn_secret: SESSION_DSN\n",
				"    session_dsn_secret: \""+(&url.URL{Scheme: "postgres", User: url.UserPassword("legion", "madeUpSessionPassword"), Host: "db.internal.example:5432", Path: "/sessions"}).String()+"\"\n"),
			want: `runtime.kubernetes.session_dsn_secret is not a Secret data key ([-._a-zA-Z0-9]+)`,
		},
		{
			name: "session_database with the postgres store",
			body: kubernetesFile + "    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam}\n",
			want: "runtime.kubernetes.session_database is not used when runtime.kubernetes.session_store is postgres; remove it",
		},
		{
			name: "session_dsn_secret with the cloudsql-iam store",
			body: kubernetesWith("    session_store: postgres\n", "    session_store: cloudsql-iam\n") +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam}\n",
			want: "runtime.kubernetes.session_dsn_secret is not used when runtime.kubernetes.session_store is cloudsql-iam; remove it",
		},
		{
			name: "session_store cloudsql-iam without its database",
			body: withSessionStore("    session_store: cloudsql-iam\n"),
			want: "runtime.kubernetes.session_database is required with runtime.kubernetes.session_store cloudsql-iam: the Cloud SQL instance, the database in it, and the IAM login each pod signs in as",
		},
		{
			name: "session_database that is no mapping",
			body: withSessionStore("    session_store: cloudsql-iam\n    session_database: example-project:us-central1:example-instance\n"),
			want: "runtime.kubernetes.session_database must be a mapping",
		},
		{
			name: "session_database naming a member it does not model",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam, port: 5432}\n"),
			want: "unknown key runtime.kubernetes.session_database.port",
		},
		{
			name: "session_database without its instance",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: "runtime.kubernetes.session_database.instance is required: the Cloud SQL instance the pod's session proxy dials",
		},
		{
			name: "session_database with an empty database",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: \"\", user: legion-sessions@example-project.iam}\n"),
			want: "runtime.kubernetes.session_database.name must not be empty",
		},
		{
			name: "session_database without its login",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions}\n"),
			want: "runtime.kubernetes.session_database.user is required: the IAM login each pod signs in as",
		},
		{
			name: "session_database with an instance that is no connection name",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-instance, name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project`,
		},
		{
			name: "session_database with an instance missing a segment",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: \"example-project::example-instance\", name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project`,
		},
		{
			name: "session_database with an instance led by whitespace",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: \" example-project:us-central1:example-instance\", name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project`,
		},
		{
			// A key=value DSN pasted where the connection name goes: no "@", "/" or "?", so it
			// reaches the shape check, whose refusal names the key alone. The password is made up.
			name: "session_database with a key=value DSN where the instance goes",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: \"host=db user=legion password=madeUpKvPassword0123\", name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project`,
		},
		{
			// A DSN pasted where the connection name goes, its made-up password among three ":",
			// which ValidInstance would read as domain:project:region:instance: refused by the key
			// alone, quoting none of it.
			name: "session_database with a DSN where the instance goes",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: \"postgres://legion:" + "madeUpDsnPassword0123@db.internal.example:5432/sessions\", name: legion_sessions, user: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.instance must be the Cloud SQL instance's connection name, project:region:instance, or domain:project:region:instance for a domain-scoped project; it holds an "@", "/" or "?", as a DSN or a URL does`,
		},
		{
			name: "session_database impersonating the login form of a service account",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
				" impersonate_service_account: legion-sessions@example-project.iam}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			name: "session_database impersonating a person's email",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: someone@example.com," +
				" impersonate_service_account: someone@example.com}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			name: "session_database impersonating a bare name",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
				" impersonate_service_account: legion-sessions}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			// A key pasted where the account goes, made up: the refusal names the key alone.
			name: "session_database impersonating a pasted key",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
				" impersonate_service_account: madeUpPastedAccountKey0123456789}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			name: "session_database impersonating a service account in upper case",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: Legion-Sessions@example-project.iam," +
				" impersonate_service_account: Legion-Sessions@example-project.iam.gserviceaccount.com}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			name: "session_database impersonating a service account led by whitespace",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
				" impersonate_service_account: \" legion-sessions@example-project.iam.gserviceaccount.com\"}\n"),
			want: `runtime.kubernetes.session_database.impersonate_service_account must be a Google service account's email, such as <name>@<project>.iam.gserviceaccount.com`,
		},
		{
			name: "session_database impersonating a blank service account",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: legion-sessions@example-project.iam," +
				" impersonate_service_account: \"\"}\n"),
			want: "runtime.kubernetes.session_database.impersonate_service_account must not be empty",
		},
		{
			name: "session_database signing in as another login than the service account's",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: other@example-project.iam," +
				" impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com}\n"),
			want: `runtime.kubernetes.session_database.user must be "legion-sessions@example-project.iam": Cloud SQL's IAM login for the service account impersonate_service_account names is its email without .gserviceaccount.com`,
		},
		{
			// A made-up token pasted where the login goes: the refusal names the key and the login
			// the account takes, never the value.
			name: "session_database signing in as a pasted token",
			body: withSessionStore("    session_store: cloudsql-iam\n" +
				"    session_database: {instance: example-project:us-central1:example-instance, name: legion_sessions, user: madeUpPastedLoginToken0123456789," +
				" impersonate_service_account: legion-sessions@example-project.iam.gserviceaccount.com}\n"),
			want: `runtime.kubernetes.session_database.user must be "legion-sessions@example-project.iam": Cloud SQL's IAM login for the service account impersonate_service_account names is its email without .gserviceaccount.com`,
		},
		{
			name: "daemon_url empty",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370\n", "daemon_url: \"\"\n"),
			want: "daemon_url must be a valid URL",
		},
		{
			name: "daemon_url on loopback",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: http://127.0.0.1:13370"),
			want: "daemon_url http://127.0.0.1:13370 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "daemon_url on localhost",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: http://localhost:13370"),
			want: "daemon_url http://localhost:13370 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "daemon_url on localhost with the root's trailing dot",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: http://localhost.:13370"),
			want: "daemon_url http://localhost.:13370 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "envoy_url on IPv6 loopback",
			body: kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020", "envoy_url: http://[::1]:9020"),
			want: "envoy_url http://[::1]:9020 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "a nats_urls entry on loopback",
			body: kubernetesWith("nats_urls: [nats://nats.internal.example:4222]", "nats_urls: [nats://nats.internal.example:4222, nats://127.0.0.2:4222]"),
			want: "nats_urls nats://127.0.0.2:4222 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		// The refusal names the URL by its scheme and host: its userinfo is where these keys take a
		// credential, and `legion stop` prints this error as it is.
		{
			name: "a nats_urls entry on loopback with a password",
			body: kubernetesWith("nats_urls: [nats://nats.internal.example:4222]\n", withNATSPassword("madeUpNatsPassword", "127.0.0.2:4222")),
			want: "nats_urls nats://127.0.0.2:4222 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "envoy_url on loopback with a token as its user",
			body: kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020", "envoy_url: http://madeUpEnvoyToken@127.0.0.1:9020"),
			want: "envoy_url http://127.0.0.1:9020 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "dispatch_url on loopback",
			body: kubernetesWith("dispatch_url: https://dispatch.internal.example", "dispatch_url: http://127.0.0.1:8080"),
			want: "dispatch_url http://127.0.0.1:8080 names a loopback host, which in a pod is the pod itself; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "daemon_url unspecified",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: http://0.0.0.0:13370"),
			want: "daemon_url http://0.0.0.0:13370 names the unspecified address, which is no host a pod can dial; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "a nats_urls entry IPv6 unspecified",
			body: kubernetesWith("nats_urls: [nats://nats.internal.example:4222]", "nats_urls: [\"nats://[::]:4222\"]"),
			want: "nats_urls nats://[::]:4222 names the unspecified address, which is no host a pod can dial; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "bind on loopback",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 127.0.0.1"),
			want: "bind 127.0.0.1 is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://127.0.0.1:13371; bind the daemon host's own address when runtime is kubernetes",
		},
		{
			name: "bind on localhost with the root's trailing dot",
			body: kubernetesWith("bind: 10.0.0.5", "bind: localhost."),
			want: "bind localhost. is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://localhost.:13371; bind the daemon host's own address when runtime is kubernetes",
		},
		{
			name: "bind unspecified",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 0.0.0.0"),
			want: "bind 0.0.0.0 is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://0.0.0.0:13371; bind the daemon host's own address when runtime is kubernetes",
		},
		{
			name: "bind IPv6 unspecified",
			body: kubernetesWith("bind: 10.0.0.5", "bind: \"::\""),
			want: "bind :: is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://[::]:13371; bind the daemon host's own address when runtime is kubernetes",
		},
		{
			name: "advertise_host on loopback, bind unspecified",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 0.0.0.0\nadvertise_host: 127.0.0.1"),
			want: "advertise_host 127.0.0.1 is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://127.0.0.1:13371; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "advertise_host unspecified, bind unspecified",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 0.0.0.0\nadvertise_host: 0.0.0.0"),
			want: "advertise_host 0.0.0.0 is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://0.0.0.0:13371; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "advertise_host on localhost, bind unspecified",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 0.0.0.0\nadvertise_host: localhost"),
			want: "advertise_host localhost is not an address a pod can reach, and every pod's shim dials the worker stream at tcp://localhost:13371; name the host pods reach it at when runtime is kubernetes",
		},
		{
			name: "bind on loopback, advertise_host set",
			body: kubernetesWith("bind: 10.0.0.5", "bind: 127.0.0.1\nadvertise_host: legion-daemon-legsmoke.legion.svc"),
			want: "bind 127.0.0.1 is loopback, where no pod reaches the worker stream, whatever advertise_host names; bind 0.0.0.0 or the daemon host's own address when runtime is kubernetes",
		},
		{
			name: "daemon_url absent",
			body: kubernetesWith("daemon_url: http://10.0.0.5:13370\n", ""),
			want: "daemon_url is required when runtime is kubernetes: a pod cannot reach the daemon's loopback address",
		},
		{
			name: "envoy_url absent",
			body: kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020\n", ""),
			want: "envoy_url is required when runtime is kubernetes: a pod cannot reach the loopback listener it defaults to",
		},
		{
			name: "nats_urls absent",
			body: kubernetesWith("nats_urls: [nats://nats.internal.example:4222]\n", ""),
			want: "nats_urls is required when runtime is kubernetes: every pod's Envoy client connects to NATS",
		},
		{
			name: "nats_urls empty",
			body: kubernetesWith("nats_urls: [nats://nats.internal.example:4222]\n", "nats_urls: []\n"),
			want: "nats_urls is required when runtime is kubernetes: every pod's Envoy client connects to NATS",
		},
		{
			name: "envoy_token_file absent",
			body: kubernetesWith("envoy_token_file: /var/run/legion/ENVOY_TOKEN\n", ""),
			want: "envoy_token_file is required when runtime is kubernetes: every pod receives the Envoy bearer unless runtime.kubernetes.agent_secrets.exchange_audience is set, under which each pod's sessions trade their own broker token and the daemon presents its own",
		},
		{
			name: "operator_token_file absent",
			body: kubernetesWith("operator_token_file: /var/run/legion/OPERATOR_TOKEN\n", ""),
			want: "operator_token_file is required when runtime is kubernetes: legion claims presents this token, as legion controller start does under controller: operator",
		},
		{
			name: "dispatch_url absent",
			body: kubernetesWith("dispatch_url: https://dispatch.internal.example\n", ""),
			want: "dispatch_url is required when runtime is kubernetes: the workflow is what launches every pod",
		},
		{
			name: "github_apps absent",
			body: kubernetesWith(`github_apps:
  implement: { app_id: "1", private_key_command: "exit 1" }
  review: { app_id: "2", private_key_command: "exit 1" }
`, ""),
			want: "github_apps is required when runtime is kubernetes: every pod's workspace is cloned with the implement App's token",
		},
		{
			name: "projects absent",
			body: kubernetesWith("projects:\n  LEGSMOKE: {}\n", ""),
			want: "projects is required when runtime is kubernetes: every pod works one issue of one of the projects it names",
		},
		{
			name: "omp_invocation set",
			body: kubernetesFile + "omp_invocation: mise x github:acme/omp@1 -- omp\n",
			want: "omp_invocation is not used when runtime is kubernetes: every pod runs the worker image's Oh My Pi; remove omp_invocation",
		},
		{
			name: "omp_launch_prefix set",
			body: kubernetesFile + "omp_launch_prefix: [env, OMP_PROFILE=legion, --]\n",
			want: "omp_launch_prefix is not used when runtime is kubernetes: every pod runs the worker image's Oh My Pi; remove omp_launch_prefix",
		},
		{
			name: "worker_stop_timeout_seconds under the stop the pod's lease release needs",
			body: "worker_stop_timeout_seconds: 8\n" + kubernetesFile,
			want: "worker_stop_timeout_seconds must be at least 9 when runtime is kubernetes: a role's stop gives its agent 5s to exit, drains its output for 1s and waits 3s for the CodeGraph warm-up to release its lease (5s + 1s + 3s = 9s)",
		},
		{
			name: "the pod block is not a mapping",
			body: kubernetesFile + "    pod: [env]\n",
			want: "runtime.kubernetes.pod must be a mapping",
		},
		{
			name: "an unknown pod member",
			body: kubernetesFile + "    pod:\n      containers: []\n",
			want: "unknown key runtime.kubernetes.pod.containers",
		},
		{
			name: "pod env is not a mapping",
			body: kubernetesFile + "    pod:\n      env: [OPENAI_BASE_URL]\n",
			want: "runtime.kubernetes.pod.env must be a mapping of variable to value",
		},
		{
			name: "a pod variable that is no variable name",
			body: kubernetesFile + "    pod:\n      env: {1PASSWORD: vault}\n",
			want: `runtime.kubernetes.pod.env entry 1: its key must be an environment variable name (letters, digits, and underscores, not starting with a digit)`,
		},
		{
			// A credential pasted where a variable name goes, a made-up one: the refusal names the
			// entry by its position and quotes none of it.
			name: "a pod variable that is a credential pasted as its name",
			body: kubernetesFile + "    pod:\n      env: {OPENAI_BASE_URL: https://api.example, \"madeUp-pod-credential-0123456789\": x}\n",
			want: `runtime.kubernetes.pod.env entry 2: its key must be an environment variable name (letters, digits, and underscores, not starting with a digit)`,
		},
		{
			name: "a pod variable whose value is no string",
			body: kubernetesFile + "    pod:\n      env: {OPENAI_BASE_URL: {host: x}}\n",
			want: "runtime.kubernetes.pod.env entry 1: its value must be a string",
		},
		{
			// A credential made only of letters, digits and underscores passes the name rule; with
			// a list value the refusal names the entry by position and quotes none of it.
			name: "a pod variable with a token-shaped name and a list value",
			body: kubernetesFile + "    pod:\n      env: {OPENAI_BASE_URL: https://api.example, madeUp_pod_credential_0123456789: [x]}\n",
			want: "runtime.kubernetes.pod.env entry 2: its value must be a string",
		},
		{
			name: "a credential-shaped pod variable",
			body: kubernetesFile + "    pod:\n      env: {ANTHROPIC_API_KEY: sk-ant}\n",
			want: "runtime.kubernetes.pod.env entry 1 sets a credential-shaped variable: a credential comes from a Secret, so mount one with runtime.kubernetes.pod.volumes or name its key in provider_keys",
		},
		{
			name: "pod volumes are not a sequence",
			body: kubernetesFile + "    pod:\n      volumes: {creds: {}}\n",
			want: "runtime.kubernetes.pod.volumes must be an array",
		},
		{
			name: "a pod volume with no source",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds}]\n",
			want: "runtime.kubernetes.pod.volumes[0] must set exactly one of secret, config_map, projected, persistent_volume_claim, nfs",
		},
		{
			name: "a pod volume with two sources",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}, config_map: {name: b}}]\n",
			want: "runtime.kubernetes.pod.volumes[0] must set exactly one of secret, config_map, projected, persistent_volume_claim, nfs",
		},
		{
			name: "a pod volume naming a claim and an NFS export",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: {name: team-share}, nfs: {server: 10.0.0.2, path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0] must set exactly one of secret, config_map, projected, persistent_volume_claim, nfs",
		},
		{
			name: "a pod volume of another kind",
			body: kubernetesFile + "    pod:\n      volumes: [{name: scratch, empty_dir: {}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].empty_dir",
		},
		{
			name: "a host path, which Autopilot refuses",
			body: kubernetesFile + "    pod:\n      volumes: [{name: host, host_path: {path: /srv}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].host_path",
		},
		{
			name: "a claim with no name",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: {}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name is required",
		},
		{
			name: "a claim name no claim can have",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: {name: Team_Share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name is no PersistentVolumeClaim's name: a claim is named with lowercase letters, digits, '-' and '.', starting and ending with a letter or digit, in at most 253 characters`,
		},
		{
			name: "a claim name of a key's shape no claim can have",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: {name: team_share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].persistent_volume_claim.name "team_share" is no PersistentVolumeClaim's name: a claim is named with lowercase letters, digits, '-' and '.', starting and ending with a letter or digit, in at most 253 characters`,
		},
		{
			name: "a claim that sets read_only on the source",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: {name: team-share, read_only: true}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].persistent_volume_claim.read_only",
		},
		{
			name: "a claim that is not a mapping",
			body: kubernetesFile + "    pod:\n      volumes: [{name: share, persistent_volume_claim: team-share}]\n",
			want: "runtime.kubernetes.pod.volumes[0].persistent_volume_claim must be a mapping",
		},
		{
			name: "an NFS export with no server",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.server is required",
		},
		{
			name: "an NFS server given as a URL",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 'nfs://nas.internal.example', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			// A made-up user name and password in the URL: the refusal quotes none of the value.
			name: "an NFS server given as a URL with userinfo",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 'nfs://madeUpNfsUser0123:" + "madeUpNfsPassword0123@nas.internal.example', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server with a port",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 'nas.internal.example:2049', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server with the export in it",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: '10.0.0.2:/share', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server in brackets",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: '[fd00::2]', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server in inet_aton's octal form",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 010.0.0.2, path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server in inet_aton's short form",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 1.2.3, path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server in inet_aton's hexadecimal form",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 0x0a000002, path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets`,
		},
		{
			name: "an NFS server on the node's loopback",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 127.0.0.1, path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.server 127.0.0.1 is the node itself or no address: the node's kubelet mounts the share, so name the server's own address",
		},
		{
			name: "an NFS server named localhost",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: LOCALHOST, path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.server LOCALHOST is the node itself or no address: the node's kubelet mounts the share, so name the server's own address",
		},
		{
			name: "an NFS server named localhost with the root's trailing dot",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: localhost., path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or a DNS name, with no scheme, port, path or brackets",
		},
		{
			name: "an NFS server of no address",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: '::', path: /share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.server :: is the node itself or no address: the node's kubelet mounts the share, so name the server's own address",
		},
		{
			name: "an NFS server with a dotted capital I",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: \"nas.\u0130nternal.example\", path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or an ASCII DNS name; it holds a character that is not ASCII`,
		},
		{
			name: "an NFS server with a Kelvin sign",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: \"\u212Aube.example\", path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server must be an IP address or an ASCII DNS name; it holds a character that is not ASCII`,
		},
		{
			name: "an NFS server as an IPv4-mapped IPv6 address",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: '::ffff:10.0.0.2', path: /share}}]\n",
			want: `runtime.kubernetes.pod.volumes[0].nfs.server "::ffff:10.0.0.2" is an IPv4 address in IPv6 form, which the kubelet mounts unbracketed and mount.nfs cannot parse: write 10.0.0.2`,
		},
		{
			name: "an NFS export with no path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 10.0.0.2}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.path is required",
		},
		{
			name: "an NFS export path that is relative",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 10.0.0.2, path: share}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.path must be a clean absolute path",
		},
		{
			name: "an NFS export path that is not clean",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 10.0.0.2, path: /share/../etc}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].nfs.path must be a clean absolute path",
		},
		{
			name: "two volumes naming one claim",
			body: kubernetesFile + "    pod:\n      volumes: [{name: b, persistent_volume_claim: {name: team-share}}, {name: a, persistent_volume_claim: {name: team-share}}]\n",
			want: "runtime.kubernetes.pod.volumes[1].persistent_volume_claim.name team-share is the claim of runtime.kubernetes.pod.volumes[0] too: mount the one volume at each path (volume_mounts takes sub_path) instead of naming the claim twice",
		},
		{
			name: "an NFS export that sets read_only on the source",
			body: kubernetesFile + "    pod:\n      volumes: [{name: nas, nfs: {server: 10.0.0.2, path: /share, read_only: false}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].nfs.read_only",
		},
		{
			name: "a pod volume with no name",
			body: kubernetesFile + "    pod:\n      volumes: [{secret: {name: a}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].name is required",
		},
		{
			name: "a pod volume named twice",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}, {name: creds, config_map: {name: b}}]\n",
			want: "runtime.kubernetes.pod.volumes names creds twice",
		},
		{
			name: "a Secret volume with no Secret",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {items: [{key: a, path: a}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].secret.name is required",
		},
		{
			name: "an item with no path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: operator-config, config_map: {name: legion-operator, items: [{key: models.yml}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].config_map.items[0].path is required",
		},
		{
			name: "a default_mode written in decimal",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 440}}]\n",
			want: modeRefusal("secret", `"440"`),
		},
		{
			name: "a quoted default_mode written in decimal",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, config_map: {name: a, default_mode: \"288\"}}]\n",
			want: modeRefusal("config_map", `"288"`),
		},
		{
			name: "a default_mode above 0777",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 01000}}]\n",
			want: modeRefusal("secret", `"01000"`),
		},
		{
			name: "a default_mode with a digit octal lacks",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 0o448}}]\n",
			want: modeRefusal("secret", `"0o448"`),
		},
		{
			name: "a default_mode that is the octal prefix alone",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: \"0o\"}}]\n",
			want: modeRefusal("secret", `"0o"`),
		},
		{
			name: "a default_mode YAML reads as a float",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 08}}]\n",
			want: modeRefusal("secret", `"08"`),
		},
		{
			name: "a default_mode with a digit separator",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 0_440}}]\n",
			want: modeRefusal("secret", `"0_440"`),
		},
		{
			name: "a default_mode in hexadecimal",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: 0x120}}]\n",
			want: modeRefusal("secret", `"0x120"`),
		},
		{
			name: "a signed default_mode",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: -0440}}]\n",
			want: modeRefusal("secret", `"-0440"`),
		},
		{
			name: "a plus-signed default_mode",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: +0440}}]\n",
			want: modeRefusal("secret", `"+0440"`),
		},
		{
			name: "a default_mode that is a mapping",
			body: kubernetesFile + "    pod:\n      volumes: [{name: key, secret: {name: a, default_mode: {mode: 0440}}}]\n",
			want: modeRefusal("secret", "a mapping"),
		},
		{
			// Kubernetes sets the mode of a projected volume's files for the whole volume, never per
			// source, so a projected source takes no default_mode.
			name: "a default_mode on a projected source",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{secret: {name: a, default_mode: 0440}}]}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].projected.sources[0].secret.default_mode",
		},
		{
			name: "a projected volume with no sources",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: []}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].projected.sources must name at least one source",
		},
		{
			name: "a projected source of another kind",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{downward_api: {}}]}}]\n",
			want: "unknown key runtime.kubernetes.pod.volumes[0].projected.sources[0].downward_api",
		},
		{
			name: "a projected source of two kinds",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{secret: {name: a}, config_map: {name: b}}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].projected.sources[0] must set exactly one of service_account_token, secret, config_map",
		},
		{
			name: "a projected token with no path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{service_account_token: {audience: operator}}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.path is required",
		},
		{
			name: "a projected token that expires at once",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{service_account_token: {path: token, expiration_seconds: 0}}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.expiration_seconds must be a positive integer",
		},
		{
			name: "a projected token shorter than the API server issues",
			body: kubernetesFile + "    pod:\n      volumes: [{name: token, projected: {sources: [{service_account_token: {path: token, expiration_seconds: 599}}]}}]\n",
			want: "runtime.kubernetes.pod.volumes[0].projected.sources[0].service_account_token.expiration_seconds must be at least 600: the API server issues no projected token for less than 10 minutes",
		},
		{
			name: "a mount naming no volume",
			body: kubernetesFile + "    pod:\n      volume_mounts: [{volume: creds, mount_path: /etc/legion-operator}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[0].volume creds names no volume of runtime.kubernetes.pod.volumes",
		},
		{
			name: "a mount with no path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[0].mount_path is required",
		},
		{
			name: "a relative mount path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds, mount_path: etc/legion-operator}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[0].mount_path must be a clean absolute path",
		},
		{
			name: "a mount path that is not clean",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds, mount_path: /etc/x/../../var/run/legion/boot}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[0].mount_path must be a clean absolute path",
		},
		{
			name: "two mounts at one path",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}, {name: operator-config, config_map: {name: b}}]\n" +
				"      volume_mounts: [{volume: creds, mount_path: /etc/legion-operator}, {volume: operator-config, mount_path: /etc/legion-operator}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[1].mount_path /etc/legion-operator is also runtime.kubernetes.pod.volume_mounts[0]'s",
		},
		{
			name: "a mount's read_only is no boolean",
			body: kubernetesFile + "    pod:\n      volumes: [{name: creds, secret: {name: a}}]\n      volume_mounts: [{volume: creds, mount_path: /etc/legion-operator, read_only: sometimes}]\n",
			want: "runtime.kubernetes.pod.volume_mounts[0].read_only must be true or false",
		},
		{
			name: "a pod account in capitals with an underscore",
			body: kubernetesFile + "    pod: {service_account: Legion_Cache}\n",
			want: serviceAccountRefusal("runtime.kubernetes.pod.service_account"),
		},
		{
			name: "a pod account holding a slash",
			body: kubernetesFile + "    pod: {service_account: a/b}\n",
			want: serviceAccountRefusal("runtime.kubernetes.pod.service_account"),
		},
		{
			name: "a pod account past 253 characters",
			body: kubernetesFile + "    pod: {service_account: " + strings.Repeat("a", 300) + "}\n",
			want: serviceAccountRefusal("runtime.kubernetes.pod.service_account"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err == nil {
				t.Fatalf("LoadForValidation succeeded, want %q", tc.want)
			}
			switch {
			case tc.contains && !strings.Contains(err.Error(), tc.want):
				t.Errorf("LoadForValidation error =\n%q\nwant one holding\n%q", err.Error(), tc.want)
			case !tc.contains && err.Error() != tc.want:
				t.Errorf("LoadForValidation error =\n%q\nwant\n%q", err.Error(), tc.want)
			}
		})
	}
}

// The floor is shim.MinStopGrace exactly, and only a pod's: `worker_stop_timeout_seconds: 9` loads
// under `runtime: kubernetes`, and the tmux runtime, whose shims get neither --stop-grace nor
// --warm-codegraph, loads a smaller one as it always has.
func TestLoadForValidationAcceptsTheStopTimeoutFloorAndTmuxBelowIt(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want time.Duration
	}{
		{"kubernetes at the floor", "worker_stop_timeout_seconds: 9\n" + kubernetesFile, 9 * time.Second},
		{"tmux under it", minimalFile + "worker_stop_timeout_seconds: 8\n", 8 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatalf("LoadForValidation: %v", err)
			}
			if cfg.WorkerStopTimeout != tc.want {
				t.Errorf("WorkerStopTimeout = %s, want %s", cfg.WorkerStopTimeout, tc.want)
			}
		})
	}
}

// A pod's own IP changes on every restart, so a `runtime: kubernetes` daemon's bind is allowed to
// become a listen-only address (0.0.0.0 included) once advertise_host names the stable, pod-facing
// address instead — a Kubernetes Service's DNS name included, since openSupervision's shimAddress
// (internal/daemon/daemon.go) builds every pod's `--connect` from it and the listener's port, and
// sandbox.configure needs only a dialable host:port, never an IP.
func TestLoadForValidationAcceptsBindUnspecifiedWithAdvertiseHost(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesWith(
		"bind: 10.0.0.5",
		"bind: 0.0.0.0\nadvertise_host: legion-daemon-legsmoke.legion.svc",
	)), noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	if cfg.Bind != "0.0.0.0" {
		t.Errorf("Bind = %q, want 0.0.0.0: a listen-only address once advertise_host is set", cfg.Bind)
	}
	if cfg.AdvertiseHost != "legion-daemon-legsmoke.legion.svc" {
		t.Errorf("AdvertiseHost = %q, want the configured Service name", cfg.AdvertiseHost)
	}
}

// operatorRouteAudience is the audience the tests fill into the operator route's placeholder, as an
// operator and each live harness run fill in their gateway's.
const operatorRouteAudience = "operator-audience"

// operatorRouteAccount is the ServiceAccount the tests fill into the operator route's placeholder,
// as an operator and each live harness run fill in their own.
const operatorRouteAccount = "operator-account"

// operatorRoutePod is the operator route the Go live harnesses run on
// (deploy/kubernetes/operator-route/pod.yml), its token audience filled in with audience and its
// ServiceAccount with account, each when that one is not empty, so a test may leave either
// placeholder standing on its own. It is indented to sit under `runtime.kubernetes.pod`.
func operatorRoutePod(t *testing.T, audience, account string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "..", "deploy", "kubernetes", "operator-route", "pod.yml"))
	if err != nil {
		t.Fatal(err)
	}
	pod := string(raw)
	if audience != "" {
		pod = strings.ReplaceAll(pod, "${MODEL_TOKEN_AUDIENCE}", audience)
	}
	if account != "" {
		pod = strings.ReplaceAll(pod, "${POD_SERVICE_ACCOUNT}", account)
	}
	var indented strings.Builder
	for _, line := range strings.SplitAfter(pod, "\n") {
		if line != "" {
			indented.WriteString("      " + line)
		}
	}
	return indented.String()
}

// The operator route copied as it stands, its audience placeholder unfilled, is refused at config
// load: nothing expands the placeholder, and a pod carrying a token for its text would have every
// model call refused.
func TestLoadForValidationRefusesTheOperatorRouteWithItsAudienceUnfilled(t *testing.T) {
	_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    pod:\n"+operatorRoutePod(t, "", "")), noEnv)
	if err == nil || !strings.Contains(err.Error(), `.service_account_token.audience is an unfilled placeholder`) {
		t.Fatalf("LoadForValidation = %v, want the unfilled audience placeholder refused", err)
	}
}

// The sibling of the test above, and a pair rather than one test because readPod reads the volumes
// before the ServiceAccount: the unfilled audience is refused first, so only a route whose
// audience is filled ever reaches the account's own refusal. A copy taken as it stands with the
// gateway's audience put in, and the account placeholder left standing, is refused too: nothing
// expands the placeholder, and the API server admits no pod for an account that does not exist.
func TestLoadForValidationRefusesTheOperatorRouteWithItsAccountUnfilled(t *testing.T) {
	_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    pod:\n"+operatorRoutePod(t, operatorRouteAudience, "")), noEnv)
	if err == nil || !strings.Contains(err.Error(), `runtime.kubernetes.pod.service_account is an unfilled placeholder: put the ServiceAccount the pods run as in its place`) {
		t.Fatalf("LoadForValidation = %v, want the unfilled ServiceAccount placeholder refused", err)
	}
}

// A daemon outside the cluster, with placeholder hosts for Dispatch, the Envoy listener, and NATS,
// drives namespace legion from a private address through the restricted role's kubeconfig and
// context, with the gate off, a linger of 0.3 hours, and pods routed to middleman by the operator
// pod fixture. Its sessions are in the session database every `runtime: kubernetes` deployment
// names (session_store, session_dsn_secret). No node selector and no requests: the pool's floor
// sizes the node.
func TestLoadForValidationAcceptsAnOutOfClusterDaemonConfig(t *testing.T) {
	path := writeConfigFile(t, `project: LEGSMOKE
port: 13372
worker_stream_port: 13373
bind: 192.0.2.30
daemon_url: http://192.0.2.30:13372
postgres_dsn: postgres://legion:secret@127.0.0.1:5432/legion?sslmode=disable
state_dir: /tmp/stage4b/state
operator_token_file: /tmp/stage4b/operator-token
envoy_url: http://envoy-listener.internal.example:9020
envoy_token_file: /tmp/stage4b/envoy-token
nats_urls:
  - nats://nats.internal.example:4222
dispatch_url: https://dispatch.internal.example
dispatch_token_file: /tmp/stage4b/dispatch-token
projects:
  LEGSMOKE: {}
gates:
  design: off
admission_cap: 2
review_round_cap: 3
linger_hours: 0.3
instructions: /tmp/stage4b/instructions.md
github_apps:
  implement:
    app_id: "5341240"
    private_key_command: "agent-secrets LEGION_IMPLEMENT_APP_PRIVATE_KEY_B64 -- sh -c 'printf %s \"$LEGION_IMPLEMENT_APP_PRIVATE_KEY_B64\" | base64 -d'"
  review:
    app_id: "5341243"
    private_key_command: "agent-secrets GH_REVIEW_APP_PRIVATE_KEY_B64 -- sh -c 'printf %s \"$GH_REVIEW_APP_PRIVATE_KEY_B64\" | base64 -d'"
runtime:
  kubernetes:
    namespace: legion
    image: `+workerImage+`
    storage_class: gp2
    session_store: postgres
    session_dsn_secret: SESSION_DSN
    kubeconfig: /home/ubuntu/.kube/legion-daemon-production
    context: legion-daemon@example
    pod:
`+operatorRoutePod(t, operatorRouteAudience, operatorRouteAccount))

	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatalf("LoadForValidation: %v", err)
	}
	if cfg.Runtime.Name != "kubernetes" || cfg.Runtime.Kubernetes == nil {
		t.Fatalf("Runtime = %+v, want the kubernetes block", cfg.Runtime)
	}
	if cfg.Linger != 18*time.Minute || len(cfg.Gates.Design) != 0 || cfg.AdmissionCap != 2 {
		t.Errorf("Linger=%s Gates=%+v AdmissionCap=%d, want 18m, no gated step, 2", cfg.Linger, cfg.Gates, cfg.AdmissionCap)
	}
	if block := cfg.Runtime.Kubernetes; block.Context != "legion-daemon@example" || block.Resources != DefaultResources() || block.Scheduling.NodeSelector != nil {
		t.Errorf("kubernetes block = %+v, want the restricted context, both pods' default reservations, and no node selector", *block)
	}
	if pod := cfg.Runtime.Kubernetes.Pod; pod.ServiceAccount != operatorRouteAccount || len(pod.Volumes) != 2 || len(pod.VolumeMounts) != 3 ||
		pod.Env["PI_CONFIG_FILES"] != "/etc/legion-operator/overlay.yml" {
		t.Errorf("the operator pod settled as %+v, want the fixture's account, two volumes, three mounts, and its overlay", pod)
	}
}

// agentSecretsTokenFile is the token_file line every agent_secrets block in these tests carries.
const agentSecretsTokenFile = "      token_file: /var/run/legion/agent-secrets-token/token\n"

func TestAgentSecretsBlockSettlesWithDefaults(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+"    agent_secrets:\n      url: https://secrets.internal.example\n"+agentSecretsTokenFile)
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Runtime.Kubernetes.AgentSecrets
	want := &AgentSecretsConfig{
		URL: "https://secrets.internal.example", TokenFile: "/var/run/legion/agent-secrets-token/token", Audience: "cipher", TokenExpirySeconds: 3600,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("agent_secrets = %+v, want %+v", got, want)
	}
}

// A runtime.kubernetes.agent_secrets block that names no audience reads Cipher's, `cipher`, and
// `legion config reference` documents that default as the loader applies it.
func TestKubernetesAudienceDefaultsToCipher(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+"    agent_secrets:\n      url: https://secrets.internal.example\n"+agentSecretsTokenFile)
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Runtime.Kubernetes.AgentSecrets.Audience; got != "cipher" {
		t.Errorf("a block with no audience reads the audience %q, want cipher", got)
	}
	const key = agentSecretsKey + ".audience"
	var row *ConfigNestedKey
	for _, entry := range ConfigReference() {
		for i, nested := range entry.Nested {
			if nested.Path+"."+nested.Name == key {
				row = &entry.Nested[i]
			}
		}
	}
	switch {
	case row == nil:
		t.Errorf("the config reference has no row for %s", key)
	case row.Default != "`cipher`":
		t.Errorf("the config reference gives %s the default %q, want `cipher`", key, row.Default)
	}
}

func TestAgentSecretsBlockIsAbsentByDefault(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Runtime.Kubernetes.AgentSecrets != nil {
		t.Fatalf("agent_secrets = %+v without the block", cfg.Runtime.Kubernetes.AgentSecrets)
	}
}

func TestAgentSecretsBlockRefusals(t *testing.T) {
	const tf = agentSecretsTokenFile
	for name, tc := range map[string]struct{ block, want string }{
		"no url":            {"    agent_secrets:\n      audience: agent-secrets\n" + tf, "runtime.kubernetes.agent_secrets.url is required"},
		"url with a path":   {"    agent_secrets:\n      url: https://s/v1\n" + tf, "runtime.kubernetes.agent_secrets.url must be an absolute URL with no path"},
		"plain http remote": {"    agent_secrets:\n      url: http://secrets.example.com\n" + tf, "runtime.kubernetes.agent_secrets.url must use https unless the host is a loopback address"},
		// The daemon logs in with its own ServiceAccount token, so the block must say where the
		// kubelet projects it.
		"no token_file":       {"    agent_secrets:\n      url: https://s\n", "runtime.kubernetes.agent_secrets.token_file is required"},
		"relative token_file": {"    agent_secrets:\n      url: https://s\n      token_file: token\n", "runtime.kubernetes.agent_secrets.token_file must be an absolute path"},
		// A made-up token pasted where its path goes: the refusal is the whole text, so it holds
		// none of the token.
		"a token where token_file's path goes": {"    agent_secrets:\n      url: https://s\n      token_file: madeUpAgentSecretsToken0123\n", "runtime.kubernetes.agent_secrets.token_file must be an absolute path"},
		"expiry too long":                      {"    agent_secrets:\n      url: https://s\n" + tf + "      token_expiry_seconds: 7200\n", "runtime.kubernetes.agent_secrets.token_expiry_seconds must be between 600 and 3600"},
		"expiry too short":                     {"    agent_secrets:\n      url: https://s\n" + tf + "      token_expiry_seconds: 60\n", "runtime.kubernetes.agent_secrets.token_expiry_seconds must be between 600 and 3600"},
		"blank audience":                       {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: \"\"\n", "runtime.kubernetes.agent_secrets.audience must not be empty"},
		"unknown key":                          {"    agent_secrets:\n      url: https://s\n" + tf + "      token: abc\n", "unknown key runtime.kubernetes.agent_secrets.token"},
		// A launcher credential is never read off disk: the old key must fail loudly, never parse
		// as a silently-ignored unknown.
		"the removed launcher_token_file key": {"    agent_secrets:\n      url: https://s\n" + tf + "      launcher_token_file: x\n", "unknown key runtime.kubernetes.agent_secrets.launcher_token_file"},
		// No person approves the daemon's login, so it names no approver: a file that still sets
		// one is refused, naming the key and why.
		"the removed operator key": {"    agent_secrets:\n      url: https://s\n" + tf + "      operator: sjawhar\n",
			"runtime.kubernetes.agent_secrets.operator was removed (LEGION-664): the daemon logs in with its own ServiceAccount token (token_file), which no person approves, so it names no approver; delete the key"},
		"not a mapping": {"    agent_secrets: yes\n", "runtime.kubernetes.agent_secrets must be a mapping"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+tc.block), noEnv)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "madeUpAgentSecrets") {
				t.Fatalf("the refusal %q quotes the pasted token", err)
			}
		})
	}
}

// runtime.kubernetes.agent_secrets.exchange_audience is the audience of a second projected token
// every enrolled pod carries, the one the secrets broker's exchange trades for a broker token
// (BROKER_EXCHANGE_K8S_AUDIENCE). It lives inside the agent_secrets block, so a file that sets it
// and names no broker is refused for the broker it names none of; it may not be empty, and it may
// not be the enrollment's own audience, since the broker verifies the two at different routes and
// the cluster admits one projected volume per audience. Unset, the block settles as it did before
// the key existed.
func TestExchangeAudienceNeedsAgentSecrets(t *testing.T) {
	const tf = agentSecretsTokenFile
	for name, tc := range map[string]struct{ block, want string }{
		"no broker url":        {"    agent_secrets:\n" + tf + "      exchange_audience: legion-broker-exchange\n", "runtime.kubernetes.agent_secrets.url is required"},
		"blank":                {"    agent_secrets:\n      url: https://s\n" + tf + "      exchange_audience: \"\"\n", "runtime.kubernetes.agent_secrets.exchange_audience must not be empty"},
		"the default audience": {"    agent_secrets:\n      url: https://s\n" + tf + "      exchange_audience: cipher\n", "runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (both cipher)"},
		"the named audience": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: broker\n      exchange_audience: broker\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (both broker)"},
		// A shared audience is named only where it has an audience's shape: a key's, a Workload
		// Identity pool's whose project is a project id, or a writer audience's whose pool id and
		// provider id hold no token's run; any other is named by the two keys alone, a pool of a
		// project the pool's grammar takes that is no project id among them (capitals, or 31
		// characters), and a writer audience whose pool id holds a run of hex digits.
		"a named audience of a pool's shape": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: example-project.svc.id.goog\n      exchange_audience: example-project.svc.id.goog\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (both example-project.svc.id.goog)"},
		"a named audience of no audience's shape": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: legion-broker\n      exchange_audience: legion-broker\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)"},
		"a pool's audience whose project holds a capital": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: Example-project.svc.id.goog\n      exchange_audience: Example-project.svc.id.goog\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)"},
		"a pool's audience whose project is 31 characters": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: a-project-id-of-thirty-one-char.svc.id.goog\n      exchange_audience: a-project-id-of-thirty-one-char.svc.id.goog\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)"},
		"a named writer audience": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: \"" + testWriterAudience + "\"\n      exchange_audience: \"" + testWriterAudience + "\"\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (both " + testWriterAudience + ")"},
		"a writer audience whose pool id holds a token's run": {"    agent_secrets:\n      url: https://s\n" + tf + "      audience: \"" + tokenRunWriterAudience + "\"\n      exchange_audience: \"" + tokenRunWriterAudience + "\"\n",
			"runtime.kubernetes.agent_secrets.exchange_audience must differ from runtime.kubernetes.agent_secrets.audience (the two are one value)"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+tc.block), noEnv)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err %v, want %q", err, tc.want)
			}
		})
	}
	for name, tc := range map[string]struct{ block, want string }{
		"set":   {"      exchange_audience: legion-broker-exchange\n", "legion-broker-exchange"},
		"unset": {"", ""},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    agent_secrets:\n      url: https://secrets.internal.example\n"+tf+tc.block), noEnv)
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.Runtime.Kubernetes.AgentSecrets.ExchangeAudience; got != tc.want {
				t.Fatalf("agent_secrets.exchange_audience settled as %q, want %q", got, tc.want)
			}
		})
	}
}

// TestEnvoyTokenFileIsOptionalWithAgentSecrets: under runtime: kubernetes envoy_token_file may be
// left out only where runtime.kubernetes.agent_secrets sets exchange_audience, which gives every
// enrolled pod an identity its sessions trade for broker tokens of their own; the daemon then
// presents its own broker token to the listener, and no pod is handed the Envoy bearer. Without the
// block, or with a block that sets no exchange_audience, the file is required, since a pod would
// have no credential for the listener at all. A file that sets both keeps the bearer.
func TestEnvoyTokenFileIsOptionalWithAgentSecrets(t *testing.T) {
	const (
		bearer   = "envoy_token_file: /var/run/legion/ENVOY_TOKEN\n"
		exchange = "      exchange_audience: legion-broker-exchange\n"
		required = "envoy_token_file is required when runtime is kubernetes: every pod receives the Envoy bearer unless runtime.kubernetes.agent_secrets.exchange_audience is set"
	)
	block := "    agent_secrets:\n      url: https://secrets.internal.example\n" + agentSecretsTokenFile
	for name, body := range map[string]string{
		"no agent_secrets block":              kubernetesWith(bearer, ""),
		"agent_secrets, no exchange_audience": kubernetesWith(bearer, "") + block,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, body), noEnv)
			if err == nil || !strings.Contains(err.Error(), required) {
				t.Fatalf("err %v, want %q", err, required)
			}
		})
	}
	for name, tc := range map[string]struct {
		body, want string
		broker     bool
	}{
		"exchange_audience and no envoy_token_file": {kubernetesWith(bearer, "") + block + exchange, "", true},
		"exchange_audience and envoy_token_file":    {kubernetesFile + block + exchange, "/var/run/legion/ENVOY_TOKEN", false},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.EnvoyTokenFile != tc.want {
				t.Fatalf("envoy_token_file settled as %q, want %q", cfg.EnvoyTokenFile, tc.want)
			}
			if got := cfg.ListenerPresentsBrokerToken(); got != tc.broker {
				t.Fatalf("ListenerPresentsBrokerToken() = %v, want %v: the daemon presents its broker token to the listener exactly where it holds no Envoy bearer", got, tc.broker)
			}
		})
	}
	// A tmux daemon with no envoy_token_file has no pod identity to trade, and sends the listener
	// no credential.
	if (Config{Runtime: Runtime{Name: "tmux"}}).ListenerPresentsBrokerToken() {
		t.Fatal("a tmux daemon with no envoy_token_file presents a broker token to the listener; want none: it has no pod identity to trade")
	}
}

// TestAgentSecretsURLRefusalNamesNoCredential: a url carrying a user, a password, a query or a
// fragment is refused without echoing it.
func TestAgentSecretsURLRefusalNamesNoCredential(t *testing.T) {
	for _, raw := range []string{
		"https://tokuser9f3:hunter2pw@secrets.example",
		"https://secrets.example/?token=qtok77",
		"https://secrets.example/#qtok77",
		"https://tokuser9f3:hunter2pw%zz@secrets.example",
	} {
		_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    agent_secrets:\n      url: \""+raw+"\"\n"+agentSecretsTokenFile), noEnv)
		if err == nil || !strings.Contains(err.Error(), "agent_secrets.url must be an absolute URL") {
			t.Fatalf("url %q: err %v, want the url refused", raw, err)
		}
		for _, secret := range []string{"tokuser9f3", "hunter2pw", "qtok77"} {
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("url %q: refusal %q names %q", raw, err, secret)
			}
		}
	}
}

func TestLoopbackBrokerMayBePlainHTTP(t *testing.T) {
	for _, url := range []string{"http://127.0.0.1:13380", "http://LOCALHOST:13380"} {
		t.Run(url, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    agent_secrets:\n      url: "+url+"\n"+agentSecretsTokenFile), noEnv)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A mixed-case ASCII name passes: DNS names compare without regard to ASCII case.
func TestNFSServerMayBeMixedCaseASCII(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    pod:\n      volumes: [{name: nas, nfs: {server: NAS.Internal.Example, path: /share}}]\n"), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Runtime.Kubernetes.Pod.Volumes[0].NFS.Server; got != "NAS.Internal.Example" {
		t.Errorf("server = %q, want it as written", got)
	}
}

// A URL a pod is handed, and bind, are refused unless their host is ASCII: a pod's HTTP client maps
// a full-width name to localhost (UTS-46), past the loopback refusal. Each is named by its key
// alone, never the host: a host that is no ASCII name fits no grammar of its key.
func TestPodURLHostMustBeASCII(t *testing.T) {
	// A made-up password holding a bare "@", built here so no source line holds a URL with one.
	passwordAt := "legion:p" + "@"
	const notASCII = " must be an IP address or an ASCII DNS name; it holds a character that is not ASCII"
	for name, tc := range map[string]struct{ body, want string }{
		"daemon_url with a long s": {kubernetesWith("daemon_url: http://10.0.0.5:13370", "daemon_url: http://localho\u017Ft:13370"),
			"daemon_url host" + notASCII},
		"envoy_url full-width": {kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020", "envoy_url: http://\uFF4C\uFF4F\uFF43\uFF41\uFF4C\uFF48\uFF4F\uFF53\uFF54:9020"),
			"envoy_url host" + notASCII},
		"nats_urls with a Kelvin sign": {kubernetesWith("nats_urls: [nats://nats.internal.example:4222]", "nats_urls: [\"nats://\u212Aube.example:4222\"]"),
			"nats_urls host" + notASCII},
		"dispatch_url with a long s": {kubernetesWith("dispatch_url: https://dispatch.internal.example", "dispatch_url: https://localho\u017Ft"),
			"dispatch_url host" + notASCII},
		"bind with a Kelvin sign": {kubernetesWith("bind: 10.0.0.5", "bind: \"\u212Aube.example\""),
			"bind" + notASCII},
		"bind with a Kelvin sign beside advertise_host": {kubernetesWith("bind: 10.0.0.5", "bind: \"\u212Aube.example\"\nadvertise_host: legion-daemon.legion.svc"),
			"bind" + notASCII},
		"agent_secrets.url with a long s": {kubernetesFile + "    agent_secrets:\n      url: http://localho\u017Ft:13380\n" + agentSecretsTokenFile,
			"runtime.kubernetes.agent_secrets.url host" + notASCII},
		// A made-up password holding a bare "@": url.Parse reads its tail as the host, which holds
		// a character that is not ASCII. The refusal names the key alone, never that tail.
		"envoy_url with a password holding an @ and a tail that is not ASCII": {kubernetesWith("envoy_url: http://envoy-listener.internal.example:9020",
			"envoy_url: \"http://"+passwordAt+"sswmadeuptail0123\u00f6rd.example:9020\""),
			"envoy_url host" + notASCII},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, tc.body), noEnv)
			if err == nil || err.Error() != tc.want {
				t.Fatalf("LoadForValidation error = %v, want %q", err, tc.want)
			}
		})
	}
}

// refuseNonASCIIHost names a host that is not ASCII by its key alone, with a credential in the URL
// or none: a made-up password holding a bare "@" leaves its tail as the host, a made-up token
// holding a "/" or a "?" written as the user leaves its head there, and a host with no credential
// beside it fits no grammar of the key either.
func TestANonASCIIHostOfAURLWithACredentialIsNamedByItsKey(t *testing.T) {
	const head, tail = "madeuphead0123\u00e4", "madeuptail0123\u00f6"
	for name, raw := range map[string]string{
		"a password holding an @":         "http://legion:p" + "@" + tail + ".example",
		"a token holding a / as the user": "http://" + head + "/" + "x" + "@host.example",
		"a token holding a ? as the user": "http://" + head + "?" + "x" + "@host.example",
		"no credential":                   "http://\u212Aube.example",
	} {
		t.Run(name, func(t *testing.T) {
			u, err := url.Parse(raw)
			if err != nil {
				t.Fatal(err)
			}
			got := refuseNonASCIIHost("envoy_url host", u)
			if want := "envoy_url host must be an IP address or an ASCII DNS name; it holds a character that is not ASCII"; got == nil || got.Error() != want {
				t.Fatalf("refuseNonASCIIHost(%q) = %v, want %q", raw, got, want)
			}
		})
	}
}

// Both keys of `runtime.kubernetes.plugins` settle when each is an exact version.
func TestPluginsBlockSettlesBothKeys(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: 9.7.0\n      pi_envoy: 9.6.1\n")
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Runtime.Kubernetes.Plugins
	want := &PluginsConfig{PiLegion: "9.7.0", PiEnvoy: "9.6.1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plugins = %+v, want %+v", got, want)
	}
}

// Absent `runtime.kubernetes.plugins` settles to nil: the daemon then falls back to the binary's
// linked pair, or knows none.
func TestPluginsBlockIsAbsentByDefault(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Runtime.Kubernetes.Plugins != nil {
		t.Fatalf("plugins = %+v without the block", cfg.Runtime.Kubernetes.Plugins)
	}
}

// Each of pi_legion and pi_envoy may instead be an absolute tarball path or an http(s) URL the
// pod can read.
func TestPluginsBlockAcceptsAPathAndAURL(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: /srv/plugins/pi-legion-9.7.0.tgz\n      pi_envoy: https://cache.internal.example/pi-envoy-9.6.1.tgz\n")
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	got := cfg.Runtime.Kubernetes.Plugins
	want := &PluginsConfig{PiLegion: "/srv/plugins/pi-legion-9.7.0.tgz", PiEnvoy: "https://cache.internal.example/pi-envoy-9.6.1.tgz"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("plugins = %+v, want %+v", got, want)
	}
}

// An upper-case scheme is accepted — url.Parse lowercases it — and stored in its canonical,
// lower-case form: the one bunSpec (internal/runtime/sandbox/plugins.go) renders for the install.
func TestPluginsBlockCanonicalizesAnUppercaseScheme(t *testing.T) {
	path := writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: HTTPS://cache/pi-legion.tgz\n      pi_envoy: 9.6.1\n")
	cfg, err := LoadForValidation(path, noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Runtime.Kubernetes.Plugins.PiLegion; got != "https://cache/pi-legion.tgz" {
		t.Fatalf("pi_legion = %q, want the canonical lower-case scheme", got)
	}
}

// A half block (one key alone), a dist-tag, and a range are each refused naming the missing or
// offending key; the pair must be one release's exact versions.
func TestPluginsBlockRefusals(t *testing.T) {
	for name, tc := range map[string]struct{ block, want string }{
		"missing pi_envoy":  {"    plugins:\n      pi_legion: 9.7.0\n", "runtime.kubernetes.plugins.pi_envoy is required"},
		"missing pi_legion": {"    plugins:\n      pi_envoy: 9.6.1\n", "runtime.kubernetes.plugins.pi_legion is required"},
		"a dist-tag": {"    plugins:\n      pi_legion: latest\n      pi_envoy: 9.6.1\n",
			"runtime.kubernetes.plugins.pi_legion must be an exact version (N.N.N), an absolute tarball path, or an http(s) URL"},
		"a caret range": {"    plugins:\n      pi_legion: 9.7.0\n      pi_envoy: ^9\n",
			"runtime.kubernetes.plugins.pi_envoy must be an exact version"},
		"an x-range":    {"    plugins:\n      pi_legion: 9.x\n      pi_envoy: 9.6.1\n", "runtime.kubernetes.plugins.pi_legion must be an exact version"},
		"a tilde range": {"    plugins:\n      pi_legion: 9.7.0\n      pi_envoy: ~9.6\n", "runtime.kubernetes.plugins.pi_envoy must be an exact version"},
		"unknown key":   {"    plugins:\n      pi_legion: 9.7.0\n      pi_envoy: 9.6.1\n      pi_shared: 1.0.0\n", "unknown key runtime.kubernetes.plugins.pi_shared"},
		"a network-path reference": {"    plugins:\n      pi_legion: //host/x.tgz\n      pi_envoy: 9.6.1\n",
			"runtime.kubernetes.plugins.pi_legion names no host bun can fetch a tarball from"},
		"an https URL with no host": {"    plugins:\n      pi_legion: https:///x.tgz\n      pi_envoy: 9.6.1\n",
			"runtime.kubernetes.plugins.pi_legion names no host bun can fetch a tarball from"},
		"an http URL with a single slash and no host": {"    plugins:\n      pi_legion: http:/cache/x.tgz\n      pi_envoy: 9.6.1\n",
			"runtime.kubernetes.plugins.pi_legion names no host bun can fetch a tarball from"},
		"not a mapping": {"    plugins: yes\n", "runtime.kubernetes.plugins must be a mapping"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+tc.block), noEnv)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err %v, want %q", err, tc.want)
			}
		})
	}
}

// Each refusal of a plugin source's "@" after its host says what the operator changes: write the
// credential's "?" or "#" percent-encoded for an "@" in the query or the fragment, and its "/" for
// one in the path, which a "%40" in the path is too. The credential is made up.
func TestAPluginSourcesAtRefusalSaysWhatToChange(t *testing.T) {
	const madeUp = "madeUpPluginCredential0123"
	for source, want := range map[string]string{
		"https://cache.example/pi-legion.tgz?by=" + madeUp + "@x": `write such a credential percent-encoded (%3F, %23)`,
		"https://" + madeUp + "/rest@cache.example/pi-legion.tgz": `write such a credential's "/" percent-encoded (%2F)`,
		"https://cache.example/" + madeUp + "%40x/pi-legion.tgz":  `write such a credential's "/" percent-encoded (%2F)`,
	} {
		_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: \""+source+"\"\n      pi_envoy: 9.6.1\n"), noEnv)
		if err == nil || !strings.Contains(err.Error(), "runtime.kubernetes.plugins.pi_legion cannot be read: ") || !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal of a source with an @ past its host is %v, want it to say %q", err, want)
		}
		if err != nil && strings.Contains(err.Error(), madeUp) {
			t.Errorf("the refusal %v quotes the source", err)
		}
	}
}

// A plugin source that carries a credential is refused naming the key alone: no refusal quotes
// it. A source with userinfo and no http(s) scheme, one with a signed query and no host, a
// scheme-relative one with userinfo, an http(s) one whose user is a token holding a "/" (so the
// "@" lands in the path), one whose token ends in "/" (so a path segment opens with "@"), one
// whose password is digits then a "/" (so the user and the digits read as a host and a port), and
// one with an "@" in its query or fragment each carry a made-up credential here. A bare token in
// the version slot is quoted no more either, nor is a dist-tag. A registry tarball URL whose path
// holds the plugins' scope as a segment, in the forms an npm registry, Artifactory and GitHub
// Packages serve and with the scope's "/" percent-encoded, still loads.
func TestAPluginSourceRefusalQuotesNoCredential(t *testing.T) {
	const madeUp = "madeUpPluginCredential0123"
	for name, source := range map[string]string{
		"userinfo with another scheme":       "s3://legion:" + madeUp + "@bucket/pi-legion.tgz",
		"a signed query with no host":        "https:///pi-legion.tgz?signature=" + madeUp,
		"a scheme-relative source with user": "//legion:" + madeUp + "@cache/pi-legion.tgz",
		"a token holding a / as the user":    "https://" + madeUp + "/rest@cache.example/pi-legion.tgz",
		"a token ending in / as the user":    "https://" + madeUp + "/mid/@cache.example/pi-legion.tgz",
		"a password of digits and a /":       "https://" + madeUp + ":12/@cache.example/pi-legion.tgz",
		"an @ in the query":                  "https://cache.example/pi-legion.tgz?by=" + madeUp + "@x",
		"an @ in the fragment":               "https://cache.example/pi-legion.tgz#" + madeUp + "@x",
		"a bare token in the version slot":   madeUp,
		"a dist-tag":                         "latest",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: \""+source+"\"\n      pi_envoy: 9.6.1\n"), noEnv)
			if err == nil || !strings.Contains(err.Error(), "runtime.kubernetes.plugins.pi_legion") {
				t.Fatalf("err %v, want a refusal naming runtime.kubernetes.plugins.pi_legion", err)
			}
			if strings.Contains(err.Error(), source) || strings.Contains(err.Error(), madeUp) || strings.Contains(err.Error(), "got") {
				t.Fatalf("the refusal quotes the source: %v", err)
			}
		})
	}
	for name, scoped := range map[string]string{
		"an npm registry":       "https://registry.example/@sjawhar/pi-legion/-/pi-legion-9.6.1.tgz",
		"Artifactory":           "https://artifactory.example/api/npm/npm-remote/@sjawhar/pi-legion/-/@sjawhar/pi-legion-9.6.1.tgz",
		"GitHub Packages":       "https://npm.pkg.github.com/download/@sjawhar/pi-legion/9.6.1/0123456789abcdef",
		"the scope's / encoded": "https://registry.example/@sjawhar%2fpi-legion/-/pi-legion-9.6.1.tgz",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    plugins:\n      pi_legion: \""+scoped+"\"\n      pi_envoy: 9.6.1\n"), noEnv)
			if err != nil {
				t.Fatalf("a scoped package's registry tarball URL was refused: %v", err)
			}
			if got := cfg.Runtime.Kubernetes.Plugins.PiLegion; got != scoped {
				t.Fatalf("PiLegion = %q, want %q", got, scoped)
			}
		})
	}
}

// test_postgres settles true when the file sets it, so the runtime gives every issue pod's
// launcher the server to start and every role of that pod its DSN.
func TestTestPostgresSettlesFromTheFile(t *testing.T) {
	cfg, err := LoadForValidation(writeConfigFile(t, kubernetesFile+"    test_postgres: true\n"), noEnv)
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.Runtime.Kubernetes.TestPostgres {
		t.Error("test_postgres: true settled false")
	}
}
