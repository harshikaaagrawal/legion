package sandbox

import (
	"fmt"
	"maps"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/sjawhar/envoy/natsurl"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/claudelaunch"
	"github.com/sjawhar/legion/daemon/internal/launcher"
	"github.com/sjawhar/legion/daemon/internal/ompdirs"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/podsafety"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// ImageEnv are the variables the worker image's final stage sets (packages/daemon/docker/
// worker.Dockerfile, ENV), which every container inherits, and which a pod's env therefore may not
// override: AWS_CA_BUNDLE points the AWS CLI at Debian's system root bundle (the Dockerfile's ENV
// comment says why);
// CGO_ENABLED=0 keeps cgo off by default in every process that inherits the image's environment,
// the image's gcc on PATH notwithstanding, so a role opts in per command (`CGO_ENABLED=1 go test
// -race …`) rather than a deployment for every build; COREPACK_DEFAULT_TO_LATEST=0 keeps the
// corepack shims on the pnpm and yarn their corepack ships; HOME and OMP_PROFILE place Oh My Pi's
// profile, whose models and settings the image carries and whose sessions a pod never writes,
// every session being a row in the session database; LEGION_OMP_PATH is the Oh My Pi the image
// probe proves the workers run; DO_NOT_TRACK=1 is CodeGraph's telemetry and update-check opt-out;
// CODEGRAPH_NO_WAL_DEFER=1 keeps SQLite's own checkpoint interval during a role's CodeGraph sync,
// whose write-ahead log otherwise grew past 1 GiB (INFRA-5717 R3);
// LEGION_LEAK_CHECK_TAG is the tag of the shared public leak check the daemon reads and pushes to
// the pod's launcher, which installs it once for the pod before any role starts
// (launchers.serveLeakCheck); it is the image's pin and no deployment's to move;
// PATH, which the runtime sets as well; and USER, the runtime user's name, legion, which the
// skill-scenario rig's scripts read. TestImageEnvIsWhatTheWorkerImageSets holds the list to
// the Dockerfile.
var ImageEnv = []string{"AWS_CA_BUNDLE", "CGO_ENABLED", "CODEGRAPH_NO_WAL_DEFER", "COREPACK_DEFAULT_TO_LATEST", "DO_NOT_TRACK", "HOME", "LEGION_LEAK_CHECK_TAG", "LEGION_OMP_PATH", "OMP_PROFILE", "PATH", "USER"}

// setter is who sets a variable a worker's Oh My Pi starts with, and whether the operator's pod
// env may set it too: the pod baseline yields to the operator's own value, and the operator's
// variables are its own.
type setter struct {
	who         string
	operatorMay bool
}

// PodExchange is what a deployment's pods trade at the secrets broker, which decides what of a
// pod Legion reserves (CheckPod, Runtime.specOwned): nothing, where the deployment names no
// exchange audience (NoExchange); the exchange identity, where it names one
// (runtime.kubernetes.agent_secrets.exchange_audience), whose variables (exchangeOwned), volume
// and mount path are then Legion's (ExchangeIdentity); or that identity and, under
// dispatch_token_broker, DISPATCH_TOKEN_BROKER (brokerOwned) beside it (ExchangeAndBroker). The
// broker without the audience is none of them: configure and the configuration's loader refuse
// it, since no pod would carry an identity to trade.
type PodExchange int

const (
	NoExchange PodExchange = iota
	ExchangeIdentity
	ExchangeAndBroker
)

// ExchangeOf is the PodExchange of a deployment that names exchangeAudience ("" for none) and sets
// dispatch_token_broker where broker is true. A broker beside no audience is NoExchange, which is
// what a pod carrying no identity to trade reserves.
func ExchangeOf(exchangeAudience string, broker bool) PodExchange {
	switch {
	case exchangeAudience == "":
		return NoExchange
	case broker:
		return ExchangeAndBroker
	}
	return ExchangeIdentity
}

// exchangeOf is ExchangeOf over the agent-secrets block agentSecrets, nil where the deployment
// names none.
func exchangeOf(agentSecrets *AgentSecrets, broker bool) PodExchange {
	if agentSecrets == nil {
		return NoExchange
	}
	return ExchangeOf(agentSecrets.ExchangeAudience, broker)
}

// podVariables maps every variable a worker's Oh My Pi finds set before the shim exports a
// provider key (shim.ReadProviderEnv) to who sets it: the runtime (runtimeOwned, the session
// store's two variables named apart, since they are Legion's under either store, the controller's
// Slack channel list, which the runtime sets in the controller's pod alone, the image probe's own
// (probeOwned: LEGION_IMAGE_PROBE_RUN, which it sets in the image probe's pod alone, to tell
// `legion probe-image` it is the daemon's boot run), the pod launcher's own (launcherOwned: the
// bytecode pair of the shared leak check its install built, which it sets on every role it
// starts), Claude Code's three
// (claudelaunch.Environment) and the session its launcher keeps (claudelaunch.SessionVariable),
// which it tells a Claude role alone, in its start command, what holds a resumed Oh My Pi to the
// session it resumes (runtime.SessionExclusiveVariable), which it tells a launch that resumes a
// recorded Oh My Pi session alone, in its start command, and the name the
// providers volume mounts the session database's URL under, ompsessions.DSNFileName), the worker
// image (ImageEnv), every launch's spec (the role App's git identity, the table of every role's
// identity, runtime.RoleIdentitiesVariable, which a workflow role's launch alone carries, and each
// launch secret's `<NAME>_FILE` pointer), the pod baseline, the names this runtime composes for
// each role out of the operator's own value (roleOperatorEnv builds each value; composed holds the
// names, each with the text that names its setter here), and the operator's own pod env. The
// exchange identity's two variables (exchangeOwned) are the runtime's only where exchange carries
// that identity (ExchangeIdentity or ExchangeAndBroker); otherwise nothing of Legion's sets them,
// and the operator's pod env may, as it could before the key existed. DISPATCH_TOKEN_BROKER
// (brokerOwned) is the runtime's in the same way, only under ExchangeAndBroker, where the
// deployment sets dispatch_token_broker: a deployment that does not keeps the name the
// operator's, as it was before the setting existed. OMP_CONFIG_ROOT (ompdirs.ConfigRootVariable)
// is named beside the session store's variables though nothing of Legion's sets it: from the
// pinned Oh My Pi on it replaces the config root the agent directory and a session's path key sit
// under, so it is refused like them. The first setter of a name is the one named.
func podVariables(pod Pod, launchSecrets []string, exchange PodExchange) map[string]setter {
	set := map[string]setter{}
	add := func(name, who string, operatorMay bool) {
		if _, taken := set[name]; !taken {
			set[name] = setter{who, operatorMay}
		}
	}
	for _, name := range sessionStoreVariables {
		add(name, "Legion sets to place the sessions a resume reads (runtime.kubernetes.session_store)", false)
	}
	add(ompsessions.DSNFileName, "is the name the providers volume mounts the session database's URL under (runtime.kubernetes.session_store)", false)
	add(ompdirs.ConfigRootVariable, "replaces the config root Oh My Pi keeps the agent directory and a session's path key under (Legion's runtime sets none)", false)
	add(slackChannelsVariable, "Legion's runtime sets for the controller it launches, from the project's slack_channels alone", false)
	add(launcher.TestPGVariable, "Legion's runtime sets in every role of an issue pod whose deployment serves the pod's own test database (runtime.kubernetes.test_postgres), and refuses here whether or not it does, since a pod env naming another server would point every test at it", false)
	const claude = "Legion's runtime sets for a role it launches on Claude Code (worker_backends)"
	for _, pair := range claudelaunch.Environment("") {
		name, _, _ := strings.Cut(pair, "=")
		add(name, claude, false)
	}
	add(claudelaunch.SessionVariable, claude, false)
	add(runtime.SessionExclusiveVariable, "Legion's runtime sets on every launch that resumes a recorded Oh My Pi session, to hold it to that session", false)
	// The operator sets each composed name in the pod's env (roleOperatorEnv builds the value a
	// role is told from it), and a provider key of that name would be exported over the value
	// every role's agent starts with. The names and their texts come from composed, so a name
	// added there is refused the day it is added.
	for _, name := range slices.Sorted(maps.Keys(composed)) {
		add(name, composed[name], true)
	}
	for _, name := range slices.Sorted(maps.Keys(runtimeOwned)) {
		add(name, "Legion's runtime sets in every pod", false)
	}
	for _, name := range slices.Sorted(maps.Keys(probeOwned)) {
		add(name, "Legion's runtime sets in the image probe's pod, to tell legion probe-image it is the daemon's boot run", false)
	}
	for _, name := range slices.Sorted(maps.Keys(launcherOwned)) {
		add(name, "Legion's pod launcher sets on every role it starts, to name the bytecode of the shared leak check its install built", false)
	}
	if exchange != NoExchange {
		for _, name := range slices.Sorted(maps.Keys(exchangeOwned)) {
			add(name, "Legion's runtime sets in every enrolled pod under runtime.kubernetes.agent_secrets.exchange_audience", false)
		}
	}
	if exchange == ExchangeAndBroker {
		for _, name := range slices.Sorted(maps.Keys(brokerOwned)) {
			add(name, "Legion's runtime sets in every pod that carries an exchange identity under dispatch_token_broker", false)
		}
	}
	for _, name := range ImageEnv {
		add(name, "the worker image sets (packages/daemon/docker/worker.Dockerfile ENV)", false)
	}
	for name := range (runtime.GitIdentity{}).Env() {
		add(name, "every launch sets (the git identity the role's GitHub App commits as)", false)
	}
	add(runtime.RoleIdentitiesVariable, "every launch sets (the identities of the issue's roles, which the push step reads)", false)
	for _, name := range launchSecrets {
		add(name+"_FILE", "every launch sets (the pointer to the launch secret "+name+")", false)
	}
	for _, v := range podsafety.Variables() {
		add(v.Name, "the pod baseline sets, and "+v.Reserved, false)
	}
	for name := range pod.Env {
		add(name, "runtime.kubernetes.pod.env sets", true)
	}
	return set
}

// CheckPod refuses a piece of the operator's pod (runtime.kubernetes.pod) or a provider key that
// collides with what Legion puts in a pod, naming both. A variable the runtime, the image, or every
// launch sets would reach the agent's container twice, and one that places Oh My Pi's sessions
// would move them off the store Legion resumes them from; a volume name would be in the pod twice;
// a persistent_volume_claim naming one of Legion's own claims (legionClaim) would hand every pod an
// issue's workspace, an issue pod's test cluster or a repository cache;
// a mount at, under, or above a path Legion mounts, the image owns (imageOwnedPaths), or a tool
// runs from hides it or is hidden by it; and a mount at, under, or above xdgStateHome
// (/home/legion/.local/state), the path Legion reserves in the image's home directory: no role's
// agent keeps its Oh My Pi state there any more — each role has a separate state home, under the
// issue's scratch on its volume (roleStateHome), which legionMountPaths already fences through
// TreeRoot — and the image makes nothing there either, but Legion names it to the issue pod's
// workspace-init (xdgEnvironment), so an operator's mount over it is refused here, at
// `legion config check`, rather than left to surprise someone in a pod. (An operator's
// pod.VolumeMounts reaches the launcher containers and the image probe's and no init container, so
// this row speaks for the name rather than for workspace-init.) A provider key must name a
// variable nothing else in the pod sets, since the shim refuses one its own environment names
// and would replace one Oh My
// Pi's environment gains after (the pod baseline), and skips one whose `<NAME>_FILE` pointer the
// pod sets (shim.ReadProviderEnv); and it must read neither a providers secret's key nor the
// providers Secret's key that holds the session database's URL (Store.DSNSecretKey, which the
// postgres store alone has: under cloudsql-iam each pod signs in as itself, or as the service
// account it impersonates, and mounts no session key at all), which the shim would export into Oh
// My Pi's environment under the provider key's name. issueRoles are the roles of an issue pod of
// the deployment, Legion's six and each role of `roles` in any order: their own volumes and the
// controller's, whose launchers a pod of the deployment can run, the operator's may not name.
// launchSecrets are the secrets every launch's
// spec carries, by name, and providersSecrets those of them the providers Secret carries, none of
// which may be the session database's URL key. exchange is what the deployment's pods trade
// (PodExchange): only where they carry the exchange identity are its variables (exchangeOwned),
// volume and mount path Legion's, and refused; a deployment that names no exchange audience keeps
// them the operator's, as before the key existed. Only under ExchangeAndBroker, where it sets
// dispatch_token_broker, is DISPATCH_TOKEN_BROKER (brokerOwned) Legion's and refused in the same
// way. CheckPod refuses a provider key DISPATCH_TOKEN or DISPATCH_TOKEN_FILE whatever the
// exchange, since the runtime owns DISPATCH_TOKEN_FILE, the token's pointer. Under
// ExchangeAndBroker it gives the broker's own reason for the two keys: each role trades its pod's
// identity for its own Dispatch token, so the providers Secret may hold no shared one. The shim
// refuses the two keys at each start under DISPATCH_TOKEN_BROKER=1 as well
// (shim.ReadProviderEnv), as the last check. A volume named as the slot volume of an agent a plan
// can name beside its role's own, such as `state-implementer-2`, is taken here, and
// PodVolumeWarnings warns of it. configure runs it, and the daemon before its boot and for
// `legion config check`.
func CheckPod(pod Pod, issueRoles []claim.Role, providerKeys map[string]string, tools Tools, launchSecrets, providersSecrets []string, store ompsessions.Store, exchange PodExchange) error {
	sessionDSNKey := store.DSNSecretKey()
	if slices.Contains(providersSecrets, sessionDSNKey) {
		return fmt.Errorf("runtime.kubernetes.session_dsn_secret %s is the providers Secret's key the pod mounts as the launch secret %s: name a key of its own for the session database's URL",
			sessionDSNKey, sessionDSNKey)
	}
	variables := podVariables(pod, launchSecrets, exchange)
	for _, name := range slices.Sorted(maps.Keys(pod.Env)) {
		if s := variables[name]; !s.operatorMay {
			return fmt.Errorf("runtime.kubernetes.pod.env sets %s, which %s", name, s.who)
		}
	}
	// DISPATCH_PUBLIC_URL is Dispatch's dashboard as people open it, which every agent's dispatch
	// command links to; it turns Dispatch off over a value the URL standard's parser refuses, so
	// boot accepts only a value that parser takes (dashboardURL), where one typo would otherwise
	// stop every agent's Dispatch writes. Both sides hold to
	// packages/contracts/fixtures/dispatch-public-url.json.
	if value, set := pod.Env["DISPATCH_PUBLIC_URL"]; set && !dashboardURL(value) {
		return fmt.Errorf("runtime.kubernetes.pod.env sets DISPATCH_PUBLIC_URL to %s, which is not an http or https URL with no userinfo, a host that is a DNS name of ASCII letters, digits and hyphens, a dotted-quad IPv4 address or a bracketed IPv6 address, and any port from 1 to 65535: boot accepts only a dashboard address every agent's dispatch command reads", dashboardShown(value))
	}
	carriesIdentity := exchange != NoExchange
	volumes := legionVolumeNames(append(slices.Clone(issueRoles), claim.RoleController), carriesIdentity)
	for i, volume := range pod.Volumes {
		if slices.Contains(volumes, volume.Name) {
			return fmt.Errorf("runtime.kubernetes.pod.volumes[%d].name %s is a volume Legion puts in every pod", i, volume.Name)
		}
		if claim := volume.PersistentVolumeClaim; claim != nil && legionClaim(claim.ClaimName) {
			return fmt.Errorf("runtime.kubernetes.pod.volumes[%d].persistent_volume_claim.name %s is a claim Legion makes for an issue's, a tree's or a repository cache's own volume: name a claim of your own", i, claim.ClaimName)
		}
	}
	imageOwned := append(imageOwnedPaths(), tools.GH, tools.Git, tools.JJ, tools.Legion)
	if tools.AgentSecrets != "" {
		imageOwned = append(imageOwned, tools.AgentSecrets)
	}
	// Each owner's forbidden is the tail of its refusal, after "nor above": the first two own a
	// set of paths, the last one directory.
	owners := []struct {
		paths           []string
		owns, forbidden string
	}{
		{legionMountPaths(carriesIdentity), "Legion mounts in every pod", "one of Legion's"},
		{imageOwned, "the worker image owns", "one of the image's"},
		{[]string{xdgStateHome}, "Legion reserves in the image's home directory", "Legion's reserved state home"},
	}
	for i, mount := range pod.VolumeMounts {
		for _, owner := range owners {
			for _, owned := range owner.paths {
				if spelled, ok := throughImageLinks(mount.MountPath, owned, overlaps); ok {
					return fmt.Errorf("runtime.kubernetes.pod.volume_mounts[%d].mount_path %s overlaps %s%s, which %s: a mount may be neither at, under, nor above %s",
						i, mount.MountPath, owned, spelled, owner.owns, owner.forbidden)
				}
			}
		}
		for _, covered := range roleNamespacePaths {
			if spelled, ok := throughImageLinks(mount.MountPath, covered, atOrAbove); ok {
				return fmt.Errorf("runtime.kubernetes.pod.volume_mounts[%d].mount_path %s is at or above %s%s, which every role's namespace in an issue pod covers with its own: mount under it instead",
					i, mount.MountPath, covered, spelled)
			}
		}
		for _, device := range roleReplacedPaths {
			if spelled, ok := throughImageLinks(mount.MountPath, device, overlaps); ok {
				return fmt.Errorf("runtime.kubernetes.pod.volume_mounts[%d].mount_path %s overlaps %s%s, which every role's namespace in an issue pod replaces with a filesystem of its own and carries no mount back onto: a mount may be neither at, under, nor above %s",
					i, mount.MountPath, device, spelled, device)
			}
		}
	}
	for _, name := range slices.Sorted(maps.Keys(providerKeys)) {
		if exchange == ExchangeAndBroker && (name == dispatchTokenKey || name == dispatchTokenKey+"_FILE") {
			return fmt.Errorf("provider_keys names %s, a Dispatch credential, under dispatch_token_broker: each role trades its pod's identity for its own Dispatch token, so the providers Secret may hold no shared one; remove the key", name)
		}
		if name == ompsessions.DSNFileName {
			return fmt.Errorf("provider_keys names %s, the file the providers volume mounts the session database's URL as (runtime.kubernetes.session_store): two of the volume's items would share that path", name)
		}
		shown, pointer := name, name+"_FILE"
		if redact.TokenShaped(name) {
			shown, pointer = tokenVariable, "(its name and _FILE)"
		}
		if s, set := variables[name]; set {
			return fmt.Errorf("provider_keys names %s, which %s: a provider key must name a variable nothing else in the pod sets", shown, s.who)
		}
		if s, set := variables[name+"_FILE"]; set {
			return fmt.Errorf("provider_keys names %s, whose pointer %s %s: the shim skips a key whose pointer the pod sets", shown, pointer, s.who)
		}
		if key := providerKeys[name]; slices.Contains(providersSecrets, key) {
			return fmt.Errorf("provider_keys names %s from the providers Secret's key %s, which the pod mounts as the launch secret %s: the shim would export that secret into Oh My Pi's environment as %s", shown, key, key, shown)
		}
		if key := providerKeys[name]; key == sessionDSNKey {
			return fmt.Errorf("provider_keys names %s from the providers Secret's key %s, which holds the session database's URL (runtime.kubernetes.session_dsn_secret): the shim would export that URL into Oh My Pi's environment as %s", shown, key, shown)
		}
	}
	return nil
}

// PodVolumeWarnings are the warnings of the operator's pod volumes (runtime.kubernetes.pod.volumes)
// named as a volume Legion gives the slot of an agent an issue's plan can name beside its role's
// own (agentSlotVolumeForm): `<prefix>-<role>-<n>`, a numbered agent's name of a role of roles,
// the role cut so that the name holds at most 32 bytes (claim.NumberedAgentName), such as
// `state-implementer-2`. The slot of such an agent, which has the agent's name, would hold a volume
// of that name beside the operator's, which Kubernetes refuses when it builds the pod, and no check
// at the daemon's boot can see the plans that come later. An operator's configuration may already
// hold such a name, so the daemon takes it with a warning. A name no agent can take, such as
// `gh-cache` where no role is `cache`, gets no warning, and neither does a role's own slot volume,
// which CheckPod refuses for each role a launcher runs. roles are the roles of an issue the
// deployment defines, Legion's and its own.
func PodVolumeWarnings(pod Pod, roles []claim.Role) []string {
	var warnings []string
	for i, volume := range pod.Volumes {
		prefix, agent := agentSlotVolumeForm(volume.Name, roles)
		if prefix == "" {
			continue
		}
		warnings = append(warnings, fmt.Sprintf("runtime.kubernetes.pod.volumes[%d].name %s has the form %s-<slot> of a volume Legion gives each slot of a pod, and collides with the %s volume of the slot of an agent named %s wherever an issue's plan names one, and Kubernetes refuses a pod with two volumes of one name: rename the volume",
			i, volume.Name, prefix, prefix, agent))
	}
	return warnings
}

// tokenVariable stands for a provider_keys variable that holds a token's run (redact.TokenShaped) in
// CheckPod's refusals. providerVarName takes capitals, so an upper-case token pasted where the
// variable goes, such as an access key's id, passes the loader. The runtime holds the variables as a
// map, in no order of the file's, so it has no entry to name such a variable by.
const tokenVariable = "a variable that holds a token's run"

// overlaps reports whether one of two clean absolute paths is the other or lies under it.
func overlaps(a, b string) bool {
	return a == b || atOrAbove(a, b) || atOrAbove(b, a)
}

// atOrAbove reports whether the clean absolute path above is below or lies under it.
func atOrAbove(above, below string) bool {
	return above == below || above == "/" || strings.HasPrefix(below, above+"/")
}

// throughImageLinks reports whether a mount at mount stands to guarded as related says, comparing
// every spelling the worker image's directory links give each (pathSpellings): the kubelet
// resolves a mount path in the image, so a mount at /run/legion/roles is one at
// /var/run/legion/roles. spelled is "" when the paths as written are related, and otherwise the
// note a refusal adds, naming the two spellings that are.
func throughImageLinks(mount, guarded string, related func(mount, guarded string) bool) (spelled string, ok bool) {
	if related(mount, guarded) {
		return "", true
	}
	for _, m := range pathSpellings(mount) {
		for _, g := range pathSpellings(guarded) {
			if related(m, g) {
				return fmt.Sprintf(" (spelled %s against %s, through the worker image's directory links)", m, g), true
			}
		}
	}
	return "", false
}

// legionClaim reports whether claim is named as the volume claims Legion's pods and Sandboxes make
// or made are: an issue pod's own disk, the generic ephemeral volume the kubelet names for its pod
// and its volume (`legion-…-issue`, issuePod.disk); the disk of its own an issue pod keeps its
// test database on where runtime.kubernetes.test_postgres_disk sizes one, named the same way for
// the testPGVolume volume (`legion-…-testpg`); the controller's, which its Sandbox still owns
// (IssueClaimName, `issue-legion-…`); a repository cache's (cacheClaimName, `cache-legion-…`); or a
// tree's from the earlier layout legion-v10.0.0 kept (`tree-legion-…`, every clone, workspace and
// session file of a tree). Every pod mounting such a claim would read and write that workspace,
// that test cluster or that cache, so an operator volume naming one is refused; a test cluster
// mounted into every issue pod is one pod's, whose `postgresql.auto.conf` that pod's launcher
// loads outside every role's namespace. The pod's own disks are named the other way round from
// the Sandbox-owned claims — the volume's name is the suffix, not the prefix — so they need a rule
// of their own rather than more prefixes.
func legionClaim(claim string) bool {
	for _, prefix := range []string{issueVolume + "-legion-", cacheVolume + "-legion-", "tree-legion-"} {
		if strings.HasPrefix(claim, prefix) {
			return true
		}
	}
	return strings.HasPrefix(claim, "legion-") && (strings.HasSuffix(claim, "-"+issueVolume) || strings.HasSuffix(claim, "-"+testPGVolume))
}

// dashboardShown is a refused DISPATCH_PUBLIC_URL as the refusal prints it: quoted whole when it can
// hold no userinfo, query or fragment (none of "@", "?" or "#"), so a typo shows as written, and
// otherwise through redact.URL, which reads it as a URL and prints none of the three, a password
// holding a "'" included, which ends a URL for the rule on text.
func dashboardShown(value string) string {
	if !strings.ContainsAny(value, "@?#") {
		return fmt.Sprintf("%+q", value)
	}
	return redact.URL(value)
}

// dashboardURL is whether value is a DISPATCH_PUBLIC_URL boot lets through: a rule narrower than
// the URL standard's parser the agents' dispatch command reads the value with (envoy-client's
// dispatchSettings), so boot accepts only values the agents accept, and refuses some they would
// take (userinfo, a trailing dot, IPv4 shorthand, an internationalized name). It is http or https
// with no userinfo and no "@" past its host (natsurl.UserinfoPastHost: a credential holding a "/",
// "?" or "#" written as the user lands there, its head read as the host every dashboard link the
// agents build would name); a plain host, which is a DNS name of ASCII letters, digits and
// hyphens (no label empty, longer than 63 or starting `xn--`, and a last label neither all digits
// nor `0x`, which the agents read as an IPv4 address), a four-octet dotted IPv4 address, or a
// bracketed IPv6 address with no zone; and, when it names one, a port from 1 to 65535. A query or
// a fragment is let through: the agents' links refuse such a base (linkBaseOf, through isCleanUrl)
// and print dispatch:// references instead, and the one reader that resolves a link against it
// (claude-envoy's codex hook) drops the base's query and fragment.
func dashboardURL(value string) bool {
	parsed, err := url.Parse(value)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Opaque != "" || parsed.User != nil || natsurl.UserinfoPastHost(parsed) {
		return false
	}
	if port := parsed.Port(); port != "" {
		number, err := strconv.Atoi(port)
		if err != nil || number < 1 || number > 65535 {
			return false
		}
	}
	host := parsed.Hostname()
	if strings.HasPrefix(parsed.Host, "[") {
		address, err := netip.ParseAddr(host)
		return err == nil && address.Is6() && address.Zone() == ""
	}
	if address, err := netip.ParseAddr(host); err == nil {
		return address.Is4() && address.String() == host
	}
	return dashboardDNSName(host)
}

// dashboardDNSName is whether host is a DNS name dashboardURL takes: labels of ASCII letters,
// digits and hyphens, none empty, longer than 63 or starting `xn--`, at most 253 characters in all,
// and a last label that is neither all digits nor starts `0x`.
func dashboardDNSName(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	// Lower-case only an ASCII host: strings.ToLower folds `İ` (U+0130) to `i` and the Kelvin sign
	// (U+212A) to `k`, which would pass a non-ASCII name the agents may read as another host.
	for _, r := range host {
		if r > unicode.MaxASCII {
			return false
		}
	}
	labels := strings.Split(strings.ToLower(host), ".")
	for _, label := range labels {
		if label == "" || len(label) > 63 || strings.HasPrefix(label, "xn--") {
			return false
		}
		for _, r := range label {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' {
				return false
			}
		}
	}
	last := labels[len(labels)-1]
	return strings.Trim(last, "0123456789") != "" && !strings.HasPrefix(last, "0x")
}
