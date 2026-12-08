package config

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/ompsessions"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/runtime"
)

// keyDescriptor is one row of the loader's key table: a top-level key of `legion.yaml`, what the
// daemon does without it, whether it is required, one line saying what it does, and the reader
// that reads its value. The table is the only way the loader dispatches a top-level key — readKeys
// looks each key up in it and calls its Read, and a key the table does not list falls through to
// the warned, migration and tossed classification — so a new key is a new row here, never a new
// case. `legion config reference --json` prints the table, the documentation site's configuration
// reference is generated from that output, and TestNoKeyBypassesTheKeyTable holds internal/config
// to it: a key the loader dispatches with no row, and a row with no description, each fail the
// build.
type keyDescriptor struct {
	// Name is the top-level key as it is written in legion.yaml.
	Name string
	// Default is what the daemon does when the key is absent, in an operator's words, with
	// backticks around a literal value; empty where there is nothing in its place.
	Default string
	// RequiredBy is "yes", "no", or "when " followed by the condition that makes it required. The
	// vocabulary is the Dispatch settings table's (packages/envoy/cmd/dispatch/settings.go), whose
	// generator already holds it to ^(yes|no|when .+)$, and this table's generator does the same.
	RequiredBy string
	// Description is one line saying what the key does.
	Description string
	// Read reads the key's value into the file being loaded, answering the refusal the key's own
	// reader makes of a value it cannot take.
	Read func(value *yaml.Node, key string, file *fileConfig) error
	// Positive is the row of a positive-integer key: the number the key defaults to and the
	// field it resolves into, nil for every other key. Such a row writes no Default and no Read
	// of its own — the table below renders the number into Default and takes the reader from
	// Positive — so the number, the field and the line an operator reads are one row.
	Positive *positiveKey
}

// positiveKey is what a positive-integer key resolves to: Value is the number the daemon takes
// where the file names none, and exactly one of Duration and Count is the Config field the key
// fills — Duration for a key written in seconds, which is held to the timer bound as well, and
// Count for one with no unit.
type positiveKey struct {
	Value    int
	Duration func(*Config) *time.Duration
	Count    func(*Config) *int
}

// read is such a key's reader: a positive integer and, for a duration, at most the timer bound
// (config.ts readPositiveInteger, and loadConfigFromFile's lifecycle keys). It keeps what it read
// in the file's own map, which resolve then reads back.
func (p *positiveKey) read(value *yaml.Node, key string, file *fileConfig) error {
	read, err := readInt(value, key)
	if err != nil || read == nil {
		return err
	}
	if *read <= 0 {
		return fmt.Errorf("%s must be a positive integer", key)
	}
	if p.Duration == nil {
		file.Counts[key] = *read
		return nil
	}
	if *read > maxTimerSeconds {
		return fmt.Errorf("%s must be at most %d", key, maxTimerSeconds)
	}
	file.Durations[key] = *read
	return nil
}

// resolve writes key's value onto cfg: the number the file named, or this row's own default where
// it named none. A duration's number is seconds.
func (p *positiveKey) resolve(key string, file fileConfig, cfg *Config) {
	if p.Duration == nil {
		count, named := file.Counts[key]
		if !named {
			count = p.Value
		}
		*p.Count(cfg) = count
		return
	}
	seconds, named := file.Durations[key]
	if !named {
		seconds = p.Value
	}
	*p.Duration(cfg) = time.Duration(seconds) * time.Second
}

// reads is the Read of a key whose reader answers one value that the file keeps in one field: the
// reader runs, and the field takes its answer, nothing being kept from a refusal.
func reads[T any](read func(*yaml.Node, string) (T, error), keep func(*fileConfig, T)) func(*yaml.Node, string, *fileConfig) error {
	return func(value *yaml.Node, key string, file *fileConfig) error {
		got, err := read(value, key)
		if err != nil {
			return err
		}
		keep(file, got)
		return nil
	}
}

// roundCap reads one of the two pod-update round caps and the review round cap: a positive integer
// with no upper bound, whose absent key is no limit rather than a number nobody chose.
func roundCap(value *yaml.Node, key string) (*int, error) { return readPositiveInteger(value, key, 0) }

// topLevelKeys is every top-level key of legion.yaml, grouped by what the keys settle, which is the
// order `legion config reference --json` prints them in: the project and where the daemon keeps
// its state and listens, how many issues run at once, the controller, the deployment's
// instructions and its owners' plan guidance, the agents' Oh My Pi and its credentials, the
// endpoints and token files, the projects, the repository renames, the hooks, the design gate and
// the GitHub Apps, the runtime block, the per-role overrides and the capability decisions, the
// wake pacing and the quiet-worker timers, the workflow limits, and the supervision budgets and
// timers. It is not the order of `deploy/kubernetes/daemon/legion.yaml.example`, which names fewer
// keys in an order of its own.
//
// A row that names a Positive is finished here rather than written out: its Default is that row's
// number as an operator reads it, and its Read is that row's own reader, so a positive-integer
// key's number is written once and the line the configuration reference prints can never name
// another.
var topLevelKeys = func() []keyDescriptor {
	table := []keyDescriptor{
		{
			Name: "project", Default: "none: the daemon refuses a file that names no project", RequiredBy: "yes",
			Description: "The Dispatch project key this daemon runs, which must also be a key of `projects`.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.Project = v }),
		},
		{
			Name: "state_dir", Default: "none: the daemon refuses a file that names no state directory", RequiredBy: "yes",
			Description: "The directory the daemon keeps its own state in; a relative path resolves against the configuration file's directory, and a switch of runtime needs a fresh one, since the locators a state directory holds are the runtime's own. A path that holds a line break, as the daemon resolves it, is refused: under tmux the working copy line every phase task opens with names a workspace directory under it and ends at its line break.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.StateDir = v }),
		},
		{
			Name: "postgres_dsn", Default: "`LEGION_POSTGRES_DSN` in the daemon's environment", RequiredBy: "when `LEGION_POSTGRES_DSN` is unset in the daemon's environment",
			Description: "The daemon's own record database, as a `postgres://…` connection string; the agents' conversations live in another database, which `runtime.kubernetes.session_store` names. A `default_query_exec_mode` of `exec` or `simple_protocol` is refused: in those modes pgx learns no parameter's type from the server, and the store needs that type to apply the text rule or the JSON rule to each value it writes. A URL holding an unencoded `@` after its user name and password (in the host, the database name or the query, a query value included) is refused by the key alone: that is where a password holding an `@` or a `/` leaves part of itself, which pgx reads as the host, the port, the database or a query and every connection error prints. Write each such `@` in a password, a user name or a query value as `%40` (pgx decodes it there, so `?user=sa%40project.iam` serves a Cloud SQL IAM user) and a `/` in a password as `%2F`; a database name holding an `@` is refused however it is written. So is a value that names the postgres scheme but is no lower-case `postgres://` or `postgresql://` URL with nothing before it; any other value with a key holding a character no keyword has (only ASCII letters, digits, `_`, `.` and, after the first, `$`: a misspelt scheme such as `postgress://` or `postgresql+psycopg2://`); and a DSN, keyword or URL, with a value other than a password that pgx or the server prints (its user, database, host or hostaddr, a URL's decoded from its user info, path or query) holding `://` anywhere, a user holding a `:`, a database holding an `@`, or a host or hostaddr holding an `@`, an `=`, or a `:` in an entry that is no IP address or socket directory: pgx sends such a key to the server, or names such a value in its error, password and all. A key of a URL's query no keyword's shape has is refused too, and so is a value of any key but a password holding `://` and then an `@` anywhere after it, a URL with a user name or a password: a password can hold a `/`, `?`, `#` or space, so a URL value with an `@` in its path is refused as well. A Cloud SQL socket such as `host=/cloudsql/acme-postgres:us-central1:db`, an IPv6 host, and a password or an `sslpassword` such as `Postgres:Admin1` are kept. A keyword DSN pgx cannot parse is named by the key alone, with none of pgx's text.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.PostgresDSN = v }),
		},
		{
			Name: "port", Default: "`13370`", RequiredBy: "no",
			Description: "The TCP port the daemon's API listens on, which every pod and pane reaches it at.",
			Read:        reads(readInt, func(f *fileConfig, v *int) { f.Port = v }),
		},
		{
			Name: "bind", Default: "`127.0.0.1`", RequiredBy: "no",
			Description: "The address the daemon listens on, and the host every pod dials the worker stream at while `advertise_host` is unset; under `runtime: kubernetes` it may be `0.0.0.0`, where a daemon whose own pod restarts onto a new IP binds every interface, but never a loopback address, which no pod reaches.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.Bind = v }),
		},
		{
			Name: "advertise_host", Default: "every pod dials `bind`", RequiredBy: "no",
			Description: "The stable address every pod dials the worker stream at in `bind`'s place — an IP address or an ASCII DNS name, such as the Service that fronts a daemon whose own pod restarts onto a new IP; only `runtime: kubernetes` accepts it, since every pane dials the daemon's own unix socket.",
			Read:        reads(readAdvertiseHost, func(f *fileConfig, v *string) { f.AdvertiseHost = v }),
		},
		{
			Name: "daemon_url", Default: "`http://127.0.0.1:<port>`", RequiredBy: "when runtime is kubernetes: a pod cannot reach the daemon's loopback address",
			Description: "The daemon's API as the pods and panes it starts are told to reach it, with no trailing slash and, under Kubernetes, neither a loopback nor the unspecified address.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.DaemonURL = v }),
		},
		{
			Name: "worker_stream_port", Default: "`port` + 1", RequiredBy: "no",
			Description: "The TCP port the worker stream listens on, which every pod's shim dials; it must differ from `port`.",
			Read:        reads(readInt, func(f *fileConfig, v *int) { f.WorkerStreamPort = v }),
		},
		{
			Name: "admission_cap", Default: "`4`, or `LEGION_ADMISSION_CAP` in the daemon's environment", RequiredBy: "no",
			Description: "How many issues, roots and children alike, can hold a slot before a new issue waits in line; an issue takes a slot when the daemon starts it and holds it while it stands in a phase that keeps one. In accepting, retro and merging, it keeps a slot only while it has a live binding to the effective review approval of its head.",
			Read:        reads(readInt, func(f *fileConfig, v *int) { f.AdmissionCap = v }),
		},
		{
			Name: "admission_p0_bound", Default: "no bound", RequiredBy: "no",
			Description: "How many P0 issues may hold a slot at once, a whole number from 1 to 2147483647; a P0 issue, one Dispatch resolves to P0 (its own priority, else the nearest issue's above it that has one), starts outside `admission_cap` and counts against this bound alone, and with no bound every P0 issue that waits only for a slot starts. A person sets another bound, or none, while the daemon runs, with `legion project set-p0-bound` or through the controller (`set_p0_bound`) on the person's cited word; it takes effect at the next admission pass with no restart and stands until it is cleared.",
			Read:        reads(readInt, func(f *fileConfig, v *int) { f.AdmissionP0Bound = v }),
		},
		{
			Name: "controller", Default: "`operator`", RequiredBy: "no",
			Description: "Who runs the project's controller: `operator`, a person with `legion controller start`, or `daemon`, a pod the daemon launches and keeps running (a pane of its own window under `runtime: tmux`), which needs `dispatch_url`.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.Controller = v }),
		},
		{
			Name: "controller_p0", Default: "`false`: Dispatch refuses the controller a write that makes work P0, as it refuses every other role", RequiredBy: "no",
			Description: "Whether the project's controller may make work of its own project P0 in Dispatch with its own credential, with no person's token: the daemon publishes the registered controller's session to Dispatch, which then takes a P0 write from a broker credential that proves that session; off, each publication clears the session. It takes effect only under `dispatch_token_broker: true`, and the loader warns where it is on without it.",
			Read:        reads(readBool, func(f *fileConfig, v *bool) { f.ControllerP0 = v }),
		},
		{
			Name: "instructions", Default: "nothing is appended to an agent's system prompt", RequiredBy: "no",
			Description: "A Markdown file of the deployment's standing rules — required checks, deploy and smoke commands, scope — appended to every agent's system prompt; it must hold no secret. The daemon reads it at boot and again before each launch, so an edit reaches the next launch with no restart, and an edit that leaves it missing or blank keeps the text last read.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.Instructions = v }),
		},
		{
			Name: "plan_guidance", Default: "an owner's system prompt gains no guidance", RequiredBy: "no",
			Description: "A Markdown file of the deployment's guidance for the plans its owners write — which steps a task takes, which agent takes each, what a review and a test must be — appended to the system prompt of each owner alone, after its addressing and before `instructions`; Legion requires none of it and refuses no plan that does not follow it; it must hold no secret. Boot refuses a file that is missing, unreadable or blank, a path that is not a regular file, and a file over 64 KiB. The daemon reads it at boot and again before each launch, so an edit reaches the next owner's launch with no restart, and an edit that leaves the file unusable in any of these ways keeps the text last read.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.PlanGuidance = v }),
		},
		{
			Name: "private_name_rules_file", Default: "`LEGION_PRIVATE_NAME_RULES_FILE` in the daemon's environment, else no private-name rule runs", RequiredBy: "no",
			Description: "The deployment's private-name rule file, in gitleaks' rule format, which the daemon reads and compiles at boot and hands to every launch, so that every role's leak guard refuses a name it matches in a write to a public repository; it overrides `LEGION_PRIVATE_NAME_RULES_FILE` in the daemon's environment, and a daemon of an earlier release refuses the key, so a deployment that may roll back sets the variable instead.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.PrivateNameRulesFile = v }),
		},
		{
			Name: "provider_keys", Default: "the agents' Oh My Pi receives no provider credential", RequiredBy: "no",
			Description: "The provider credentials every agent's Oh My Pi receives in its environment: each variable Oh My Pi reads, an upper-case environment variable name, mapped to the key of the providers Secret that holds it, or, under `runtime: tmux`, to a secretsd key or a `file:/abs/path` the daemon reads once at boot.",
			Read:        reads(readProviderKeys, func(f *fileConfig, v []ProviderKey) { f.ProviderKeys = v }),
		},
		{
			Name: "omp_invocation", Default: "`LEGION_OMP_PATH` in the daemon's environment, which names the `omp` binary directly", RequiredBy: "when runtime is tmux and `LEGION_OMP_PATH` is unset",
			Description: "How a pane starts Oh My Pi on the daemon's own host, as `mise x <tool> -- omp`, which runs the tool's own `bin/omp` (`mise where <tool>`) with the pane's launcher directory put back first on `PATH`, ahead of any directory mise puts there; `runtime: kubernetes` refuses it, since every pod runs the worker image's Oh My Pi.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.OmpInvocation = v }),
		},
		{
			Name: "omp_launch_prefix", Default: "a pane runs Oh My Pi with no prefix", RequiredBy: "no",
			Description: "An argv every pane's Oh My Pi launch is wrapped in; `runtime: kubernetes` refuses it, since every pod runs the worker image's Oh My Pi, and it may not run `secrets`, which `provider_keys` is for.",
			Read:        reads(readLaunchPrefix, func(f *fileConfig, v []string) { f.OmpLaunchPrefix = v }),
		},
		{
			Name: "operator_token_file", Default: "none: the boot refuses a daemon that names no operator token", RequiredBy: "yes",
			Description: "The file holding the operator's bearer token, which `legion controller start`, `legion claims`, `legion project`, `legion intake` and `legion issue status` present and the daemon's operator routes authenticate against; make it one long random string readable by its owner alone.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.OperatorTokenFile = v }),
		},
		{
			Name: "dispatch_url", Default: "the daemon runs no workflow", RequiredBy: "when runtime is kubernetes: the workflow is what launches every pod",
			Description: "Dispatch's service base URL, never its `/mcp` endpoint, which its clients append themselves; setting it configures the workflow, which then requires `nats_urls`, a `projects` entry for the daemon's own project and a Dispatch credential: `dispatch_token_file`, or `dispatch_token_broker: true` under `runtime: kubernetes`.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.DispatchURL = v }),
		},
		{
			Name: "dispatch_token_file", Default: "none: a configured `dispatch_url` is refused without it unless `dispatch_token_broker` is true", RequiredBy: "when `dispatch_url` is configured and `dispatch_token_broker` is not true",
			Description: "The file holding the bearer token Legion's agents present to Dispatch; the daemon hands each pod its own copy, and no pod reads the operator's file.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.DispatchTokenFile = v }),
		},
		{
			Name: "dispatch_token_broker", Default: "`false`: the daemon presents the bearer `dispatch_token_file` names and hands each launch a copy", RequiredBy: "no",
			Description: "Whether the daemon's Dispatch credential is its own pod identity, traded at the secrets broker for a token of its own project, in place of `dispatch_token_file`, which it is refused beside; a launch then carries no Dispatch token, since each role trades its pod's exchange identity for its own, so only `runtime: kubernetes` takes it, with `dispatch_url` and `runtime.kubernetes.agent_secrets.exchange_audience`.",
			Read:        reads(readBool, func(f *fileConfig, v *bool) { f.DispatchTokenBroker = v }),
		},
		{
			Name: "dispatch_token_transition_file", Default: "none: a launch into a pod built before `dispatch_token_broker` was on is refused until its update round replaces the pod", RequiredBy: "no",
			Description: "The file holding the shared Dispatch token a launch into a pod built before `dispatch_token_broker` was on gets, as every launch got it before, while that pod waits for the update round that replaces it; the daemon never calls Dispatch with it, only `dispatch_token_broker: true` takes it, and a deployment removes it once no live launch holds a Dispatch token.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.DispatchTokenTransitionFile = v }),
		},
		{
			Name: "envoy_url", Default: "`http://127.0.0.1:9020`", RequiredBy: "when runtime is kubernetes: a pod cannot reach the loopback listener it defaults to",
			Description: "The Envoy listener the daemon and every agent reach each other through.",
			Read:        reads(readString, func(f *fileConfig, v *string) { f.EnvoyURL = v }),
		},
		{
			Name: "envoy_token_file", Default: "none: the pods receive no Envoy bearer, and the daemon presents the listener its own broker token under `runtime.kubernetes.agent_secrets.exchange_audience` and no credential elsewhere", RequiredBy: "when runtime is kubernetes and `runtime.kubernetes.agent_secrets.exchange_audience` is unset: every pod receives the Envoy bearer",
			Description: "The file holding the Envoy listener's API token; the daemon presents it to the listener and hands each pod its own copy. Under `runtime: kubernetes` with `runtime.kubernetes.agent_secrets.exchange_audience` set it may be left out: each pod's sessions then trade their own broker tokens, and the daemon trades its own pod identity at the secrets broker (`AGENT_SECRETS_MACHINE_IDENTITY`, `AGENT_SECRETS_MACHINE_TOKEN_FILE`, `AGENT_SECRETS_URL`) for a token of its session `legion-daemon:<project>`, which it presents as `Authorization: DPoP` beside a proof of each request's URL, so `envoy_url` must be the listener's own `ENVOY_PUBLIC_URL`.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.EnvoyTokenFile = v }),
		},
		{
			Name: "nats_urls", Default: "none: the daemon reads no notification stream", RequiredBy: "when runtime is kubernetes: every pod's Envoy client connects to NATS, and when `dispatch_url` is configured: the workflow's intake reads Envoy's notification stream",
			Description: "The NATS URLs the daemon and every pod's Envoy client connect to, in order and each once; the daemon reads Dispatch's issue events and each repository's GitHub events from the notification stream they carry.",
			Read:        reads(readNatsURLs, func(f *fileConfig, v []string) { f.NatsURLs = v }),
		},
		{
			Name: "nats_nkey_seed_file", Default: "the agents connect to NATS with no nkey user", RequiredBy: "no",
			Description: "The file holding the agents' NATS nkey user seed, readable by its owner alone; the daemon publishes it to the pods as the providers Secret's `NATS_NKEY_SEED`.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.NatsNkeySeedFile = v }),
		},
		{
			Name: "nats_daemon_nkey_seed_file", Default: "the daemon connects to NATS with no nkey user of its own", RequiredBy: "no",
			Description: "The file holding the NATS nkey user seed for the daemon's own connection, readable by its owner alone, which no agent receives.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.NatsDaemonNkeySeedFile = v }),
		},
		{
			Name: "nats_daemon_service_token_file", Default: "the daemon's own connection presents an nkey seed, or no credential", RequiredBy: "no",
			Description: "The file holding the token the daemon's own NATS connection presents, as user `service`, to a hub whose connections the NATS auth service admits: a projected Kubernetes ServiceAccount token for that service's audience, read afresh at each connect, whose account the broker's `BROKER_NATS_SERVICES` lists under a `daemon/-/*` entry. It outranks the variable `NATS_DAEMON_SERVICE_TOKEN_FILE`, which names the file otherwise. No agent receives it; a daemon seed setting beside it refuses boot naming both, and a refusal of the token is waited out.",
			Read:        reads(readNonEmptyString, func(f *fileConfig, v *string) { f.NatsDaemonServiceTokenFile = v }),
		},
		{
			Name: "projects", Default: "none: a file that configures the workflow is refused without it", RequiredBy: "when any of `dispatch_url`, `dispatch_token_file` and `github_apps` is set or `dispatch_token_broker` is true, and when runtime is kubernetes: every pod works one issue of one of the projects it names",
			Description: "Each Dispatch project the daemon runs, by project key, one of them the daemon's own `project`; it names no repository to work in, since the daemon takes each issue's repository from Dispatch, which resolves it from the issue, its ancestors or the project, and an issue may name any repository both role Apps are installed on. Its block carries what only that project does — its Slack channels, its watched workflows, its production check, its default steps, its memory group, its experiments and the repositories whose commits carry their issue key.",
			Read: func(value *yaml.Node, key string, file *fileConfig) error {
				// The projects' own warnings join whatever a warned key above them raised, in file
				// order: one list carries both, so neither producer may write over the other.
				projects, raised, err := readProjects(value, key)
				if err != nil {
					return err
				}
				file.Projects, file.Warnings = projects, append(file.Warnings, raised...)
				return nil
			},
		},
		{
			Name: repositoryRenamesKey, Default: "no two names are one repository", RequiredBy: "no",
			Description: "The repositories that moved, each pair naming the repository as the records hold it and the repository GitHub holds it under now, which the daemon then treats as one repository wherever it compares a name; the equivalence is read-side only, and this release also writes each pair's new name over its old one on the stored records once, at boot and at the end of an issue's pod, logging the rows each table still holds on the old name, so a pair stays here until that count is zero (dispatch://INFRA-3532's own change removes the pass).",
			Read:        reads(readRepositoryRenames, func(f *fileConfig, v []ghrepo.Rename) { f.RepositoryRenames = v }),
		},
		{
			Name: leakCheckKey, Default: "`LEGION_LEAK_CHECK_REPOSITORY` and `LEGION_LEAK_CHECK_MANIFEST_SHA256` in the daemon's environment; with neither, the deployment runs no shared leak check", RequiredBy: "no",
			Description: "The deployment's shared public leak check: the repository it is published from by tag, which the daemon reads at the worker image's pin and pushes to every pod, and the check's manifest digest, one sha256 over every file it runs from; with no check named, role pods start without one and no write is refused for its absence.",
			Read:        reads(readLeakCheck, func(f *fileConfig, v *fileLeakCheck) { f.LeakCheck = v }),
		},
		{
			Name: hooksKey, Default: "one hook: every fifth move back of any kind puts the daemon's own words in front of the implementer, the tester and the reviewer", RequiredBy: "no",
			Description: "The deployment's own prompts, each naming the event it stands on, the moves back it counts, how many of them fire it, the roles its words are put in front of and those words; `hooks: []` runs none, and a file that names the key runs what it names and no default.",
			Read:        reads(readHooks, func(f *fileConfig, v *[]Hook) { f.Hooks = v }),
		},
		{
			Name: "gates", Default: "`design: [spec]`, the root issue's primary document", RequiredBy: "no",
			Description: "The design gate: the documents of a tree's root a person approves before any phase of the tree starts, any released child starts or a merger of the tree starts.",
			Read:        reads(readGates, func(f *fileConfig, v *Gates) { f.Gates = v }),
		},
		{
			Name: "github_apps", Default: "none: a file that configures the workflow is refused without it", RequiredBy: "when any of `dispatch_url`, `dispatch_token_file` and `projects` is set or `dispatch_token_broker` is true, and when runtime is kubernetes: every pod's workspace is cloned with the implement App's token",
			Description: "The implement App (the implementer's and merger's identity) and the review App (every other role's), each with its id and its private key, from which the daemon mints every agent's GitHub token, which carries that App's permissions over every repository its installation holds (INFRA-2543).",
			Read:        reads(readGitHubApps, func(f *fileConfig, v *GitHubApps) { f.GitHubApps = v }),
		},
		{
			Name: "runtime", Default: "`tmux`, with no block", RequiredBy: "no",
			Description: "Where the agents run: the scalar `tmux`, the daemon and every pane on one host, or a one-key mapping, `{kubernetes: {…}}` or `{tmux: {…}}`, whose block the loader reads; a bare `kubernetes` scalar is refused, since the block is the only source of what a pod needs.",
			Read: func(value *yaml.Node, key string, file *fileConfig) error {
				kubernetes, tmux, err := readRuntime(value)
				if err != nil {
					return err
				}
				file.Kubernetes, file.Tmux = kubernetes, tmux
				return nil
			},
		},
		{
			Name: rolesKey, Default: "the deployment defines no role of its own", RequiredBy: "no",
			Description: "The roles the deployment defines of its own, which the loader and `legion config check` judge and the state's settings show, and which `worker_backends`, `worker_stall_backstop_hours` and `role_config_files` take; no claim of such a role is launched yet. Each key is a role's name, " + roleGrammarWords + ", and none of Legion's own names or the names an issue pod uses for itself (" + codeWords(legionNames) + "), nor the name Legion gives a second or later agent of another role, that role's name with a dash and a number from 2, the role cut so that the name holds at most 32 characters, such as `planner-2`, or `checker-2` where `checker` is a role of `roles`; each value the role's `type` and `prompt_file`, and its optional `model` and `github_app`.",
			Read:        reads(readRoles, func(f *fileConfig, v []Role) { f.Roles = v }),
		},
		{
			Name: roleTypesKey, Default: "a role's type is one of Legion's five: " + codeWords(builtinTypes), RequiredBy: "no",
			Description: "The types of a step the deployment adds to Legion's five, which a role of `roles` may then have: each " + roleGrammarWords + ", none of the five and named once.",
			Read:        reads(readRoleTypes, func(f *fileConfig, v []plan.Type) { f.RoleTypes = v }),
		},
		{
			Name: "worker_backends", Default: "every role runs on Oh My Pi", RequiredBy: "no",
			Description: "The issue roles that run on Claude Code instead of Oh My Pi: each key a phase worker's role (`planner`, `implementer`, `tester`, `reviewer`, `merger`) or a role of `roles`, each value `omp` or `claude`; the architect and the controller always run on Oh My Pi.",
			Read:        reads(readWorkerBackends, func(f *fileConfig, v map[claim.Role]runtime.Backend) { f.WorkerBackends = v }),
		},
		{
			Name: "role_config_files", Default: "every role names only the overlays every role names", RequiredBy: "no",
			Description: "Oh My Pi settings overlays one role names and no other — a model fallback chain for the roles whose output a machine checks, say: each key a role, each value absolute paths that role's `PI_CONFIG_FILES` names after the overlays every role names, so each outranks those.",
			Read:        reads(readRoleConfigFiles, func(f *fileConfig, v map[claim.Role][]string) { f.RoleConfigFiles = v }),
		},
		{
			Name: rolePromptFilesKey, Default: "each step role uses Legion's job text", RequiredBy: "no",
			Description: "Replace the job text of a built-in step role with a nonblank file. Each key is one of " + codeWords(rolePromptFileRoles) + ". Each value is one path, relative to `legion.yaml` if not absolute. The role keeps Legion's headless mechanics and worker protocol.",
			Read:        reads(readRolePromptFiles, func(f *fileConfig, v map[claim.Role]string) { f.RolePromptFiles = v }),
		},
		{
			Name: "capabilities", Default: "every capability the deployment leaves open is reported open", RequiredBy: "no",
			Description: "The worker capabilities this deployment decides rather than closes: under `decided`, each capability the report would leave open mapped to the reason the boot, `legion state` and the controller's tick then show in the gap's place.",
			Read:        reads(readCapabilities, func(f *fileConfig, v *Capabilities) { f.Capabilities = v }),
		},
		{
			Name: "worker_wakes_per_minute", Default: "`8`", RequiredBy: "no",
			Description: "How many wakes a minute the daemon lets out — the role processes it starts, and the tasks and notices it queues to wake a session that already runs — so that a restart or a plugin wave does not push a provider organization over its per-minute uncached-input cap; `0` turns the pacing off, and a value below 0 is refused.",
			Read:        reads(readInt, func(f *fileConfig, v *int) { f.WorkerWakesPerMinute = v }),
		},
		{
			Name: "worker_wake_burst", RequiredBy: "no",
			Description: "How many wakes may leave at once before `worker_wakes_per_minute` holds the next one back; a burst below 1 is refused.",
			Positive:    &positiveKey{Value: 1, Count: func(c *Config) *int { return &c.WorkerWakeBurst }},
		},
		{
			Name: "worker_silence_minutes", Default: "`30`", RequiredBy: "no",
			Description: "How many minutes a phase worker that is up, between turns and holding no task may go with no recorded step before the daemon sends it its phase's task again; decimals allowed, and a value under 16 is refused, since a healthy worker that says it is waiting stays quiet for 15 minutes before its own reminder comes again.",
			Read:        reads(readMinutes, func(f *fileConfig, v *time.Duration) { f.WorkerSilence = v }),
		},
		{
			Name: "worker_background_hours", Default: "`4`", RequiredBy: "no",
			Description: "Hours before the daemon notifies the architect of reported background work or an activity hold on working-copy adoption. The notice does not release the hold. Decimals are allowed. The value must exceed `worker_silence_minutes`.",
			Read:        reads(readHours, func(f *fileConfig, v *time.Duration) { f.WorkerBackground = v }),
		},
		{
			Name: "linger_hours", Default: "`72`", RequiredBy: "no",
			Description: "How many hours a closed root's tree lingers before the daemon retires it, which is also where a claim carried out of that tree has its stop bounded; decimals allowed.",
			Read:        reads(readHours, func(f *fileConfig, v *time.Duration) { f.Linger = v }),
		},
		{
			Name: "production_check_hours", Default: "`336`, fourteen days", RequiredBy: "no",
			Description: "How many hours a merged issue's production check runs from its opening before its last look; decimals allowed.",
			Read:        reads(readHours, func(f *fileConfig, v *time.Duration) { f.ProductionCheckBound = v }),
		},
		{
			Name: "pod_update_grace_minutes", Default: "`30`", RequiredBy: "no",
			Description: "How many minutes a pod's update round waits for its roles after it opens: the round ends at that bound whatever the roles answered and whatever still runs, and an answer from every role the round asks ends it sooner once no turn runs and each role's report since its last turn names no running background work; decimals allowed.",
			Read:        reads(readMinutes, func(f *fileConfig, v *time.Duration) { f.PodUpdateGrace = v }),
		},
		{
			Name: "stalled_tree_notice_hours", Default: "`6`", RequiredBy: "no",
			Description: "How many hours a tree this daemon runs may be quiet — no issue of it moving and no agent of it stepping — before the project's controller is told once that the tree has stopped; decimals allowed. A tree with a role at work is never told, and neither is one whose every quiet issue waits by design while the project's line can still move.",
			Read:        reads(readHours, func(f *fileConfig, v *time.Duration) { f.StalledTreeNotice = v }),
		},
		{
			Name: "pod_update_max_open_rounds", Default: "no limit at all: the daemon opens a round for any number of issues at once", RequiredBy: "no",
			Description: "How many issues may hold an open pod-update round at once, a round being the ask, to each role of its issue that it waits for, to push its work, let its subagents and background jobs finish or stop them, push what they made and wait.",
			Read:        reads(roundCap, func(f *fileConfig, v *int) { f.PodUpdateMaxOpenRounds = v }),
		},
		{
			Name: "pod_update_rounds_per_minute", Default: "no limit at all: a sweep opens as many rounds as it has issues for", RequiredBy: "no",
			Description: "How many pod-update rounds one sweep of the daemon opens; a sweep within 50 seconds of the last opening opens none.",
			Read:        reads(roundCap, func(f *fileConfig, v *int) { f.PodUpdateRoundsPerMinute = v }),
		},
		{
			Name: "review_round_cap", Default: "`3`", RequiredBy: "no",
			Description: "How many counted review rounds an issue's task takes (`recordRound` in `internal/workflow/review.go` counts them, less the conflict rounds) before the daemon posts a message on the issue, sends the architect a `pr-blocked` notice and prompts each agent of the task's implementation, testing and review steps, on its role topic, to agree on one list of the open findings, once for each value the cap holds; the prompt is kept for its agent as a hook's words are, waking a role whose pod was released. The cap moves nothing: the work goes on, and the architect decides what to do.",
			Read:        reads(roundCap, func(f *fileConfig, v *int) { f.ReviewRoundCap = v }),
		},
		{
			Name: "github_graphql_share", Default: "`0.5`: each query is followed by a pause as long as it took", RequiredBy: "no",
			Description: "The share of the time this daemon's merge-state queries of one GitHub App installation may keep GitHub's GraphQL API at work: after each query the next waits (1 - share) / share of the time it took, at most 15 minutes. GitHub allows an installation 60 seconds of query processing time in 60 seconds, and every daemon that reads with the same installation spends that one allowance, so a deployment sets it near 1 divided by the number of daemons sharing the installation; a value below `0.01` (one daemon in a hundred) or above 1 is refused, and so is a value that is not a finite number.",
			Read:        reads(readShare, func(f *fileConfig, v *float64) { f.GitHubGraphQLShare = v }),
		},
		{
			Name: "github_session_rest_budget", RequiredBy: "no",
			Description: "How many REST requests to api.github.com each agent session may spend in one UTC hour, excluding 304 answers and GET /rate_limit; GraphQL requests do not count. A positive integer, told to every daemon-launched role, including the controller, as LEGION_GH_SESSION_REST_BUDGET; an operator-run controller uses the built-in default.",
			Positive:    &positiveKey{Value: ghconfig.DefaultSessionRESTBudget, Count: func(c *Config) *int { return &c.GitHubSessionRESTBudget }},
		},
		{
			Name: "controller_wake_interval_seconds", RequiredBy: "no",
			Description: "How often the daemon wakes the project's controller, which is also the period of its status repair, so raising it to quiet the controller slows that repair with it.",
			Positive:    &positiveKey{Value: 3600, Duration: func(c *Config) *time.Duration { return &c.ControllerWakeInterval }},
		},
		{
			Name: "controller_turn_bound_minutes", Default: "`90`", RequiredBy: "no",
			Description: "Under `controller: daemon`, how many minutes a turn of the project's controller may stay open, whether or not steps still arrive in it, before the daemon ends that launch as its stall backstop ends one and counts the end against the session; the next launch resumes the session, and, once the session has finished a turn, a second such end with no finished turn between starts a fresh session. Decimals allowed; `0` turns the rule off.",
			Read:        reads(readMinutesOrOff, func(f *fileConfig, v *time.Duration) { f.ControllerTurnBound = v }),
		},
		{
			Name: "controller_session_max_age_hours", Default: "`72`", RequiredBy: "no",
			Description: "Under `controller: daemon`, how many hours old, read from its session id, the project controller's session may grow before a launch the daemon makes of it starts a fresh session instead of resuming it: every launch of the controller that no operator's request raised, a death's, a launch failure's, a pod update's or displacement's, a stale-plugin refresh's, a turn ended past its bound, the keeper's retry or resume, and the boot relaunch of an unfinished launch among them. The daemon stops no live controller for it, and an operator's own resume, or a task an operator delivers to a suspended controller, keeps the session. The fresh session is told which session it replaces and why. Decimals allowed; `0` turns the rule off.",
			Read:        reads(readHoursOrOff, func(f *fileConfig, v *time.Duration) { f.ControllerSessionMaxAge = v }),
		},
		{
			Name: "launch_failure_limit", RequiredBy: "no",
			Description: "How many failed launches, and deaths of a ready agent while it had work outstanding, a claim takes before the daemon fails it.",
			Positive:    &positiveKey{Value: 3, Count: func(c *Config) *int { return &c.LaunchFailureLimit }},
		},
		{
			Name: "prompt_failure_limit", RequiredBy: "no",
			Description: "How many prompts a worker may acknowledge without taking a turn before the daemon fails its claim.",
			Positive:    &positiveKey{Value: 3, Count: func(c *Config) *int { return &c.PromptFailureLimit }},
		},
		{
			Name: "prompt_retire_limit", RequiredBy: "no",
			Description: "How many times a worker is retired and relaunched over prompts it acknowledged without taking a turn before the daemon fails its claim.",
			Positive:    &positiveKey{Value: 2, Count: func(c *Config) *int { return &c.PromptRetireLimit }},
		},
		{
			Name: stallBackstopKey, Default: "twice the bound that role's own worker holds a tool call no deadline judges to: eight hours for an implementer and a reviewer, two for every other role and the controller", RequiredBy: "no",
			Description: "The daemon's own backstop under a worker whose turn has stopped: per role, how many hours after that role's last recorded step the daemon ends the turn that step belongs to, so the task goes back to waiting and the session is sent it again, charging the claim nothing; `0` switches the backstop off for that role, and a bound below the role's whole stall ladder is refused.",
			Read:        reads(readStallBackstops, func(f *fileConfig, v map[claim.Role]time.Duration) { f.WorkerStallBackstops = v }),
		},
		{
			Name: "worker_boot_timeout_seconds", RequiredBy: "no",
			Description: "How long a launch waits for a role's launcher to connect — the image pull's bound, and how long a pod may stay `Pending` and unschedulable before the boot watchdog reads it dead; a GKE deployment, where a pod waits for a node of its own and pulls cold, needs a larger one.",
			Positive:    &positiveKey{Value: 120, Duration: func(c *Config) *time.Duration { return &c.WorkerBootTimeout }},
		},
		{
			Name: "worker_boot_registration_deadline_intervals", RequiredBy: "no",
			Description: "How many `worker_boot_timeout_seconds` the registration deadline is: an agent whose process is alive but which has not registered, or not said it is ready, within the product is retired and counted as a launch failure.",
			Positive:    &positiveKey{Value: 3, Count: func(c *Config) *int { return &c.WorkerBootRegistrationDeadlineIntervals }},
		},
		{
			Name: "worker_rpc_timeout_seconds", RequiredBy: "no",
			Description: "How long each request on the worker stream waits for its answer, the one reconnect that judges a dead worker among them; it also sizes how long the intake gives one fact's handling.",
			Positive:    &positiveKey{Value: 5, Duration: func(c *Config) *time.Duration { return &c.WorkerRPCTimeout }},
		},
		{
			Name: "worker_stop_timeout_seconds", RequiredBy: "no",
			Description: "How long a role's stop gives its agent to exit before the daemon kills it, which under Kubernetes is the pod's termination grace and so has a floor the loader refuses a shorter value against.",
			Positive:    &positiveKey{Value: 10, Duration: func(c *Config) *time.Duration { return &c.WorkerStopTimeout }},
		},
		{
			Name: "tree_stop_timeout_seconds", RequiredBy: "no",
			Description: "How long the stop of a tree's root process waits for that process to be gone before the stop reports what it found.",
			Positive:    &positiveKey{Value: 60, Duration: func(c *Config) *time.Duration { return &c.TreeStopTimeout }},
		},
		{
			Name: "slow_command_timeout_seconds", RequiredBy: "no",
			Description: "How long the daemon's slow commands run: the cluster check, a runtime's adoption of a recorded process, the read of an issue pod's workspace before its update round replaces it or a release takes it, and each attempt of the boot's image probe, which takes `worker_boot_timeout_seconds` plus 60 seconds instead wherever that is larger.",
			Positive:    &positiveKey{Value: 300, Duration: func(c *Config) *time.Duration { return &c.SlowCommandTimeout }},
		},
		{
			Name: "probe_interval_seconds", RequiredBy: "no",
			Description: "How often the runtime sweeps every recorded process, which is also how often a launch or relaunch the store refused is tried again.",
			Positive:    &positiveKey{Value: 30, Duration: func(c *Config) *time.Duration { return &c.ProbeInterval }},
		},
	}
	for i := range table {
		if row := &table[i]; row.Positive != nil {
			row.Default, row.Read = fmt.Sprintf("`%d`", row.Positive.Value), row.Positive.read
		}
	}
	return table
}()

// topLevelByName is topLevelKeys by key name, which readKeys dispatches through.
var topLevelByName = func() map[string]*keyDescriptor {
	byName := make(map[string]*keyDescriptor, len(topLevelKeys))
	for i := range topLevelKeys {
		byName[topLevelKeys[i].Name] = &topLevelKeys[i]
	}
	return byName
}()

// member is one nested key a mapping may carry, with the same four columns a top-level key has.
type member struct {
	Name        string
	Default     string
	RequiredBy  string
	Description string
}

// memberGroup is one mapping of nested keys: the dotted path an operator writes them under, with
// `<KEY>` for a project key and `[]` for a sequence entry, and the keys the mapping may carry. A
// group's path begins with the top-level key it belongs to, which is how `legion config reference
// --json` prints each nested key under its own top-level key.
type memberGroup struct {
	Path    string
	Members []member
}

// topLevel is the top-level key a group's path begins with.
func (g memberGroup) topLevel() string {
	if cut := strings.IndexAny(g.Path, ".["); cut >= 0 {
		return g.Path[:cut]
	}
	return g.Path
}

// podDefault is the Default text of a `resources.<POD>` key the daemon fills itself: its own limit
// or request for an issue pod and for the controller's, given from defaultResources so the table
// holds no copy of the default.
func podDefault(side, issue, controller string) string {
	return "the daemon's own " + side + " for that pod: `" + issue + "` for an issue pod, `" + controller + "` for the controller's"
}

// codeWords is words as a description lists them: each in backticks, comma-separated, in order.
// The descriptions of `roles` and `role_types` list from the lists the readers read (legionNames,
// builtinTypes), so the table holds no copy of them.
func codeWords[W ~string](words []W) string {
	quoted := make([]string, len(words))
	for i, word := range words {
		quoted[i] = "`" + string(word) + "`"
	}
	return strings.Join(quoted, ", ")
}

// nestedKeys is every mapping whose nested keys carry a description, by the path an operator
// writes them under. describedMembers looks a group up by that path, so a reader that passes a
// path this list does not hold is a bug TestNoKeyBypassesTheKeyTable catches, never a value.
var nestedKeys = []memberGroup{
	{Path: "gates", Members: []member{
		{Name: "design", Default: "`[spec]`, the root issue's primary document, which the word `root-issues` also means", RequiredBy: "no",
			Description: "The design gate's steps, in the order a person approves them: `criteria` (the root issue's Verification document) and `spec` (its primary document); the empty list skips the approval, which the word `off` also means, and any other word, or a step named twice, is refused. `decisions` is refused by name: the step is gone, and decisions are nodes of the spec, which `spec` gates."},
	}},
	{Path: repositoryRenamesKey + "[]", Members: []member{
		{Name: "from", Default: "none: a pair that names no `from` is refused", RequiredBy: "yes",
			Description: "The repository as it was, which every record Legion already holds names; compared without case."},
		{Name: "to", Default: "none: a pair that names no `to` is refused", RequiredBy: "yes",
			Description: "The repository it moved to, which GitHub's events name and which the daemon calls GitHub under; compared without case."},
	}},
	{Path: leakCheckKey, Members: []member{
		{Name: "repository", Default: "`LEGION_LEAK_CHECK_REPOSITORY` in the daemon's environment", RequiredBy: "when `manifest_sha256` is set: the two are set together or not at all",
			Description: "The repository the shared public leak check is published from, as `owner/name`: its `leak-check` directory at the tag the worker image pins (`LEGION_LEAK_CHECK_TAG`) is what the daemon reads, with a read-only token of its implement App, and pushes to every pod."},
		{Name: "manifest_sha256", Default: "`LEGION_LEAK_CHECK_MANIFEST_SHA256` in the daemon's environment", RequiredBy: "when `repository` is set: the two are set together or not at all",
			Description: "The check's manifest digest at that tag, 64 lowercase hex digits: the sha256 of the `sha256sum` lines of `public-leak-check.sh`, `public_leak_check.py`, `README.md` and `must-pass-lines.txt`, in that order, which `(cd leak-check && sha256sum public-leak-check.sh public_leak_check.py README.md must-pass-lines.txt) | sha256sum` prints. Every role is told it, a role pod starts no agent unless its install's manifest digest is it, and a role refuses every write for want of a check or under a check whose manifest digest is anything else, so a launcher script edited beside an unchanged program is refused. It does not decide which `legion gh` calls the check alone reads: a call that writes nothing is read so only where the check's program hashes to the digest the release's read rule was proven against, which the release compiles in."},
	}},
	{Path: hooksKey + "[]", Members: []member{
		{Name: "name", Default: "none: a hook that names no `name` is refused", RequiredBy: "yes",
			Description: "The hook's own name, which every prompt it publishes carries and which is named once in the file."},
		{Name: "on", Default: "none: a hook that names no `on` is refused", RequiredBy: "yes",
			Description: "The event the hook stands on: `work_back`, a move to an earlier phase, is the one event the daemon has."},
		{Name: "moves", Default: "`any`, every move back", RequiredBy: "no",
			Description: "The moves back the hook counts, each written `<from>-<to>` of two workflow phases, or the word `any`; the empty list is refused, since it selects nothing."},
		{Name: "every", Default: "none: a hook that names no `every` is refused", RequiredBy: "yes",
			Description: "How many of the moves it counts fire the hook: it fires when those counts, added up, are a whole multiple of this number."},
		{Name: "roles", Default: "none: a hook that names no `roles` is refused", RequiredBy: "yes",
			Description: "The roles its words are put in front of, at least one of implementer, tester, reviewer, planner and merger; the architect is refused, since the daemon's own wake to an architect is a notice."},
		{Name: "prompt", Default: "the words come from `prompt_file`", RequiredBy: "when the hook names no `prompt_file`: a hook carries the words it puts in front of its roles",
			Description: "The words themselves, written in the file."},
		{Name: "prompt_file", Default: "the words come from `prompt`", RequiredBy: "when the hook names no `prompt`: a hook carries the words it puts in front of its roles",
			Description: "A file the words are read from at boot, resolved against the directory of the file that set it, as `instructions` is; a missing, unreadable or empty one refuses the boot."},
	}},
	{Path: rolesKey + ".<NAME>", Members: []member{
		{Name: "type", Default: "none: a role that names no type is refused", RequiredBy: "yes",
			Description: "The role's type: one of Legion's five (" + codeWords(builtinTypes) + ") or a type `role_types` names."},
		{Name: "prompt_file", Default: "none: a role that names no prompt file is refused", RequiredBy: "yes",
			Description: "The file of the deployment's own words for the role, resolved against the directory of the file that set it, as a hook's `prompt_file` is; boot, `legion config check` and `legion probe-boot` read it as they read a hook's, and refuse one that is missing, unreadable or empty."},
		{Name: "model", Default: "the role names no model", RequiredBy: "no",
			Description: "The name of the role's model, a non-empty string that does not begin with `-` and holds no white space, no control character and no format character, since it is one argument of the agent's command line and is printed as written: a leading hyphen would make it an option, white space would split it, and a control or a format character would not print as written; `legion config check` and the state's settings show it as written where it holds no token's run, and the key `roles.<NAME>.model` in its place otherwise."},
		{Name: "github_app", Default: "`review`", RequiredBy: "no",
			Description: "The GitHub App the role names, `implement` or `review`; a role of the type `review` may name `review` alone."},
	}},
	{Path: "capabilities", Members: []member{
		{Name: "decided", Default: "every capability the deployment leaves open is reported open", RequiredBy: "no",
			Description: "Each worker capability this deployment decides, mapped to the reason the capability report shows in the gap's place."},
	}},
	{Path: "github_apps", Members: []member{
		{Name: "implement", Default: "none: a file that names no implement App is refused", RequiredBy: "yes",
			Description: "The App the implementer and the merger work as, whose token clones every pod's workspace and pushes and lands the change; no review ever comes from it."},
		{Name: "review", Default: "none: a file that names no review App is refused", RequiredBy: "yes",
			Description: "The App every other role works as — architect, planner, tester and reviewer — whose token writes the reviews and the check runs the implement App may not."},
		{Name: "one_app_for_both_roles", Default: "false: the boot refuses one App for both roles", RequiredBy: "no",
			Description: "For a test deployment alone, which runs every role as one App: the Claude Code test deployment (`scripts/e2e/claude-backend-tmux.sh`) in a Legion pod, whose secrets broker serves no review App. Set true, the loader refuses two different `app_id`s, the boot takes one bot login for both roles, and the engine reads that App's pushes and reviews as the review App's (`byReviewApp`), which a deployment with a reviewer step must not do."},
	}},
	{Path: "github_apps.<APP>", Members: []member{
		{Name: "app_id", Default: "none: an App that names no id is refused", RequiredBy: "yes",
			Description: "The App's numeric id, which every token the daemon mints from it is asked for under."},
		{Name: "private_key", Default: "the App's credential comes from one of the other three keys", RequiredBy: "when the App names none of `private_key_command`, `private_key_secret` and `token_command`: an App carries exactly one credential",
			Description: "The App's private key as the PEM itself, which the daemon mints each agent's token with."},
		{Name: "private_key_command", Default: "the App's credential comes from one of the other three keys", RequiredBy: "when the App names none of `private_key`, `private_key_secret` and `token_command`: an App carries exactly one credential",
			Description: "A command the daemon runs whose output is that PEM, for a key kept outside this file."},
		{Name: "private_key_secret", Default: "the App's credential comes from one of the other three keys", RequiredBy: "when the App names none of `private_key`, `private_key_command` and `token_command`: an App carries exactly one credential",
			Description: "The secretsd key holding that PEM, as one key name with no whitespace in it."},
		{Name: "token_command", Default: "the App's credential comes from one of the other three keys", RequiredBy: "when the App names none of `private_key`, `private_key_command` and `private_key_secret`: an App carries exactly one credential",
			Description: "A command that prints an installation token the daemon uses in the App's place; its own answer names each installation, which is why `installations` may not be set beside it."},
		{Name: "installations", Default: "the daemon finds each owner's installation itself", RequiredBy: "no",
			Description: "The App's installation id for each owner, where the deployment pins them rather than letting the daemon look each one up."},
	}},
	{Path: "projects.<KEY>", Members: []member{
		{Name: "commit_issue_trailer_repos", Default: "a pane stamps no commit with its issue key", RequiredBy: "no",
			Description: "The repositories whose commits carry their issue key, as the `Dispatch: <KEY>` trailer the pane's jj appends, so a squash landing the branch carries the key; the load checks each name's shape and refuses two names of one repository, and a pane working any other repository stamps nothing."},
		{Name: "default_steps", Default: "`[" + strings.Join(defaultStepWords, ", ") + "]`, today's line up to the owner's acceptance", RequiredBy: "no",
			Description: "The steps a task runs when its plan block names neither steps nor a sub-owner, and the steps of the one task of an issue whose owner gives no plan or whose experiment's group takes none, each entry one step: a role, or a role and the key of its agent, as `acceptance:owner`; Legion's merge, with its retro beside it, follows them, and the loader refuses an empty list and each list this release would refuse as a task's steps, with the reason. A key of these steps, as of a plan's, keeps the name of its agent on every issue that runs them, so a later plan its owner gives such an issue, whose step of that name's role has no key, is refused naming that key, which the owner never wrote. Name it only once every daemon that reads the file runs this release: an earlier daemon refuses the whole file (`Unknown key \"projects.<KEY>.default_steps\"`), and a daemon of the release before the one that takes keys refuses a key on a step but `acceptance:owner`, so remove each such key before a rollback past it."},
		{Name: "deploys", Default: "", RequiredBy: "no",
			Description: "Removed: the daemon no longer wakes a production check from a deploy run, so the workflows this key names configure nothing; a project that still sets it is warned about once at boot and the key is read for nothing."},
		{Name: "experiments", Default: "every tree and issue of the project runs on the deployment's own settings", RequiredBy: "no",
			Description: "The experiments this project draws its trees and issues into, by name, each naming the arms it compares and what an arm gives the units drawn into it."},
		{Name: "memory", Default: "no tree of the project is drawn into a memory group", RequiredBy: "no",
			Description: "What each tree this project opens runs with: which new trees are drawn into the memory group, and the overlays and instructions a drawn tree's roles then carry."},
		{Name: "production_check", Default: "`tester`", RequiredBy: "no",
			Description: "Who works the production check a merge closing one of this project's issues opens: `tester`, who takes its first look in the live session while the issue's other claims retire, or `off`, which opens none."},
		{Name: "slack_channels", Default: "no channel's mentions reach the project", RequiredBy: "no",
			Description: "The Slack channels whose mentions of the Legion app reach this project's controller, which answers in the thread; it needs `controller: daemon` and the secrets broker, and a channel belongs to one project."},
		{Name: "watched_workflows", Default: "`[]`: the project's controller watches no workflow", RequiredBy: "no",
			Description: "The workflows whose completed runs on their repository's default branch reach this project's controller, each `<owner>/<repo>/<file>` (a file of `.github/workflows/`, ending in `.yml` or `.yaml`) optionally followed by `@` and the trigger events that count, comma-separated; an entry with no `@` watches `schedule` runs alone. Write the owner and the repository as GitHub spells them (`gh api repos/<owner>/<repo> --jq .full_name`): a topic is case-sensitive, so an entry spelled otherwise hears nothing. A run a pull request names never reaches the controller. Needs no `controller` setting, runtime or secrets broker."},
	}},
	{Path: "projects.<KEY>.memory", Members: []member{
		{Name: "mode", Default: "`off`", RequiredBy: "no",
			Description: "Which of the project's new trees are drawn into the memory group: `off` none, `on` every one, `random` a fair coin for each; the draw is made once, when the tree's lifecycle row is created, and the tree keeps it for its whole life."},
		{Name: "config_files", Default: "none: a mode other than `off` is refused without them", RequiredBy: "when `mode` is `on` or `random`: a memory-group role reads its memory from these files",
			Description: "The Oh My Pi settings overlays every role of a memory-group tree names last in `PI_CONFIG_FILES`, after the deployment's own and the role's own, as absolute paths; under Kubernetes each must be a file one of the pod's mounts carries."},
		{Name: "instructions", Default: "a memory-group role's system prompt gains nothing", RequiredBy: "no",
			Description: "One Markdown file on the daemon's own disk, never a pod mount, whose text the daemon reads at boot, and again before each launch, and appends to every memory-group role's system prompt, after the deployment's own instructions."},
	}},
	{Path: "projects.<KEY>.experiments.<NAME>", Members: []member{
		{Name: "mode", Default: "`off`", RequiredBy: "no",
			Description: "The arm each of the project's new units is given: `off` no arm, `on` the one `on_variant` names, `random` one drawn among the variants by weight; the draw is made once and the unit keeps it."},
		{Name: "unit", Default: "`tree`", RequiredBy: "no",
			Description: "What the experiment draws one at a time: a whole `tree`, or each `issue` on its own."},
		{Name: "roles", Default: "every issue role", RequiredBy: "no",
			Description: "The Legion issue roles whose launches load the experiment's arms; a launch of another role loads none of this experiment's overlays or instructions while its unit keeps the arm it drew, so the roles that judge the work can stay out of what the experiment changes."},
		{Name: "on_variant", Default: "none: a block whose mode is `on` is refused without it", RequiredBy: "when `mode` is `on`: that mode gives every unit one named variant",
			Description: "The variant `mode: on` gives every unit, which must be one this experiment lists."},
		{Name: "variants", Default: "none: a block that lists no variant is refused", RequiredBy: "yes",
			Description: "The arms the experiment draws among, and at least two of them while the mode is not `off`, since a draw among one arm measures nothing."},
	}},
	{Path: "projects.<KEY>.experiments.<NAME>.variants[]", Members: []member{
		{Name: "name", Default: "none: an arm that names no name is refused", RequiredBy: "yes",
			Description: "The arm's name, 1 to 32 characters of a-z, 0-9 and `-`, which every draw into it records and which the experiment names once."},
		{Name: "weight", Default: "`1`", RequiredBy: "no",
			Description: "How much of a random draw this arm takes against the other arms' weights, as a whole number above zero."},
		{Name: "config_files", Default: "a unit drawn into this arm names no overlay of the arm's own", RequiredBy: "no",
			Description: "The Oh My Pi settings overlays each role the experiment reaches (`roles`) of a unit drawn into this arm names in `PI_CONFIG_FILES`, as absolute paths; the arm that names no file is the control the others are measured against."},
		{Name: "instructions", Default: "a role of a unit drawn into this arm gains nothing", RequiredBy: "no",
			Description: "One Markdown file on the daemon's own disk, which the daemon reads at boot, and again before each launch, and appends to the system prompt of each role the experiment reaches (`roles`) of a unit drawn into this arm."},
		{Name: "plan", Default: "the arm sets nothing: its issues run as with no experiment", RequiredBy: "when another arm of the experiment names it: each arm of an experiment that sets it names how its issues are done",
			Description: "How the issues of this arm are done: `owner` writes its plan, and `default` runs the project's default steps. Legion takes from the owner of a `default` issue only a version that changes nothing but the text of its running task `default`. An experiment that names it must draw for each issue (`unit: issue`), and `experiments.memory` may not name it."},
	}},
	{Path: "runtime.tmux", Members: []member{
		{Name: "pane_env", Default: "a pane is told only what the runtime tells it", RequiredBy: "no",
			Description: "Plain variables added to every pane's environment, by name; refused are `PATH`, a name the runtime sets itself, the git identity, a launch secret's `_FILE` pointer, a variable that places Oh My Pi's sessions, a provider key, a credential-shaped name and a URL value carrying a password, since a secret reaches a pane as a file and never as a value on tmux's command line."},
		{Name: "pi_config_files", Default: "a pane names no overlay but its own role's", RequiredBy: "no",
			Description: "Oh My Pi settings overlays every pane names in `PI_CONFIG_FILES`, in file order and before the pane's own `role_config_files`; a path holding `:` is refused, since that is what separates the overlays the variable names."},
		{Name: "take_over", Default: "the tmux runtime refuses a claim another runtime recorded", RequiredBy: "no",
			Description: "The runtime whose claims this daemon takes over from the project's store while a project moves onto this host, `kubernetes` being the one value accepted; stop every process of that runtime first."},
	}},
	{Path: kubernetesKey, Members: []member{
		{Name: "namespace", Default: "none: a block that names no namespace is refused", RequiredBy: "yes",
			Description: "The namespace every pod, volume, Secret and Sandbox the daemon makes lives in."},
		{Name: "image", Default: "none: a block that names no image is refused", RequiredBy: "yes",
			Description: "The worker image every agent runs from, pinned by digest (`@sha256:…`) and never by a tag, which moves under a daemon that must know exactly what it probed."},
		{Name: "storage_class", Default: "none: a block that names no class is refused, the cluster having no default for the issue volumes", RequiredBy: "yes",
			Description: "The StorageClass each issue pod's own volume is provisioned from."},
		{Name: "issue_volume", Default: "`50Gi`", RequiredBy: "no",
			Description: "How large each issue pod's own volume is, the daemon-launched controller's pod included, as a Kubernetes quantity."},
		{Name: "tree_volume", Default: "", RequiredBy: "no",
			Description: "Removed: a volume is one issue's now rather than one tree's, so its size is `issue_volume`; the loader refuses a file that still sets it."},
		{Name: "kubeconfig", Default: "the daemon's own in-cluster credentials", RequiredBy: "no",
			Description: "The kubeconfig the daemon reaches the cluster with, as a path resolved against this file's directory."},
		{Name: "context", Default: "the kubeconfig's own current context", RequiredBy: "when the kubeconfig sets no current context",
			Description: "Which context of that kubeconfig the daemon uses; naming one requires `kubeconfig`."},
		{Name: "scheduling", Default: "a pod selects no node label and tolerates no taint, so it runs on any of the cluster's general nodes", RequiredBy: "no",
			Description: "Where the pods may run on the cluster's general nodes, which they share: the node labels they select, the taints they tolerate and their priority class, and nothing else but a microVM pod's ComputeClass label and toleration."},
		{Name: "resources", Default: "both pods take the daemon's own reservations", RequiredBy: "no",
			Description: "What each of the two pods the daemon builds reserves and is bounded by: `issue`, every issue pod's, and `controller`, the daemon-launched controller's."},
		{Name: "gateway", Default: "", RequiredBy: "no",
			Description: "Removed (LEGION-270): a pod's model route is the operator's own, which `pod` carries; the loader refuses a file that still sets it."},
		{Name: "pod", Default: "a pod carries only what Legion gives it", RequiredBy: "no",
			Description: "What the operator adds to every pod Legion runs, the image probe's included: its variables, volumes, mounts and ServiceAccount, the model route among them, since Legion holds none."},
		{Name: "session_store", Default: "none: a file that names no store is refused", RequiredBy: "yes",
			Description: "Where every pod's Oh My Pi keeps its conversation: `postgres`, whose URL the providers Secret holds, or `cloudsql-iam`, which each pod signs in to over IAM; `pvc` and an omitted key are refused, since a conversation kept as a file on the pod's own disk dies with the pod and the next launch's resume fails on it."},
		{Name: "session_dsn_secret", Default: "none: `postgres` is refused without it", RequiredBy: "when `session_store` is `postgres`",
			Description: "The key of the providers Secret holding that database's `postgres://…` URL, which every pod mounts read-only; `cloudsql-iam` refuses the key rather than leaving it inert."},
		{Name: "session_database", Default: "none: `cloudsql-iam` is refused without it", RequiredBy: "when `session_store` is `cloudsql-iam`",
			Description: "The Cloud SQL database each pod signs in to over IAM, as itself or as the service account it impersonates, no URL being held anywhere; `postgres` refuses the key rather than leaving it inert."},
		{Name: "role_profiles", Default: "", RequiredBy: "no",
			Description: "Removed: an issue pod has one reservation, `resources.issue`, whose absent field takes the daemon's default; the loader refuses a file that still sets it."},
		{Name: "agent_secrets", Default: "no pod is enrolled with a secrets broker", RequiredBy: "no",
			Description: "The secrets broker every pod is enrolled with, and the daemon's own login to it."},
		{Name: "plugins", Default: "a relaunch installs the pair the release workflow linked into this binary", RequiredBy: "no",
			Description: "The exact pi-legion and pi-envoy pair a stale-plugin relaunch installs into a kept pod, in place of the image's own copies."},
		{Name: "repository_cache", Default: "every cache runs on the daemon's own sizes and intervals", RequiredBy: "no",
			Description: "The cache pod of each repository a live record names, which workspace-init uses to fill an issue pod's clone before GitHub supplies its delta."},
		{Name: "setup", Default: "a role starts its Oh My Pi with nothing run first", RequiredBy: "no",
			Description: "A command, as an argv, every role runs in its working directory with its own environment before each start of its Oh My Pi, which starts only once the command exits 0. It may install an Oh My Pi plugin marketplace from GitHub: such an install renames a directory in the role's home overlay, and gVisor's opaque mark on that directory stopped the pod's sandbox until legion-v19.18.1 mounted the overlay with `userxattr` (dispatch://INFRA-1262); a command that must stop no role skips the daemon-launched controller and exits 0 whatever step fails, as this short form does: `[/bin/sh, -c, '[ -z \"$LEGION_CONTROLLER\" ] || exit 0; cd ~ || exit 0; omp plugin marketplace remove <name> >/dev/null 2>&1; timeout 120 omp plugin marketplace add <owner>/<repo> && timeout 60 omp plugin install <plugin>@<name> --force && omp plugin enable <plugin>@<name> || echo \"skills install failed\" >&2; omp plugin marketplace remove <name> >/dev/null 2>&1; exit 0']` (docs/kubernetes.md, Configuration, gives the full example, which names the step that failed, and explains each step)."},
		{Name: "skills_repository", Default: "", RequiredBy: "no",
			Description: "Removed: a role installs its skills with Oh My Pi's own commands in `setup`; the loader refuses a file that still sets it."},
		{Name: "test_postgres", Default: "`false`", RequiredBy: "no",
			Description: "Whether every issue pod's roles container serves its own PostgreSQL for the tests that need one."},
		{Name: "test_postgres_disk", Default: "the test database stays on the pod's counted disk, an emptyDir the pod's `ephemeral_storage` limit counts", RequiredBy: "no",
			Description: "The size, as a Kubernetes quantity of at least 4Gi, of a disk of its own on the issue volume's StorageClass that each issue pod keeps its test database on, which the pod's ephemeral-storage limit does not count; a smaller disk would never show the 2 GiB free under which the launcher resets the test database, so it is refused. It requires `test_postgres: true`, and a pod already running when it is set keeps its emptyDir until the pod is replaced."},
		{Name: "idle_release", Default: "a pod quiet for ten minutes is released, and an open phase's worker is woken an hour after that", RequiredBy: "no",
			Description: "How long an issue's pod may be quiet before the daemon releases it, and how long after that release a worker whose phase is open is brought back whatever else wakes it."},
		{Name: "memory_guard", Default: "the guard runs in every gVisor issue pod and in the gVisor controller's pod, at the defaults of `memory_guard.issue_pods` and `memory_guard.controller_pod`", RequiredBy: "no",
			Description: "The memory guard in the launcher of each gVisor issue pod and of the gVisor controller's pod, which near the container's memory limit ends with SIGKILL, of the processes that are neither Legion's own nor an agent's own, the process that grew the most over its last few reads, else the largest one it has read at most once in its last two readings near the limit, else the one that grew the most since the guard's first kill while the reading stays near the limit, else the largest, a fork that still runs its parent's program counted by what it holds over its parent, and, from halfway between its act share and the limit, every process that grew over its last few reads and, where one it may end is not new to its stay near the limit, every one new to it that holds memory of its own, each a kill of its own, and tells the role whose process it was, so the pod's agents keep their turns rather than ending with the whole container; in an issue pod it also ends a role's agent where it would otherwise give a rise up and that agent grew by the floor or more since the first scan of the pod's stay near the limit, and acts again after a give-up at each further rise of 1% of the limit; a microVM pod's launcher, an issue pod's or the controller's, runs the guest memory watch instead, whatever this block says."},
		{Name: "volume_trim", Default: "every issue pod's launcher sweeps its cache roots at 85% of the volume, toward 70%, deleting nothing modified in the last 15 minutes, and reads the volume every 60 seconds", RequiredBy: "no",
			Description: "The cache trimmer in each issue pod's launcher process: when it reads the volume, at which used fraction it sweeps the pod's four cache roots, of which `$TMPDIR` gives up only Go's own build trees, toward which fraction, and how old an entry must be to be deleted."},
		{Name: "sandbox", Default: "every issue pod and the controller's pod run in gVisor", RequiredBy: "no",
			Description: "The sandbox the project's issue pods and its controller's pod run in, gVisor or a GKE Sandbox microVM, the issues whose pods run in the other one for a canary, and where a microVM pod runs; the controller's pod follows `type` alone, and the repository cache pods and the image probe run in gVisor whatever it says."},
	}},
	{Path: kubernetesKey + ".scheduling", Members: []member{
		{Name: "node_selector", Default: "a pod selects no node label but a microVM pod's ComputeClass", RequiredBy: "no",
			Description: "The node labels every pod selects, as written, which may not name `legion.dev/pool`: Legion's pods share the cluster's general nodes, and that label would set them apart on nodes of their own."},
		{Name: "tolerations", Default: "a pod tolerates no taint, so a tainted pool needs its toleration named here", RequiredBy: "no",
			Description: "The node taints every pod tolerates, each a key, an operator and an effect."},
		{Name: "priority_class", Default: "a pod runs at the namespace's own default priority", RequiredBy: "no",
			Description: "The PriorityClass every pod carries, which decides what the scheduler preempts to place it."},
	}},
	{Path: kubernetesKey + ".scheduling.tolerations[]", Members: []member{
		{Name: "key", Default: "none: a toleration that names no key is refused", RequiredBy: "yes",
			Description: "The taint key this toleration is for."},
		{Name: "operator", Default: "none: a toleration that names no operator is refused", RequiredBy: "yes",
			Description: "How the taint is matched: `Equal`, which takes the `value` beside it, or `Exists`, which takes none."},
		{Name: "value", Default: "`Equal` matches the taint whose value is empty", RequiredBy: "no",
			Description: "The taint value matched under `Equal`; `Exists` refuses it, matching the key whatever its value."},
		{Name: "effect", Default: "none: a toleration that names no effect is refused", RequiredBy: "yes",
			Description: "The taint effect tolerated: `NoSchedule`, `NoExecute` or `PreferNoSchedule`."},
	}},
	{Path: kubernetesKey + ".resources.<POD>", Members: []member{
		{Name: "cpu", Default: podDefault("limit", defaultResources.Issue.CPU, defaultResources.Controller.CPU), RequiredBy: "no",
			Description: "The CPU limit every container of the pod carries, as a Kubernetes quantity."},
		{Name: "cpu_request", Default: "the pod's own `cpu`, which is what makes a pod that raises a limit alone Guaranteed", RequiredBy: "no",
			Description: "What the scheduler reserves of that CPU, at most the limit; below the limit the pod is Burstable rather than Guaranteed."},
		{Name: "memory", Default: podDefault("limit", defaultResources.Issue.Memory, defaultResources.Controller.Memory), RequiredBy: "no",
			Description: "The memory limit every container of the pod carries; under gVisor every process of the pod draws on this one number, so the pod's whole peak must fit it."},
		{Name: "memory_request", Default: "the pod's own `memory`, which is what makes a pod that raises a limit alone Guaranteed", RequiredBy: "no",
			Description: "What the scheduler reserves of that memory, at most the limit; below the limit the pod is Burstable rather than Guaranteed."},
		{Name: "ephemeral_storage", Default: podDefault("limit", defaultResources.Issue.EphemeralStorage, defaultResources.Controller.EphemeralStorage), RequiredBy: "no",
			Description: "The pod's bound on the node's own disk — the image's content and each role's home and `/tmp`, the issue volume being its own — past which that pod alone is evicted."},
		{Name: "ephemeral_storage_request", Default: podDefault("request", defaultResources.Issue.EphemeralStorageRequest, defaultResources.Controller.EphemeralStorageRequest), RequiredBy: "no",
			Description: "What the scheduler reserves of that disk; an operator who knows the root volume raises it so no pod is placed where a full node could not hold it."},
		{Name: "requests", Default: "", RequiredBy: "no",
			Description: "Removed: a reservation is its `cpu` and `memory` limits, with `cpu_request` and `memory_request` below them where set; the loader refuses a file that still sets it."},
		{Name: "limits", Default: "", RequiredBy: "no",
			Description: "Removed: a reservation's limits are its own `cpu` and `memory`; the loader refuses a file that still sets it."},
	}},
	{Path: kubernetesKey + ".repository_cache", Members: []member{
		{Name: "volume", Default: "`20Gi`", RequiredBy: "no",
			Description: "How large the cache pod's own volume is, which holds the repository's bare clone, as a Kubernetes quantity."},
		{Name: "refresh_minutes", Default: "`10`", RequiredBy: "no",
			Description: "How long the cache waits between its fetches from GitHub, in whole minutes."},
		{Name: "retain_hours", Default: "`168`", RequiredBy: "no",
			Description: "How long a cache outlives the last live record that names its repository before the orphan sweep deletes it with its volume and its Secret, in whole hours; a live record or a launch that names the repository again before that keeps its cache."},
		{Name: "resources", Default: "the cache's container takes the daemon's own reservation", RequiredBy: "no",
			Description: "What the cache pod's one container reserves and is bounded by, in a pod reservation's own six fields."},
		{Name: "bucket", Default: "no bucket: an issue pod's clone comes from the cache's `/tar` alone", RequiredBy: "when `service_account` is set",
			Description: "The Cloud Storage bucket each cache keeps the packs it serves in, which an issue pod's provision downloads through the 15-minute signed addresses its cache gives it, falling back to `/tar`; set together with `service_account`, and both left out turn it off."},
		{Name: "service_account", Default: "the cache pods run as `pod.service_account`, as every issue pod does", RequiredBy: "when `bucket` is set",
			Description: "The Kubernetes ServiceAccount the cache pods alone run as, the one the bucket's grant goes to; it must differ from the account the issue pods run as (`pod.service_account`, or `default` while that is unset), so no issue pod holds a grant on the bucket, and from `pod.controller_service_account` where that is set, so the controller's pod holds none either."},
	}},
	{Path: kubernetesKey + ".repository_cache.resources", Members: []member{
		{Name: "cpu", Default: "`1`", RequiredBy: "no",
			Description: "The CPU limit the cache's container carries, as a Kubernetes quantity."},
		{Name: "cpu_request", Default: "the cache's own `cpu`, so a raised limit is requested in full", RequiredBy: "no",
			Description: "What the scheduler reserves of that CPU, at most the limit."},
		{Name: "memory", Default: "`4Gi`", RequiredBy: "no",
			Description: "The memory limit the cache's container carries, which its daily `git repack -a -d` of a large repository wants."},
		{Name: "memory_request", Default: "the cache's own `memory`, so a raised limit is requested in full", RequiredBy: "no",
			Description: "What the scheduler reserves of that memory, at most the limit."},
		{Name: "ephemeral_storage", Default: "`2Gi`", RequiredBy: "no",
			Description: "The cache pod's bound on the node's own disk, the bare clone living on the cache's volume rather than there."},
		{Name: "ephemeral_storage_request", Default: "`1Gi`", RequiredBy: "no",
			Description: "What the scheduler reserves of that disk, at most the limit."},
	}},
	{Path: sessionDatabaseKey, Members: []member{
		{Name: "instance", Default: "none: the block is refused without it", RequiredBy: "yes",
			Description: "The Cloud SQL instance's connection name, `project:region:instance`, or `domain:project:region:instance` for a domain-scoped project, which each pod's session proxy dials."},
		{Name: "name", Default: "none: the block is refused without it", RequiredBy: "yes",
			Description: "The database in that instance holding Oh My Pi's session tables."},
		{Name: "user", Default: "none: the block is refused without it", RequiredBy: "yes",
			Description: "The IAM login each pod signs in to that database as."},
		{Name: "impersonate_service_account", Default: "each pod signs in as itself", RequiredBy: "no",
			Description: "The email of the Google service account that each pod's session proxy impersonates and signs in as, with the pod's own credentials or, where `writer_audience` is set, with the launcher's writer token; `user` must then be that account's IAM login, its email without `.gserviceaccount.com`."},
		{Name: "writer_audience", Default: "the session proxy signs in with the pod's own credentials", RequiredBy: "no",
			Description: "The audience of a projected ServiceAccount token that only each pod's launcher reads, which is a workload identity provider's full resource name, " + ompsessions.WriterAudienceForm + "; the session proxy exchanges that token at Google's security token service and impersonates `impersonate_service_account` with it in place of the pod's own credentials, so `impersonate_service_account` is required with it, and it must differ, in both its own form and its `https:` form, from `agent_secrets.audience` and `agent_secrets.exchange_audience`, whose tokens every role of a pod reads, and from the audience of every projected `service_account_token` of `pod.volumes`, mounted or not, since every pod carries the operator's pod volumes and a `volume_mounts` entry shows one to every role of the pod."},
	}},
	{Path: podKey, Members: []member{
		{Name: "env", Default: "a pod's Oh My Pi is told only what the runtime tells it", RequiredBy: "no",
			Description: "Plain variables every pod carries — the model route's `PI_CONFIG_FILES` and endpoint settings among them — which outrank a repository's own `.env`; a credential-shaped name is refused, and `provider_keys` is where a credential goes."},
		{Name: "volumes", Default: "a pod mounts only the volumes Legion gives it", RequiredBy: "no",
			Description: "The volumes every pod carries, each named once and with exactly one source: a Secret, a ConfigMap, a projected volume, a PersistentVolumeClaim of the namespace, or an NFS export the nodes reach."},
		{Name: "volume_mounts", Default: "a volume this block declares is mounted nowhere", RequiredBy: "no",
			Description: "Where each of those volumes is mounted in every pod, read-only unless the mount says otherwise."},
		{Name: "service_account", Default: "the namespace's `default` ServiceAccount", RequiredBy: "no",
			Description: "The ServiceAccount the agents' pods run as; it needs no permission of its own, and its projected token can be the model route's credential."},
		{Name: "controller_service_account", Default: "the controller's pod runs as `service_account`", RequiredBy: "no",
			Description: "The ServiceAccount the daemon-launched controller's pod runs as in place of `service_account`, so that pod presents a cloud identity of its own; only `controller: daemon` may set it, since `controller: operator` launches no controller pod."},
	}},
	{Path: podKey + ".volumes[]", Members: []member{
		{Name: "name", Default: "none: a volume that names no name is refused", RequiredBy: "yes",
			Description: "The volume's name, which a `volume_mounts` entry mounts it by and which no other volume of the block carries."},
		{Name: "secret", Default: "the volume's content comes from one of the other four sources", RequiredBy: "when the volume names none of `config_map`, `projected`, `persistent_volume_claim` and `nfs`: a volume has exactly one source",
			Description: "A Secret of the daemon's namespace as the volume's content, with the keys it projects and the mode of every file."},
		{Name: "config_map", Default: "the volume's content comes from one of the other four sources", RequiredBy: "when the volume names none of `secret`, `projected`, `persistent_volume_claim` and `nfs`: a volume has exactly one source",
			Description: "A ConfigMap of the daemon's namespace as the volume's content, with the keys it projects and the mode of every file."},
		{Name: "projected", Default: "the volume's content comes from one of the other four sources", RequiredBy: "when the volume names none of `secret`, `config_map`, `persistent_volume_claim` and `nfs`: a volume has exactly one source",
			Description: "Several sources projected into the one volume: ServiceAccount tokens, Secrets and ConfigMaps together."},
		{Name: "persistent_volume_claim", Default: "the volume's content comes from one of the other four sources", RequiredBy: "when the volume names none of `secret`, `config_map`, `projected` and `nfs`: a volume has exactly one source",
			Description: "An existing share as the volume's content, through a PersistentVolumeClaim the operator made in the daemon's namespace; one volume names a claim, never two."},
		{Name: "nfs", Default: "the volume's content comes from one of the other four sources", RequiredBy: "when the volume names none of `secret`, `config_map`, `projected` and `persistent_volume_claim`: a volume has exactly one source",
			Description: "An NFS export the nodes reach as the volume's content, mounted by the node's own NFS client."},
	}},
	{Path: podKey + ".volumes[].secret", Members: []member{
		{Name: "name", Default: "none: a source that names no object is refused", RequiredBy: "yes",
			Description: "The Secret of the daemon's namespace this volume holds, which must exist with every key the volume asks of it, or the image probe refuses the boot naming it."},
		{Name: "items", Default: "every key of that Secret becomes a file of its own name", RequiredBy: "no",
			Description: "The keys of that Secret the volume projects, each with the file it becomes."},
		{Name: "default_mode", Default: "Kubernetes' own `0644`, which every user in the pod can read", RequiredBy: "no",
			Description: "The mode of every file this source projects, in octal digits after a leading `0` or `0o` and from 0 to 0777; a mode written in decimal is refused, since `440` would be 0670."},
	}},
	{Path: podKey + ".volumes[].secret.items[]", Members: []member{
		{Name: "key", Default: "none: an item that names no key is refused", RequiredBy: "yes",
			Description: "The key of that Secret or ConfigMap this item projects."},
		{Name: "path", Default: "none: an item that names no path is refused", RequiredBy: "yes",
			Description: "The file that key becomes, under the volume's own root."},
	}},
	{Path: podKey + ".volumes[].config_map", Members: []member{
		{Name: "name", Default: "none: a source that names no object is refused", RequiredBy: "yes",
			Description: "The ConfigMap of the daemon's namespace this volume holds, which must exist with every key the volume asks of it, or the image probe refuses the boot naming it."},
		{Name: "items", Default: "every key of that ConfigMap becomes a file of its own name", RequiredBy: "no",
			Description: "The keys of that ConfigMap the volume projects, each with the file it becomes; the item's own lines are the `secret.items[]` ones, which the items of every Secret and ConfigMap source are read against."},
		{Name: "default_mode", Default: "Kubernetes' own `0644`, which every user in the pod can read", RequiredBy: "no",
			Description: "The mode of every file this source projects, in octal digits after a leading `0` or `0o` and from 0 to 0777; a mode written in decimal is refused, since `440` would be 0670."},
	}},
	{Path: podKey + ".volumes[].persistent_volume_claim", Members: []member{
		{Name: "name", Default: "none: a claim source that names no claim is refused", RequiredBy: "yes",
			Description: "The PersistentVolumeClaim of the daemon's namespace the pods mount, by the name Kubernetes holds it under; whether a pod writes the share is its `volume_mounts` entry's `read_only`."},
	}},
	{Path: podKey + ".volumes[].nfs", Members: []member{
		{Name: "server", Default: "none: an NFS source that names no server is refused", RequiredBy: "yes",
			Description: "The NFS server the nodes mount from, an IP address or an ASCII DNS name with no scheme, port, path or brackets, and neither the node itself nor the unspecified address."},
		{Name: "path", Default: "none: an NFS source that names no export is refused", RequiredBy: "yes",
			Description: "The export on that server, as a clean absolute path."},
	}},
	{Path: podKey + ".volumes[].projected", Members: []member{
		{Name: "sources", Default: "none: a projected volume with no source is refused", RequiredBy: "yes",
			Description: "What is projected into the one volume, at least one source and each exactly one of a ServiceAccount token, a Secret and a ConfigMap."},
	}},
	{Path: podKey + ".volumes[].projected.sources[]", Members: []member{
		{Name: "service_account_token", Default: "the source's content comes from a `secret` or a `config_map` instead", RequiredBy: "when the source names neither `secret` nor `config_map`: a source projects exactly one thing",
			Description: "A token of the pods' own ServiceAccount, written into the volume for the audience and lifetime this source names."},
		{Name: "secret", Default: "the source's content comes from a `service_account_token` or a `config_map` instead", RequiredBy: "when the source names neither `service_account_token` nor `config_map`: a source projects exactly one thing",
			Description: "A Secret of the daemon's namespace projected into the volume, with the keys it projects; the mode is the whole volume's, so no source of one sets `default_mode`."},
		{Name: "config_map", Default: "the source's content comes from a `service_account_token` or a `secret` instead", RequiredBy: "when the source names neither `service_account_token` nor `secret`: a source projects exactly one thing",
			Description: "A ConfigMap of the daemon's namespace projected into the volume, with the keys it projects; the mode is the whole volume's, so no source of one sets `default_mode`."},
	}},
	{Path: podKey + ".volumes[].projected.sources[].secret", Members: []member{
		{Name: "name", Default: "none: a source that names no object is refused", RequiredBy: "yes",
			Description: "The Secret of the daemon's namespace this source projects, which must exist with every key the volume asks of it."},
		{Name: "items", Default: "every key of that Secret becomes a file of its own name", RequiredBy: "no",
			Description: "The keys of that Secret the volume projects, each with the file it becomes; the item's own lines are the `secret.items[]` ones, which the items of every Secret and ConfigMap source are read against."},
	}},
	{Path: podKey + ".volumes[].projected.sources[].config_map", Members: []member{
		{Name: "name", Default: "none: a source that names no object is refused", RequiredBy: "yes",
			Description: "The ConfigMap of the daemon's namespace this source projects, which must exist with every key the volume asks of it."},
		{Name: "items", Default: "every key of that ConfigMap becomes a file of its own name", RequiredBy: "no",
			Description: "The keys of that ConfigMap the volume projects, each with the file it becomes; the item's own lines are the `secret.items[]` ones, which the items of every Secret and ConfigMap source are read against."},
	}},
	{Path: podKey + ".volumes[].projected.sources[].service_account_token", Members: []member{
		{Name: "audience", Default: "the API server's own audience, which the daemon's own API accepts", RequiredBy: "no",
			Description: "The audience this token is issued for, which the service reading it checks; it may not still hold a `${…}` placeholder, since nothing in Legion expands one and every call made with such a token would be refused."},
		{Name: "expiration_seconds", Default: "the API server's own lifetime for a projected token, an hour", RequiredBy: "no",
			Description: "How long each token lives before the kubelet replaces it in place, and never under 600 seconds, which is the shortest the API server issues."},
		{Name: "path", Default: "none: a token projection that names no path is refused", RequiredBy: "yes",
			Description: "The file the token is written to, under the volume's own root."},
	}},
	{Path: podKey + ".volume_mounts[]", Members: []member{
		{Name: "volume", Default: "none: a mount that names no volume is refused", RequiredBy: "yes",
			Description: "Which `volumes` entry this mount carries into every pod, by its name."},
		{Name: "mount_path", Default: "none: a mount that names no path is refused", RequiredBy: "yes",
			Description: "Where that volume is mounted in every pod, as a clean absolute path no other mount of the operator's takes."},
		{Name: "sub_path", Default: "the whole volume is mounted there", RequiredBy: "no",
			Description: "The one file or directory of the volume mounted at that path, as a path inside the volume; a file mounted this way is never refreshed in a running pod, so a changed file reaches a role once its pod is replaced."},
		{Name: "read_only", Default: "`true`", RequiredBy: "no",
			Description: "Whether the pod may only read what is mounted; a share no mount of it writes is read-only at its source as well, so the node mounts an export `-o ro` and the kubelet changes no ownership on it."},
	}},
	{Path: agentSecretsKey, Members: []member{
		{Name: "url", Default: "none: a block that names no broker is refused", RequiredBy: "yes",
			Description: "The secrets broker every pod is enrolled with, as an absolute URL with no path, query, fragment or user, and `https` unless its host is a loopback address."},
		{Name: "token_file", Default: "none: a block that names no token file is refused", RequiredBy: "yes",
			Description: "The absolute path the daemon's own projected ServiceAccount token for the broker's audience is mounted at; the daemon logs in with it at every start and keeps logging in, and the broker's `BROKER_SERVICE_LOGINS` names that account."},
		{Name: "operator", Default: "", RequiredBy: "no",
			Description: "Removed: the daemon logs in with its own ServiceAccount token, which no person approves, so the block names no approver; the loader refuses a file that still sets it."},
		{Name: "audience", Default: "`" + DefaultAgentSecretsAudience + "`", RequiredBy: "no",
			Description: "The audience of the projected token the daemon presents to the broker."},
		{Name: "token_expiry_seconds", Default: "`3600`", RequiredBy: "no",
			Description: "How long a worker's broker token lives, between 600 and 3600 seconds, the API server issuing none under 600."},
		{Name: "exchange_audience", Default: "no pod carries an identity the broker's exchange trades", RequiredBy: "no",
			Description: "The audience of a second projected token every enrolled pod carries for an hour at a time, which each role is told of as `AGENT_SECRETS_MACHINE_IDENTITY=kubernetes` and `AGENT_SECRETS_MACHINE_TOKEN_FILE`, so the pod's sessions trade it at the broker's exchange (`BROKER_EXCHANGE_K8S_AUDIENCE`) for a broker token of their own; never `audience` itself, and never `runtime.kubernetes.sandbox.microvm.metadata.workload_pool` while that `metadata` is set and an issue pod runs in a microVM. A pod's own trade waits for three changes of plan E, and this release holds all three: in its daemon and its worker image, t-e-53, which makes a role trade with its own key, and t-e-39, which has the daemon choose each Oh My Pi role's session id rather than take its agent's report; and in its broker, t-e-41, which binds each session name registered at `POST /v1/oauth/exchange/pod-sessions` to the daemon that registered it, since before it any `BROKER_SERVICE_LOGINS` account can register a pod, its own daemon's among them, for another claim's session. Set `exchange_audience` only once your daemon, its worker image and its broker run this release or a later one, and only once the broker's `BROKER_POD_REGISTRARS` pairs the daemon's login account with its pods' account, since a broker with that list unset refuses every registration. The worker image must also carry an Oh My Pi that takes `--session-id`, which each new Oh My Pi role starts with: the cybermonklabs/oh-my-pi releases from v18.18.6-sami.20261117-074351 take it, the Oh My Pi this release pins among them. While the key is set, the boot refuses a worker image whose Oh My Pi does not take the flag. The daemon already holds each session id to the claim of its project that first recorded it (t-e-54) and registers no session another of its claims holds."},
	}},
	{Path: pluginsKey, Members: []member{
		{Name: "pi_legion", Default: "the pair the release workflow linked into this binary, which `legion version`'s second line names", RequiredBy: "when `pi_envoy` is set: a relaunch installs the pair together or not at all",
			Description: "The exact `@sjawhar/pi-legion` a stale-plugin relaunch installs into a kept pod, as an exact version, an absolute tarball path or an http(s) URL the pod can read, never a dist-tag or a range."},
		{Name: "pi_envoy", Default: "the pair the release workflow linked into this binary, which `legion version`'s second line names", RequiredBy: "when `pi_legion` is set: a relaunch installs the pair together or not at all",
			Description: "The exact `@sjawhar/pi-envoy` that relaunch installs beside it, in the same three forms."},
	}},
	{Path: kubernetesKey + ".volume_trim", Members: []member{
		{Name: "enabled", Default: "`true`", RequiredBy: "no",
			Description: "Whether the daemon hands each issue pod's launcher the trimmer's settings; `false` hands it none, and its trimmer then reads and deletes nothing."},
		{Name: "high_percent", Default: "`85`", RequiredBy: "no",
			Description: "The used fraction of the issue volume, as `df` computes it, at or above which the trimmer sweeps, a whole percentage from 1 to 99."},
		{Name: "low_percent", Default: "`70`", RequiredBy: "no",
			Description: "The used fraction the sweep stops deleting at, if nothing stops it sooner, a whole percentage that must be below `high_percent`, which the loader refuses otherwise."},
		{Name: "min_age_minutes", Default: "`15`", RequiredBy: "no",
			Description: "How long nothing in an entry may have been modified before the sweep may delete it, an hour more in the Go build cache, as Go's own trim judges it; at most a week."},
		{Name: "interval_seconds", Default: "`60`", RequiredBy: "no",
			Description: "How often the trimmer reads the volume, at most an hour; `0` is refused."},
	}},
	{Path: kubernetesKey + ".idle_release", Members: []member{
		{Name: "idle_minutes", Default: "`10`", RequiredBy: "no",
			Description: "How long an issue's pod may be quiet before the daemon releases it, suspending every claim of the released pod with the source `released`; `0` is the one zero the block accepts and releases no pod at all."},
		{Name: "backstop_minutes", Default: "`60`", RequiredBy: "no",
			Description: "How long after the release a released worker is brought back whatever else wakes it; a backstop below `idle_minutes` is refused, since it would wake a pod the daemon has only just released."},
	}},
	{Path: kubernetesKey + ".memory_guard", Members: []member{
		{Name: "issue_pods", Default: "the guard on, at the defaults of each of its members", RequiredBy: "no",
			Description: "The guard's settings for every issue pod; a launcher reads them on the daemon's answer to each hello, so a change reaches running pods with no pod replaced."},
		{Name: "controller_pod", Default: "the guard on, at the defaults of each of its members", RequiredBy: "no",
			Description: "The guard's settings for the project controller's pod under `controller: daemon` in gVisor, whose launcher runs it as PID 1 of the pod's one container; it reads them on the daemon's answer to each hello, as an issue pod's launcher does, so a change reaches the running pod with no pod replaced; a microVM controller pod's launcher runs the guest memory watch instead, whatever this says."},
	}},
	{Path: kubernetesKey + ".memory_guard.issue_pods", Members: []member{
		{Name: "enabled", Default: "`true`", RequiredBy: "no",
			Description: "Whether the guard runs in gVisor issue pods; `false` turns it off at each launcher's next hello, and until that answer a launcher runs it at the settings it last took, or at the defaults where it has taken none; a microVM issue pod's launcher runs the guest memory watch instead, whatever this says."},
		{Name: "act_percent", Default: "`75`", RequiredBy: "no",
			Description: "The share of the container's memory limit, from 50 to 90, at which the pod's anonymous memory makes the guard end, of the processes it may end, the process that grew the most over its last few reads, else the largest one it has read at most once in its last two readings near the limit, else the one that grew the most since the guard's first kill while the reading stays near the limit, else the largest, a fork that still runs its parent's program counted by what it holds over its parent; it reads their sizes from 10% of the limit below it (65% at 75); it defaults to 75, below every kill point read in INFRA's gVisor issue pods, five of which ended a pod whose last reading was 85.24% to 89.65% of the limit, where the controller pod's defaults to 85, and a project whose pods lose more room at 75 than they need can set its own; where it is not set, the daemon sends 75 only to a launcher whose hello says that its guard acts again after a give-up, and 85 to every other issue pod launcher, one of an earlier image, whose guard reads nothing after a give-up while the reading stays at or above the mark; a value set here is sent to every issue pod launcher; it also sets the urgent share, halfway from it to the limit (87.5% at 75), at or above which the guard ends at one reading every process that grew over its last few reads and, where a process it may end is not new to its stay near the limit, every one new to it that holds memory of its own; the highest is 90, so that the urgent share stays at most 95%, below the kill point measured at 4 GiB."},
		{Name: "floor_percent", Default: "`10`", RequiredBy: "no",
			Description: "The share of the limit, from 1 to 50, that the processes the guard may end must hold between them before it ends one; below it the guard ends nothing and logs that it stopped."},
		{Name: "wait_seconds", Default: "`5`", RequiredBy: "no",
			Description: "The longest the guard waits, from 1 to 60 seconds, after the kills of a reading for the killed processes to exit; from their exit, or from the end of the wait where one has not exited, the guard ends the next process at a reading still at the mark where the reading has fallen since the kills or a process it may end has grown since them, and it stops for that rise once the wait has passed with neither."},
		{Name: "interval_milliseconds", Default: "`100`", RequiredBy: "no",
			Description: "How often, from 50 to 5000 milliseconds, the guard reads the pod's anonymous memory and the container's limit."},
	}},
	{Path: kubernetesKey + ".memory_guard.controller_pod", Members: []member{
		{Name: "enabled", Default: "`true`", RequiredBy: "no",
			Description: "Whether the guard runs in the launcher that is PID 1 of the project controller's pod under `controller: daemon` in gVisor; `false` turns it off at that launcher's next hello, and until that answer the launcher runs it at the settings it last took, or at the defaults where it has taken none; a microVM controller pod's launcher runs the guest memory watch instead, whatever this says."},
		{Name: "act_percent", Default: "`85`", RequiredBy: "no",
			Description: "The share of the controller's container's memory limit, from 50 to 90, at which the pod's anonymous memory makes the guard end, of the processes it may end, the process that grew the most over its last few reads, else the largest one it has read at most once in its last two readings near the limit, else the one that grew the most since the guard's first kill while the reading stays near the limit, else the largest, a fork that still runs its parent's program counted by what it holds over its parent; it defaults to 85, where an issue pod's defaults to 75, and the controller pod's guard starts at 85 before the daemon's first answer in either of the launcher's forms; it also sets the urgent share, halfway from it to the limit (92.5% at 85), at or above which the guard ends at one reading every process that grew over its last few reads and, where a process it may end is not new to its stay near the limit, every one new to it that holds memory of its own; the highest is 90, so that the urgent share stays at most 95%, below the kill point measured at 4 GiB."},
		{Name: "floor_percent", Default: "`10`", RequiredBy: "no",
			Description: "The share of the controller's container's limit, from 1 to 50, that the processes the guard may end must hold between them before it ends one; below it the guard ends nothing and logs that it stopped."},
		{Name: "wait_seconds", Default: "`1`", RequiredBy: "no",
			Description: "The longest the controller's pod's guard waits, from 1 to 60 seconds, after the kills of a reading for the killed processes to exit; from their exit, or from the end of the wait where one has not exited, the guard ends the next process at a reading still at the mark where the reading has fallen since the kills or a process it may end has grown since them, and it stops for that rise once the wait has passed with neither."},
		{Name: "interval_milliseconds", Default: "`100`", RequiredBy: "no",
			Description: "How often, from 50 to 5000 milliseconds, the controller's pod's guard reads the pod's anonymous memory and the container's limit."},
	}},
	{Path: kubernetesKey + ".sandbox", Members: []member{
		{Name: "type", Default: "`gvisor`", RequiredBy: "no",
			Description: "The sandbox of every issue pod of the project and of its controller's pod: `gvisor` or `microvm`; a change moves the controller's pod at its next launch that installs nothing, and a suspend and resume of its claim moves it at once where the resume installs nothing."},
		{Name: "canary_issues", Default: "`[]`", RequiredBy: "no",
			Description: "The issue keys, each exact and named once, whose pods run in the sandbox `type` does not name: in a microVM on a gVisor project, in gVisor on a microVM project; the list never moves the controller's pod."},
		{Name: "microvm", Default: "none: a block that an issue pod in a microVM needs and the file leaves out is refused", RequiredBy: "when `type` is `microvm` or `canary_issues` names an issue",
			Description: "Where a microVM pod runs: its ComputeClass, its RuntimeClass and guest memory, a microVM issue pod's workspace volume's StorageClass and the pod-local metadata endpoint; a block while no issue pod runs in a microVM is read and does nothing."},
	}},
	{Path: kubernetesKey + ".sandbox.microvm", Members: []member{
		{Name: "compute_class", Default: "none: refused while an issue pod runs in a microVM", RequiredBy: "when `type` is `microvm` or `canary_issues` names an issue",
			Description: "The GKE ComputeClass whose nodes run the microVM pods, which a microVM pod selects by `cloud.google.com/compute-class` in place of any class `scheduling.node_selector` names, and whose taint it tolerates."},
		{Name: "runtime_class", Default: "`" + defaultMicroVMRuntimeClass + "`", RequiredBy: "no",
			Description: "The RuntimeClass every microVM pod runs under, an issue's and the controller's, named as a Kubernetes DNS-1123 subdomain (lowercase letters, digits, `-` and `.`, starting and ending with a letter or digit, in at most 253 characters), such as one whose fixed overhead leaves room for `default_memory`; a change replaces each running microVM pod, an issue's once it drains, at its idle release, and the controller's at its next launch that installs nothing, and a gVisor pod runs under `gvisor` whatever this says."},
		{Name: "default_memory", Default: "`" + strconv.Itoa(defaultMicroVMMemory) + "`", RequiredBy: "no",
			Description: "The memory, in MiB and above 0, each microVM pod's guest boots with before its container's limit is added, which the pod asks of Kata by the annotation `io.katacontainers.config.hypervisor.default_memory`; past the RuntimeClass's fixed overhead it lets the guest outgrow the room the node keeps for it, a change replaces each running microVM pod as `runtime_class` does, and a gVisor pod carries no such annotation."},
		{Name: "storage_class", Default: "`runtime.kubernetes.storage_class`", RequiredBy: "no",
			Description: "The StorageClass a microVM issue pod's own workspace volume is provisioned from; the controller's disk stays on `runtime.kubernetes.storage_class` in either sandbox."},
		{Name: "keep_volume", Default: "`false`", RequiredBy: "no",
			Description: "Whether each microVM issue pod's workspace volume is a claim that its issue's Sandbox owns, which stays through the pod's ends and the issue's idle releases and is deleted with the Sandbox; a gVisor issue pod's volume ends with its pod whatever this says."},
		{Name: "metadata", Default: "a microVM pod's launcher serves no metadata endpoint", RequiredBy: "no",
			Description: "Has each microVM pod's launcher serve the metadata server's paths for the pod's own account at `127.0.0.1:8169`, exchanging the pod's projected token at Google's Security Token Service, for a microVM pod that does not reach the node's metadata server."},
	}},
	{Path: kubernetesKey + ".sandbox.microvm.metadata", Members: []member{
		{Name: "workload_pool", Default: "none: a block that names no pool is refused", RequiredBy: "yes",
			Description: "The cluster's Workload Identity pool, `<PROJECT_ID>.svc.id.goog`: the projected token's audience, and the account and project the endpoint answers."},
		{Name: "identity_provider", Default: "none: a block that names no provider is refused", RequiredBy: "yes",
			Description: "The cluster's identity provider, `https://container.googleapis.com/v1/projects/<PROJECT_ID>/locations/<LOCATION>/clusters/<CLUSTER>`, which with the pool makes the token exchange's audience."},
	}},
}

// nestedByPath is nestedKeys by path, which describedMembers looks a group up in.
var nestedByPath = func() map[string]*memberGroup {
	byPath := make(map[string]*memberGroup, len(nestedKeys))
	for i := range nestedKeys {
		byPath[nestedKeys[i].Path] = &nestedKeys[i]
	}
	return byPath
}()

// ConfigKey is one top-level key as `legion config reference --json` prints it: the key table's
// own four columns, and beneath them the nested keys that belong to this key, so a generator of
// the documentation site renders one section per top-level key and one table of the nested keys
// under it. Nested is never null.
type ConfigKey struct {
	Name        string            `json:"name"`
	Default     string            `json:"default"`
	Required    string            `json:"required"`
	Description string            `json:"description"`
	Nested      []ConfigNestedKey `json:"nested"`
}

// ConfigNestedKey is one nested key of that entry: Path is the mapping an operator writes it
// under, with `<KEY>` for a project key and `[]` for a sequence entry, so Path and Name joined
// with a dot are the key as it is written.
type ConfigNestedKey struct {
	Path        string `json:"path"`
	Name        string `json:"name"`
	Default     string `json:"default"`
	Required    string `json:"required"`
	Description string `json:"description"`
}

// ConfigReference is the key table as `legion config reference --json` prints it: every top-level
// key in table order, each with its described nested keys in nestedKeys order. It reads no file
// and no daemon.
func ConfigReference() []ConfigKey {
	entries := make([]ConfigKey, len(topLevelKeys))
	for index, row := range topLevelKeys {
		entry := ConfigKey{
			Name:        row.Name,
			Default:     row.Default,
			Required:    row.RequiredBy,
			Description: row.Description,
			Nested:      []ConfigNestedKey{},
		}
		for _, group := range nestedKeys {
			if group.topLevel() != row.Name {
				continue
			}
			for _, key := range group.Members {
				entry.Nested = append(entry.Nested, ConfigNestedKey{
					Path:        group.Path,
					Name:        key.Name,
					Default:     key.Default,
					Required:    key.RequiredBy,
					Description: key.Description,
				})
			}
		}
		entries[index] = entry
	}
	return entries
}
