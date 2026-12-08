package daemon

import (
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"

	"github.com/sjawhar/envoy/pgdsn"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/natsauth"
	"github.com/sjawhar/legion/daemon/internal/podsafety"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/sandbox"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// bootReads is what boot reads from the configuration, the daemon's environment and the files they
// name before it writes anything (readBoot).
type bootReads struct {
	project, operatorToken, dispatchToken string
	secrets                               map[string]string
	paneNatsUser                          string             // the pane seed's user's public key, "" with no pane seed
	nats                                  natsConnection     // the user the daemon's own NATS connection authenticates as
	privateNameRules                      *leakguard.RuleSet // compiled from the launch secret leakguard.RulesSecret; nil when the deployment names no rule file
	instructions                          []byte             // nil when the configuration names none
	planGuidance                          []byte             // nil when the configuration names none
	variantInstructions                   []variantInstructions
	hookPrompts                           map[string]string // the words of each hook whose prompt_file names a file, by hook name; nil while no hook names one
	rolePrompts                           []rolePrompt      // the words read for each role with a configured prompt file
	tmux                                  tmuxReads         // runtime: tmux
	sandbox                               sandboxReads      // runtime: kubernetes
	// warnings are the lines of what the operator configured that the daemon takes and warns of
	// (checkOperatorConfig).
	warnings []string
}

// variantInstructions is one declared variant's instructions file as boot read it: the experiment
// and the arm that name it, and the operator's file verbatim. Boot writes one copy per entry
// under the state directory (writeInstructionsCopies), named and headed as the arm's declaration
// says (config.Variant.MemoryBlock), each launch reads the file again into that copy
// (instructionsCopies.refresh), and a launch's prompt ends with the copies of the arms its unit was
// drawn into.
type variantInstructions struct {
	experiment string
	variant    config.Variant
	contents   []byte
}

// rolePrompt records a role prompt boot read and how to read it again before a launch.
// The source is the path as diagnostics may show it, not necessarily the actual path.
type rolePrompt struct {
	name   claim.Role
	source string
	words  []byte
	read   func() ([]byte, error)
}

// readBoot is every refusal boot makes from the configuration, the daemon's environment (lookup,
// and getenv for the OMP invocation) and the files they name, writing nothing: the project key's
// shape (config.CheckProjectKey), the project token, the operator bearer's file, operator
// configuration colliding with Legion's own (checkOperatorConfig, whose warnings it logs on log,
// each as it reads), the daemon's service token set beside a setting of its own NATS nkey seed
// (natsauth.RefuseServiceTokenBesideDaemonSeed, on presence alone, before the launch secrets or
// any seed is read, so the refusal names both settings whatever the pane seed's file holds), the
// launch secrets (readLaunchSecrets), the deployment's private-name rule file among them, which it
// compiles (compilePrivateNameRules), the daemon's own NATS credential (natsauth.DaemonCredential:
// its service token's file, else its own nkey seed, else the pane seed, with their refusals), the
// instructions file, the owners' plan guidance file, every declared variant's instructions file,
// the file of every hook that reads its words from one (`hooks[].prompt_file`), the configured
// role prompt files (`roles.<name>.prompt_file` and `role_prompt_files`), the Dispatch bearer's
// file, or under dispatch_token_broker the transition token's file where the configuration names
// one, and the runtime's own reads (readTmux, readSandbox).
// hostOMP is whether boot runs the host's Oh My Pi, false only for a test that replaced the
// runtime. prepare runs it first; CheckStart is it for `legion config check`, so the check refuses
// whatever boot refuses before its first write, with one exception: under dispatch_token_broker,
// the identity variables boot trades with and its first trade at the secrets broker are boot's
// alone (dispatchCredential), so a check reads the file and needs no identity
// (dispatch://INFRA-4425 R1). What boot does after it is not a check's to do: create the state
// directory, write the instructions and plan guidance copies and the Dispatch token file, read
// provider keys from secretsd, and run the plugin gate or the image probe.
func readBoot(cfg config.Config, lookup func(string) (string, bool), getenv func(string) string, hostOMP bool, log *slog.Logger) (bootReads, error) {
	var r bootReads
	var err error
	if err := config.CheckProjectKey(cfg.Project); err != nil {
		return bootReads{}, err
	}
	if r.project, err = claim.ProjectToken(cfg.Project); err != nil {
		return bootReads{}, err
	}
	if cfg.OperatorTokenFile == "" {
		return bootReads{}, errors.New("operator_token_file is required: the operator routes that spawn and drive claims authenticate against the bearer it names")
	}
	if r.operatorToken, err = config.ReadSecretPointer("operator_token_file", cfg.OperatorTokenFile); err != nil {
		return bootReads{}, err
	}
	if r.warnings, err = checkOperatorConfig(cfg, lookup); err != nil {
		return bootReads{}, err
	}
	for _, warning := range r.warnings {
		log.Warn(warning)
	}
	// The service token beside a daemon seed setting is refused before the launch secrets are
	// read, so a pane seed file the daemon cannot read does not hide which two settings collide.
	if err := natsauth.RefuseServiceTokenBesideDaemonSeed(cfg.NatsDaemonNkeySeedFile, cfg.NatsDaemonServiceTokenFile, lookup); err != nil {
		return bootReads{}, err
	}
	if r.secrets, err = readLaunchSecrets(cfg, lookup); err != nil {
		return bootReads{}, err
	}
	// The rule file is compiled from the bytes every launch carries, read once (launchSecrets), so
	// the rules the daemon's branch create runs and the rules each role runs are one file.
	if content, named := r.secrets[leakguard.RulesSecret]; named {
		if r.privateNameRules, err = compilePrivateNameRules(cfg.PrivateNameRulesNamedBy, cfg.PrivateNameRulesFile, content); err != nil {
			return bootReads{}, err
		}
	}
	paneSeed := r.secrets[natsauth.SeedVariable]
	if paneSeed != "" {
		if r.paneNatsUser, err = natsauth.PublicKey(paneSeed); err != nil {
			return bootReads{}, err
		}
	}
	natsCredential, err := natsauth.DaemonCredential(cfg.NatsDaemonNkeySeedFile, cfg.NatsDaemonServiceTokenFile, cfg.NatsURLs, paneSeed, lookup)
	if err != nil {
		return bootReads{}, err
	}
	if r.nats, err = chooseNATSConnection(natsCredential, r.paneNatsUser); err != nil {
		return bootReads{}, err
	}
	if cfg.InstructionsPath != "" {
		if r.instructions, err = cfg.ReadInstructions(); err != nil {
			return bootReads{}, err
		}
	}
	if cfg.PlanGuidancePath != "" {
		if r.planGuidance, err = cfg.ReadPlanGuidance(); err != nil {
			return bootReads{}, err
		}
	}
	// Every hook that reads its words from a file rather than writing them in the key, read as
	// the deployment's instructions are and refused the same way. The engine is given words and
	// never a path, so a file a hook names is as much a part of boot as the instructions are: a
	// missing one refuses boot, and `legion config check` with it.
	for index, hook := range cfg.Hooks {
		if hook.PromptFile == "" {
			continue
		}
		words, err := config.ReadHookPrompt(index, hook)
		if err != nil {
			return bootReads{}, err
		}
		if r.hookPrompts == nil {
			r.hookPrompts = map[string]string{}
		}
		r.hookPrompts[hook.Name] = words
	}
	// The prompt file of every role of `roles`, read and refused as a hook's is
	// (config.ReadRolePrompt), so a missing, unreadable or empty one refuses boot, `legion config
	// check` and `legion probe-boot` alike. Boot writes the words it read to the role's copy
	// (writeInstructionsCopies), which each launch of the role reads.
	for _, role := range cfg.Roles {
		words, err := config.ReadRolePrompt(role)
		if err != nil {
			return bootReads{}, err
		}
		r.rolePrompts = append(r.rolePrompts, rolePrompt{
			name: role.Name, source: role.PromptFile, words: words,
			read: func() ([]byte, error) { return config.ReadRolePrompt(role) },
		})
	}
	for _, role := range slices.Sorted(maps.Keys(cfg.RolePromptFiles)) {
		file := cfg.RolePromptFiles[role]
		words, err := file.Read(role)
		if err != nil {
			return bootReads{}, err
		}
		r.rolePrompts = append(r.rolePrompts, rolePrompt{
			name: role, source: file.PathShown(role), words: words,
			read: func() ([]byte, error) { return file.Read(role) },
		})
	}
	// Every declared variant's instructions, read as the deployment's are and refused the same
	// way, in the order the project's file declares the experiments
	// (config.Config.ExperimentsDeclared, the list that maps the `memory` block in as the
	// experiment named memory). No mode decides it: a unit already drawn into an arm is given
	// that arm's instructions whatever the mode is now, and only removing the key takes them away.
	for _, experiment := range cfg.ExperimentsDeclared() {
		for _, variant := range experiment.Variants {
			if variant.InstructionsPath == "" {
				continue
			}
			contents, err := readArmInstructions(experiment.Name, variant)
			if err != nil {
				return bootReads{}, err
			}
			r.variantInstructions = append(r.variantInstructions, variantInstructions{experiment: experiment.Name, variant: variant, contents: contents})
		}
	}
	// The loader takes dispatch_token_broker only beside dispatch_url, and the transition file only
	// beside the broker, so the broker reads no bearer file. A launch's Dispatch credential is the
	// bearer, or under the broker the role's own trade and the shared token
	// dispatch_token_transition_file holds ("" with no such file), which a launch into a pod built
	// before the setting carries and the daemon's own calls never present.
	credential := sandbox.DispatchCredential{Broker: cfg.DispatchTokenBroker}
	switch {
	case cfg.DispatchTokenBroker && cfg.DispatchTokenTransitionFile != "":
		if credential.Transition, err = config.ReadSecretPointer("dispatch_token_transition_file", cfg.DispatchTokenTransitionFile); err != nil {
			return bootReads{}, err
		}
	case cfg.DispatchURL != "" && !cfg.DispatchTokenBroker:
		if r.dispatchToken, err = config.ReadSecretPointer("dispatch_token_file", cfg.DispatchTokenFile); err != nil {
			return bootReads{}, err
		}
		credential.Bearer = r.dispatchToken
	}
	switch cfg.Runtime.Name {
	case "tmux":
		r.tmux, err = readTmux(cfg, lookup, getenv, hostOMP)
	case "kubernetes":
		r.sandbox, err = readSandbox(cfg, r.project, credential, r.paneNatsUser, lookup, log)
	default:
		err = fmt.Errorf("runtime %q is neither tmux nor kubernetes", cfg.Runtime.Name)
	}
	if err != nil {
		return bootReads{}, err
	}
	return r, nil
}

// natsConnection is the NATS credential the daemon's own connection presents, as
// natsauth.DaemonCredential resolved it, and whom it authenticates as: its service token
// (nats_daemon_service_token_file, else NATS_DAEMON_SERVICE_TOKEN_FILE) when it has one,
// presenting no seed, else its own seed (natsauth.DaemonSeed) when it has one, else the pane seed
// every pane receives (launchSecrets), else no credential. No launch carries it.
type natsConnection struct {
	seed       string              // the seed the connection presents; "" for the service token or no credential
	user       string              // seed's user's public key, or the account the service token names; "" with neither
	paneUser   bool                // whether user is the pane seed's user, as when the daemon seed is the pane seed; false for the service token
	credential natsauth.Credential // the credential resolved: where it came from, as the boot line names it (Credential.Source), the service token's file and setting (natsauth.ConnectService), and the start's wait decision (Credential.WaitsOut)
}

// chooseNATSConnection is the connection over credential, the daemon's own as
// natsauth.DaemonCredential resolved it, where paneUser is the pane seed's user's public key,
// already read ("" with no pane seed). For the service token, user is the account the token names,
// never the pane user, and the connection presents no seed; for the daemon seed, its user by public
// key, which may be the pane seed's user; for the pane seed, the pane user; else no credential.
func chooseNATSConnection(credential natsauth.Credential, paneUser string) (natsConnection, error) {
	switch credential.Source() {
	case natsauth.SourceServiceToken:
		_, _, account := credential.ServiceToken()
		return natsConnection{user: account, credential: credential}, nil
	case natsauth.SourceDaemonSeed:
		user, err := natsauth.PublicKey(credential.Seed())
		if err != nil {
			return natsConnection{}, err
		}
		return natsConnection{seed: credential.Seed(), user: user, paneUser: user == paneUser, credential: credential}, nil
	case natsauth.SourcePaneSeed:
		return natsConnection{seed: credential.Seed(), user: paneUser, paneUser: true, credential: credential}, nil
	default:
		return natsConnection{credential: credential}, nil
	}
}

// log logs, once, whom the connection authenticates as, never the credential: for a seed, its
// user by public key, whether that is the pane user, and where the seed came from; for the service
// token, the account the token names, paneUser=false, and seed=service-token.
func (c natsConnection) log(log *slog.Logger) {
	log.Info("legion daemon connects to NATS", "user", c.user, "paneUser", c.paneUser, "seed", string(c.credential.Source()))
}

// tmuxReads is what a daemon on this host needs that readBoot reads: a launch for each harness its
// roles run on (resolveLaunchers), and the host's git and jj its own provisioning runs
// (daemonTools), which no pane is told.
type tmuxReads struct {
	launches map[runtime.Backend]launchReads // Oh My Pi's absent when boot does not run the host's Oh My Pi
	tools    map[string]string               // nil without a repository
}

// readTmux is tmux's share of readBoot: each backend's launch (resolveLaunchers), Oh My Pi's only
// when boot runs the host's Oh My Pi (hostOMP), every overlay role_config_files names, which must
// be a file a pane can read (checkRoleConfigFiles), and, for a configuration with a repository, the
// host's git and jj Legion runs itself.
func readTmux(cfg config.Config, lookup func(string) (string, bool), getenv func(string) string, hostOMP bool) (tmuxReads, error) {
	var r tmuxReads
	var err error
	if r.launches, err = resolveLaunchers(cfg, lookup, getenv, hostOMP); err != nil {
		return tmuxReads{}, err
	}
	if err := checkRoleConfigFiles(cfg); err != nil {
		return tmuxReads{}, err
	}
	if _, ok := cfg.Projects[cfg.Project]; ok {
		if r.tools, err = resolveTools(lookup); err != nil {
			return tmuxReads{}, err
		}
	}
	return r, nil
}

// checkRoleConfigFiles refuses an overlay of role_config_files, or of the project's `memory`
// block, that is not a file a pane that names it could read, naming the key and the file: a
// pane's Oh My Pi refuses to start on an overlay it cannot read, and every pane of the daemon
// runs on this host as this daemon's user. Under kubernetes the files are the pods' mounts',
// which only the image probe reads. Every declared arm's overlays are read whatever its
// experiment's mode is: a unit already drawn into an arm names that arm's files under any mode,
// and only taking the arm out of the file takes them away. The block's own arm
// (config.Variant.MemoryBlock) is refused in the block's own words, which the documentation
// quotes, and every arm of the `experiments` key, `experiments.memory` included, in the
// experiments' words.
func checkRoleConfigFiles(cfg config.Config) error {
	for _, role := range cfg.OverlayRoles() {
		for _, file := range cfg.RoleConfigFiles[role] {
			if err := podsafety.CheckOverlay(file); err != nil {
				return fmt.Errorf("role_config_files.%s names %s, which the %s's Oh My Pi could not read: %w", role, file, role, err)
			}
		}
	}
	for _, declared := range cfg.ExperimentsDeclared() {
		for _, variant := range declared.Variants {
			reader := "a role drawn into that arm could not read"
			if variant.MemoryBlock {
				reader = "a memory-group role's Oh My Pi could not read"
			}
			for _, file := range variant.ConfigFiles {
				if err := podsafety.CheckOverlay(file); err != nil {
					return fmt.Errorf("%s names %s, which %s: %w", variant.ConfigFilesField, file, reader, err)
				}
			}
		}
	}
	return nil
}

// CheckedNATS is whom the daemon's NATS credentials authenticate as, as CheckStart read them: the
// pane seed's user and the daemon seed's user by public key, and the account the daemon's service
// token names (nats_daemon_service_token_file, else NATS_DAEMON_SERVICE_TOKEN_FILE), each "" when
// the daemon has no such credential; never a seed or a token. The service token is refused beside
// a daemon seed, so DaemonUser and DaemonServiceAccount are never both set.
type CheckedNATS struct {
	PaneUser, DaemonUser, DaemonServiceAccount string
}

// CheckStart is `legion config check`'s reading of what boot reads before it writes
// anything (readBoot), over the daemon's environment (lookup, and the process's for the OMP
// invocation), then of postgres_dsn as the store reads it before it opens a connection
// (store.PoolConfig, which parses the DSN and opens nothing): nil when boot would get past every
// such refusal, whom the daemon's NATS credentials authenticate as (CheckedNATS), never a
// credential, and the warnings boot logs of what the operator configured that the daemon takes
// and warns of (checkOperatorConfig). The store refuses a postgres_dsn pgx cannot parse, such as a
// malformed URL, a bad pool_* key or an sslrootcert, sslcert or sslkey file it cannot read, and
// one whose default_query_exec_mode the store's text rule cannot run in. pgx fills what the DSN
// leaves unset from the process's own PG* environment variables, whatever lookup holds, as it does
// at boot. Each such refusal is pgdsn.ConnectError, as store.Open wraps it: a DSN pgx cannot parse
// is named by its setting alone, with none of pgx's text, since that text quotes the DSN (a
// keyword DSN's password among it, which pgx masks only when written `password=<value>`); any
// other refusal names the DSN's address and the driver's detail, never the DSN's password.
func CheckStart(cfg config.Config, lookup func(string) (string, bool)) (CheckedNATS, []string, error) {
	r, err := readBoot(cfg, lookup, os.Getenv, true, slog.New(slog.DiscardHandler))
	if err != nil {
		return CheckedNATS{}, nil, err
	}
	if _, err := store.PoolConfig(cfg.PostgresDSN); err != nil {
		return CheckedNATS{}, nil, pgdsn.ConnectError(store.DSNSetting, cfg.PostgresDSN, err)
	}
	checked := CheckedNATS{PaneUser: r.paneNatsUser}
	switch r.nats.credential.Source() {
	case natsauth.SourceDaemonSeed:
		checked.DaemonUser = r.nats.user
	case natsauth.SourceServiceToken:
		checked.DaemonServiceAccount = r.nats.user
	}
	return checked, r.warnings, nil
}
