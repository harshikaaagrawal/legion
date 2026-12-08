// Package config loads the daemon's `legion.yaml` and its `LEGION_*` environment.
//
// The loader refuses every key it does not model, in one of three ways it decides once, here: a
// tossed key is refused naming the key and why its setting no longer exists; a migration-only key
// is refused with the message that names its replacement, worded exactly as operators have met it;
// anything else is a typo, refused as an unknown key. One kind is not refused: a warned key
// (warnedKeys) is accepted, changes nothing, and is kept as a Warning the daemon logs at boot and
// `legion config check` prints after its OK line. Under `runtime: kubernetes` the loader
// also refuses what a pod could not run with: the `runtime.kubernetes` block's own values, and the
// keys outside it every pod needs.
//
// Load resolves path keys against the file's directory and keeps them as paths. It checks that
// the prompt files in `role_prompt_files` can be read and are not blank, but keeps no words.
// Boot and `legion config check` (daemon.CheckStart) read the other files the configuration names
// too, including the owners' plan guidance (`plan_guidance`, Config.ReadPlanGuidance) and the
// prompt files of hooks and of roles the deployment defines. The daemon reads instructions, the
// plan guidance and role prompt files again at each launch, so an edit needs no restart.
package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/sjawhar/envoy/natsurl"
	"github.com/sjawhar/envoy/pgdsn"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/plan"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/shim"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/yamlerr"
)

// Runtime is the `runtime` block: its name, under kubernetes the settled `runtime.kubernetes` block
// (nil under tmux), and under tmux the settled `runtime.tmux` block when the file names one (nil
// otherwise).
type Runtime struct {
	Name       string
	Kubernetes *Kubernetes
	Tmux       *Tmux
}

// ControllerLaunch is who launches the project's controller (`controller`).
type ControllerLaunch string

const (
	// ControllerLaunchOperator is the default: the operator runs `legion controller start` on a
	// machine of theirs, and the daemon launches no controller.
	ControllerLaunchOperator ControllerLaunch = "operator"
	// ControllerLaunchDaemon is the daemon launching the controller itself — an Agent Sandbox pod
	// under kubernetes, a pane of its own window under tmux — and supervising it like a root
	// architect, minting its credential at every launch; the operator's controller secret route then
	// refuses, since one controller per project runs.
	ControllerLaunchDaemon ControllerLaunch = "daemon"
)

// Config is the daemon's settled configuration: the file, the environment, and the defaults
// resolved into the values the daemon runs on.
type Config struct {
	// Revision is the commit this binary was built from (cmd/legion's revision, which the worker
	// image and the release link in), "" for a build nothing stamped. It is not read from the file:
	// `legion start` sets it, and the daemon names it after its NATS connection's name
	// (natsauth.ConnectionName).
	Revision string
	Project  string
	Port     int
	Bind     string
	// AdvertiseHost is `advertise_host`: the host every pod's shim dials the worker stream at in
	// Bind's place, so Bind can be the unspecified address a daemon running as a pod listens on; ""
	// (the default) has pods dial Bind. Only runtime: kubernetes accepts it, and readAdvertiseHost
	// holds it to an IP address or an ASCII DNS name. `daemon_url` names the pod-facing API
	// address on its own.
	AdvertiseHost string
	PostgresDSN   string
	StateDir      string
	Runtime       Runtime
	AdmissionCap  int
	// AdmissionP0Bound is `admission_p0_bound`: how many P0 issues may hold a slot at once outside
	// the cap (R10 of dispatch://INFRA-3199), a whole number from 1 to 2147483647 (the most the
	// store's integer column holds), or nil where the file gives none, which is no bound. It is the
	// bound the daemon boots with; the controller or the operator sets another while the daemon
	// runs, which stands until it is cleared (store.EffectiveP0Bound).
	AdmissionP0Bound *int

	// DaemonURL is the API address every pane is told (`LEGION_DAEMON_URL`), with no trailing
	// slash; the loopback address on Port unless the file names another.
	DaemonURL string
	// OmpInvocation is the invocation as configured, "" when the file sets none. The OMP launch
	// fragment a pane runs is resolved from it at boot (`LEGION_OMP_PATH`, or `mise x <tool> --
	// omp` with mise's absolute path), because resolving it reads the machine, not the file. There
	// is no Go default: the pin has one home, the repository's .omp-pin — a second copy here would
	// be a second literal to bump.
	OmpInvocation string
	// OmpLaunchPrefix is argv prepended to every OMP invocation inside a pane. It may not run
	// `secrets`: a pane's XDG home is the daemon's isolated one, where the secrets client finds
	// neither its config nor sops's age identity (ProviderKeys is how a provider key reaches OMP).
	OmpLaunchPrefix []string
	// ProviderKeys are the provider credentials every pane's or pod's OMP receives in its
	// environment, in file order: the variable OMP reads, and where its value is held. Under tmux the
	// source is a secretsd key, or a file (`file:/abs/path`), which boot reads once, as the daemon
	// (MaterializeProviderKeys), into a daemon-held 0600 file, so a pane never holds the secret store
	// itself; under kubernetes it is a key of the providers Secret, which every pod mounts as the
	// file the shim exports.
	ProviderKeys []ProviderKey
	// InstructionsPath is the operator's deployment instructions, "" when none; boot copies it to
	// `<state_dir>/deployment-instructions.md` (WriteDeploymentInstructions) and reads it with
	// ReadInstructions.
	InstructionsPath string
	// instructionsUnshaped is whether the file writes `instructions` in no path's shape
	// (pathShape), so a refusal of the file names the key and never the path
	// (readDeploymentInstructions). It is judged on the path as written, before it is joined to
	// the file's directory, which is no value of the operator's.
	instructionsUnshaped bool
	// PlanGuidancePath is the operator's guidance for the plans of the deployment's owners, "" when
	// none; boot copies it to `<state_dir>/plan-guidance.md` (WritePlanGuidance) and reads it with
	// ReadPlanGuidance.
	PlanGuidancePath string
	// planGuidanceUnshaped is whether the file writes `plan_guidance` in no path's shape
	// (pathShape), so a refusal of the file names the key and never the path (readPlanGuidance),
	// judged on the path as written, as instructionsUnshaped is.
	planGuidanceUnshaped bool
	// PrivateNameRulesFile is the deployment's private-name rule file, a gitleaks rule file the
	// daemon reads and compiles at boot and hands every launch as the launch secret
	// leakguard.RulesSecret, so that every role's leak guard runs it (internal/daemon's readBoot
	// and launchSecrets): `private_name_rules_file`, resolved against the file's directory, else
	// LEGION_PRIVATE_NAME_RULES_FILE (leakguard.RulesFileVar) in the daemon's environment, as
	// written. "" names none, and every role's guard then runs no private-name rule.
	// PrivateNameRulesNamedBy is which of the two named it, as the operator wrote it, so that a
	// refusal of the file names the setting the operator has to change; "" when none is named.
	PrivateNameRulesFile    string
	PrivateNameRulesNamedBy string
	// WorkerStreamPort is the worker stream listener's TCP port under a runtime that dials it by
	// TCP; Port + 1 unless the file names another.
	WorkerStreamPort int

	WorkerBootTimeout time.Duration
	// WorkerBootRegistrationDeadlineIntervals × WorkerBootTimeout is the registration deadline: a
	// pane whose process is alive but whose agent has not registered by then, or has not said it is
	// ready that long after its registration, is retired and counted as a launch failure.
	WorkerBootRegistrationDeadlineIntervals int
	WorkerRPCTimeout                        time.Duration
	WorkerStopTimeout                       time.Duration
	TreeStopTimeout                         time.Duration
	SlowCommandTimeout                      time.Duration
	// ProbeInterval is how often the runtime sweeps every recorded process.
	ProbeInterval time.Duration

	// The supervision budgets: launches that failed (and, under the same limit, deaths of a ready
	// agent while it had work outstanding), prompts acknowledged without a turn, and panes retired
	// for those, each before the claim is failed.
	LaunchFailureLimit int
	PromptFailureLimit int
	PromptRetireLimit  int

	// WorkerWakesPerMinute and WorkerWakeBurst are the pace of the wakes the daemon causes — the
	// role processes it launches, and the tasks and notices it queues to wake a live session in
	// place of a launch — so that a restart or a wave of plugin deliveries does not push an
	// Anthropic organization over its per-minute uncached-input cap (internal/wakepace).
	// `worker_wakes_per_minute` is 8 by default and `worker_wake_burst` 1, which hold a minute to
	// 9 paced wakes. A rate of 0 turns the pacing off: nothing is paced then, and no bound of this
	// kind holds.
	WorkerWakesPerMinute int
	WorkerWakeBurst      int

	// GitHubGraphQLShare is the share of the time this daemon's GraphQL queries of one GitHub App
	// installation may keep GitHub at work (`github_graphql_share`, DefaultGitHubGraphQLShare
	// when the file names none): after each query the next waits (1 - share) / share of the time
	// it took (internal/daemon's queryGate). GitHub allows an installation 60 seconds of query
	// processing time in 60 seconds, and every daemon that reads with the same installation
	// spends that one allowance, so a deployment sets it near 1 divided by the number of daemons
	// sharing the installation. It is at least MinGitHubGraphQLShare and at most 1 (readShare).
	GitHubGraphQLShare float64
	// GitHubSessionRESTBudget is github_session_rest_budget: the positive hourly REST allowance
	// for each agent session, told to every daemon-launched role, including the controller, as
	// ghconfig.SessionRESTBudgetVariable. The default is ghconfig.DefaultSessionRESTBudget.
	GitHubSessionRESTBudget int

	// OperatorTokenFile is the bearer the operator routes compare against, as a path; "" when
	// the file sets none.
	OperatorTokenFile string
	EnvoyURL          string
	NatsURLs          []string
	// EnvoyTokenFile is the Envoy bearer's file, "" when none; every pane receives the token as
	// a 0600 file of its own.
	EnvoyTokenFile string
	// NatsNkeySeedFile is the file holding the NATS nkey user seed every pane receives, and the
	// daemon connects as when it has neither a service token (NatsDaemonServiceTokenFile, else
	// NATS_DAEMON_SERVICE_TOKEN_FILE) nor a seed of its own, "" when the file names none
	// (natsauth.Seed then reads NATS_NKEY_SEED_FILE or NATS_NKEY_SEED from the daemon's environment).
	NatsNkeySeedFile string
	// NatsDaemonNkeySeedFile is the file holding the NATS nkey user seed the daemon's own connection
	// authenticates with, never handed to a pane, "" when the file names none (natsauth.DaemonSeed
	// then reads NATS_DAEMON_NKEY_SEED_FILE or NATS_DAEMON_NKEY_SEED from the daemon's environment).
	NatsDaemonNkeySeedFile string
	// NatsDaemonServiceTokenFile is the file holding the projected Kubernetes ServiceAccount token
	// the daemon's own connection presents to a hub whose connections the NATS auth service admits
	// (natsauth.ConnectService), read afresh at each connect and never handed to a pane, "" when the
	// file names none (natsauth.DaemonCredential then reads NATS_DAEMON_SERVICE_TOKEN_FILE from the
	// daemon's environment). A daemon seed setting beside it refuses boot naming both.
	NatsDaemonServiceTokenFile string

	// Stage 3's workflow dependencies. DispatchTokenFile remains a pointer here: boot reads the
	// bearer only after every local configuration refusal has passed.
	DispatchURL       string
	DispatchTokenFile string
	// DispatchTokenBroker is `dispatch_token_broker`: the daemon's Dispatch credential is its own
	// pod identity, traded at the secrets broker, rather than the bearer DispatchTokenFile names,
	// which is "" whenever this is true (resolveDispatchTokenBroker). Only `runtime: kubernetes`
	// takes it, and only beside DispatchURL and runtime.kubernetes.agent_secrets.exchange_audience.
	// The loader reads no environment, so it decides nothing about that trade: boot makes it.
	DispatchTokenBroker bool
	// DispatchTokenTransitionFile is `dispatch_token_transition_file`, a path like
	// DispatchTokenFile and "" when the file names none: the file holding the shared Dispatch
	// token a launch into a pod built before DispatchTokenBroker was on gets. The daemon never
	// calls Dispatch with it, and the loader takes it only beside DispatchTokenBroker.
	DispatchTokenTransitionFile string
	Projects                    map[string]Project
	Gates                       Gates
	GitHubApps                  GitHubApps
	// Linger is how long a finished tree keeps its workspace before it closes (`linger_hours`).
	Linger time.Duration
	// ProductionCheckBound is how long a merged issue's production check stays open from its
	// opening before its last look (`production_check_hours`, 14 days by default): the check's
	// bound_at is its open plus this, and the look that starts there is the last one, told that
	// the bound is up. Nothing waits on a deploy: a look is due at the moment the checking agent
	// named for itself, at the retry of a look nobody reported, or at this bound.
	ProductionCheckBound time.Duration
	// PodUpdateGrace is how long a pod's update round waits for its roles after it opens
	// (`pod_update_grace_minutes`, thirty minutes by default): an answer from every role the round
	// asks ends the round before it once no turn runs and no claim's activity report holds it
	// (internal/daemon's roundEnd.holding), and no answer, turn or background work holds the round
	// past it. It is a decimal number of minutes, as `worker_silence_minutes` is, so a live proof
	// can drive the bound inside one run.
	PodUpdateGrace time.Duration
	// StalledTreeNotice bounds the stalled-tree notice (`stalled_tree_notice_hours`, six hours by
	// default, a decimal number of hours as `production_check_hours` is): when a tree this daemon
	// runs has been quiet for longer than this and nothing of it is at work, the daemon tells the
	// project's controller once for that tree, unless the tree waits by design (admit's
	// tellStalledTrees, dispatch://INFRA-2560 R5). The quiet time and the work are what
	// `record.QuietTrees` measures — the tree's own now less the newest movement of its root, of
	// the issues under it the workflow still runs and of those issues' claims' steps — and it is
	// the one measure both the admission pass and the
	// state read, so a notice and a reported quiet time can never disagree. The pass that sends
	// the notice is the admission pass (admit's tellStalledTrees), which reads this key on every
	// pass it makes and tells the controller once for each stall: the root it names carries the
	// movement it was told for, and the tree is told again only once it moves past that mark.
	//
	// No value turns the notice off: readHours refuses zero here as it does for every key in
	// hours, and a deployment told about more trees than it wants to read raises the number, to
	// 596 hours at most. Six is the default because a tree between two turns is quiet for minutes
	// rather than hours, so a tree still quiet after six has stopped rather than paused.
	StalledTreeNotice time.Duration
	// WorkerSilence is how long a phase worker's last recorded step may be in the past before the
	// daemon reads that worker as one nothing will prompt and sends it its phase's task again
	// (`worker_silence_minutes`, thirty minutes by default): workflow.SilentPhaseWorker takes it as
	// the bound it judges a worker that is up, between turns and holding no task by. The key is a
	// number of minutes rather than of hours because the bound is tens of minutes (readMinutes),
	// and no deployment may set it under its floor (minWorkerSilence, checkWorkerSilence).
	WorkerSilence time.Duration
	// WorkerBackground is the age that triggers an architect notice for a running activity
	// report or a working-copy adoption hold (`worker_background_hours`, default four hours).
	// The notice does not prompt a worker or release the hold. The key must exceed WorkerSilence.
	WorkerBackground time.Duration
	// PodUpdateMaxOpenRounds is how many issues may hold an open pod-update round at once
	// (`pod_update_max_open_rounds`), and PodUpdateRoundsPerMinute how many rounds one sweep may
	// open in a minute (`pod_update_rounds_per_minute`). Both are pointers because a file that
	// leaves the key out asks for no limit at all, which no number says: there is no default to
	// fall back on, and nil is how a sweep reads "open as many as the fleet needs".
	PodUpdateMaxOpenRounds   *int
	PodUpdateRoundsPerMinute *int
	ReviewRoundCap           int
	// ControllerWakeInterval is the period of the daemon's `tick` controller wake
	// (`controller_wake_interval_seconds`, an hour by default); when a tick wakes the controller is
	// admission's rule (admit.Admission.wakeController and its callers). The same tick runs the
	// workflow's status repair (workflow.Engine.correctStatuses), so this period is also how long
	// an issue's Dispatch status can stand wrong before the daemon puts it back: an operator who
	// raises it to quiet the controller slows that repair by as much.
	ControllerWakeInterval time.Duration
	// ControllerLaunch is who launches the project's controller (`controller`): the operator unless
	// the file says the daemon does.
	ControllerLaunch ControllerLaunch
	// ControllerP0 is `controller_p0`: whether the daemon publishes the registered controller's
	// session to Dispatch, where it lets that session's broker credential make work of the project
	// P0 with no `p0` scope (internal/daemon's publishProjectController). Off by default, and then
	// each publication clears the binding, so Dispatch refuses the controller's P0 write as any
	// other role's. Only a daemon under DispatchTokenBroker publishes at all: under the shared token
	// the key changes nothing, which the loader warns of (resolveControllerP0).
	ControllerP0 bool
	// ControllerTurnBound is `controller_turn_bound_minutes`: how long a turn of the daemon's own
	// controller (`controller: daemon`) may stay open before its keeper ends that launch, whether
	// or not steps still arrive in the turn, and counts the end against the session
	// (internal/daemon's controllerKeeper, dispatch://INFRA-2045 R2). Ninety minutes by default,
	// above every turn of a measured week of INFRA's controller but one (defaultControllerTurnBound);
	// 0 turns the rule off.
	ControllerTurnBound time.Duration
	// ControllerSessionMaxAge is `controller_session_max_age_hours`: how old the session of the
	// daemon's own controller may grow, read from its id (a UUIDv7), before a relaunch the daemon
	// makes of it starts a fresh session in its place (supervise.Deps.ControllerSessionMaxAge,
	// dispatch://INFRA-2045 R3); the daemon stops no live controller for it. Seventy-two hours by
	// default (defaultControllerSessionMaxAge); 0 turns the rule off.
	ControllerSessionMaxAge time.Duration
	// Capabilities is the `capabilities` block; the zero value with none.
	Capabilities Capabilities
	// Roles is `roles`: the roles the deployment defines of its own, in the file's order, each
	// with its type, prompt file, model and GitHub App (Role); nil while the file defines none.
	Roles []Role
	// RoleTypes is `role_types`: the types of a step the deployment adds to Legion's five, in the
	// file's order; nil while the file names none.
	RoleTypes []plan.Type
	// WorkerBackends is `worker_backends`: the phase-worker roles that run on a backend other than
	// Oh My Pi, by role; a role it leaves out runs on Oh My Pi (BackendFor).
	WorkerBackends map[claim.Role]runtime.Backend
	// RoleConfigFiles is `role_config_files`: the Oh My Pi settings overlays one role names in its
	// PI_CONFIG_FILES and no other role does, by role, each after the overlays every role names
	// (runtime.tmux.pi_config_files, or runtime.kubernetes.pod.env's PI_CONFIG_FILES); a role it
	// leaves out names those alone. Nil while the file names none.
	RoleConfigFiles map[claim.Role][]string
	// RolePromptFiles is `role_prompt_files`: replacements for built-in step role job text.
	// Paths are resolved against legion.yaml. Nil while the file names none.
	RolePromptFiles map[claim.Role]RolePromptFile
	// WorkerStallBackstops is `worker_stall_backstop_hours`: how long after a role's recorded
	// last step the daemon ends the turn that step belongs to itself, by role, 0 being the
	// backstop off for that role (INFRA-1274). A role the file leaves out is not here and runs
	// on its own ladder's length (StallBackstopFor); nil while the file names none.
	WorkerStallBackstops map[claim.Role]time.Duration
	// StallLimits are the worker stall-watch numbers this daemon's own environment sets, which
	// it passes on to every session it starts. They are no legion.yaml key: the daemon holds
	// them because the floor under WorkerStallBackstops is computed from them.
	StallLimits StallLimits
	// RepositoryRenames is `repository_renames`: the repository pairs this deployment treats as
	// one repository wherever a name is compared, because a repository moved while Legion's
	// records keep the name each was written under. The zero value, which answers as
	// strings.EqualFold does, while the file configures none.
	RepositoryRenames ghrepo.Renames
	// LeakCheck is `leak_check`, or leakguard.RepositoryVar and leakguard.ManifestVar in the
	// daemon's environment, which the file's members override one by one: the repository the
	// deployment's shared public leak check is read from and the check's manifest digest
	// (leakguard.Manifest). The zero Setting is a deployment that runs no shared leak check of its
	// own (resolveLeakCheck).
	LeakCheck leakguard.Setting
	// Hooks is `hooks`: the deployment's own prompts, each put in front of named roles every
	// Every moves back of the moves it selects. DefaultHooks() while the file names no key, and
	// empty where it writes `hooks: []`, which runs none. A `prompt_file` is resolved against
	// this file's directory and kept as a path: boot reads the words (ReadHookPrompt).
	Hooks []Hook
	// Warnings are what the loader has to say to the operator and nothing the daemon runs on, in
	// file order; empty for a file that raises none. One line names each key the file carries that
	// this daemon accepts and reads nothing from (warnedKeys, readKeys), and one each place
	// a project still sets such a key (readProject's `deploys`): the key is accepted and warned
	// about rather than refused, since the deployment that writes it releases on its own schedule
	// (docs/solutions/envoy/a-setting-another-repositorys-deployment-sets-is-removed-in-two-releases-pr2674.md).
	// `legion start` logs each before any other work this boot does with the configuration, and
	// `legion config check` prints each right after its OK line, so an operator reads the
	// same sentence either way.
	Warnings []string
}

const (
	defaultPort         = 13370
	defaultBind         = "127.0.0.1"
	defaultAdmissionCap = 4
	// defaultWorkerWakesPerMinute is `worker_wakes_per_minute`'s default. The burst's default is
	// on the key table's own row for it (keytable.go's positiveKey), because that reader is the
	// one that refuses a burst below 1; the rate is read on its own, since 0 is how an operator
	// turns the pacing off.
	defaultWorkerWakesPerMinute = 8
	defaultRuntimeName          = "tmux"
	defaultEnvoyURL             = "http://127.0.0.1:9020"

	// DefaultGitHubGraphQLShare is `github_graphql_share`'s default: half, so each query of an
	// installation is followed by a pause as long as it took.
	DefaultGitHubGraphQLShare = 0.5
	// MinGitHubGraphQLShare is the smallest `github_graphql_share` the loader takes: one daemon in
	// a hundred sharing an installation, a pause 99 times as long as each query.
	MinGitHubGraphQLShare = 0.01

	// maxTimerSeconds is the shipped bound on every duration key (config.ts MAX_TIMER_SECONDS):
	// the largest whole number of seconds whose milliseconds fit a signed 32-bit timer. Go's
	// timers are not so bounded; the bound is kept so a file one daemon accepts, the other
	// accepts too.
	maxTimerSeconds = 2_147_483
	// maxTimerMinutes is that same bound for a key written in minutes
	// (runtime.kubernetes.idle_release, worker_silence_minutes, pod_update_grace_minutes),
	// computed from it so the two cannot drift. A key in minutes needs a bound of its own for a
	// second reason: the daemon turns it into a time.Duration (IdleReleaseConfig.Idle, Backstop),
	// and an unbounded number of minutes multiplied by time.Minute wraps negative, which is an
	// idle period every pod has already passed.
	maxTimerMinutes = maxTimerSeconds / 60

	// defaultWorkerSilence is `worker_silence_minutes`'s default (Config.WorkerSilence): half an
	// hour with no step from a phase worker that is up, between turns and holding no task is
	// longer than any quiet wait a healthy worker takes of its own accord, and short enough that
	// an issue whose worker lost its task waits minutes rather than a working day.
	defaultWorkerSilence = 30 * time.Minute
	// minWorkerSilence is the floor under `worker_silence_minutes` (checkWorkerSilence). It is a
	// floor against the longest wait a healthy worker takes in which nothing crosses the wire,
	// so that to the daemon it reads exactly like silence: the worker's own phase reminder. A
	// worker that answers a reminder with a WAITING line is reminded again only after
	// DEFAULT_STALL_LIMITS.waitingMs (`packages/pi-shared/src/stall-limits.ts`), 15 minutes, and
	// records no step in between. A bound at or below that would have the daemon send a second
	// task for work the worker already holds, to a worker whose own reminder is about to start a
	// turn. 16 minutes is the first whole minute past it.
	minWorkerSilence = 16 * time.Minute

	// defaultWorkerBackground is `worker_background_hours`'s default (Config.WorkerBackground):
	// four hours is several times the longest background-work hold the reading this work was
	// filed for measured — two holds of about three quarters of an hour on one pod
	// (dispatch://INFRA-3163) — so a job of the length a healthy worker runs is never named,
	// and short enough that a job which hung is named while the working day it hung in lasts.
	// It has no floor of its own: its floor is the silence bound the deployment sets
	// (checkWorkerBackground).
	defaultWorkerBackground = 4 * time.Hour

	// defaultPodUpdateGrace is `pod_update_grace_minutes`'s default (Config.PodUpdateGrace):
	// four of the seven roles held on the morning this bound was set answered within about ten
	// minutes of the ask, so thirty minutes is three times that answer and still inside one tick
	// of a roll (dispatch://INFRA-2981 R2).
	defaultPodUpdateGrace = 30 * time.Minute

	// defaultControllerTurnBound is `controller_turn_bound_minutes`'s default
	// (Config.ControllerTurnBound): of 3,037 turns INFRA's controller ran from 2026-11-18 to
	// 2026-11-24, 99.9% ended in 70 minutes and one ran longer than 90, so a lower bound would end
	// working turns (dispatch://INFRA-2045 R2).
	defaultControllerTurnBound = 90 * time.Minute
	// defaultControllerSessionMaxAge is `controller_session_max_age_hours`'s default
	// (Config.ControllerSessionMaxAge): the youngest of the four measured controller sessions that
	// failed at a resume was 4.6 days old, and 72 hours is below it by 38 hours
	// (dispatch://INFRA-2045 R3).
	defaultControllerSessionMaxAge = 72 * time.Hour

	// DefaultReviewRoundCap is `review_round_cap`'s default (Config.ReviewRoundCap). It is exported
	// for a test that builds its Config by hand: the daemon API contract takes a positive cap
	// alone (packages/contracts/src/legion-api.ts), so a pane's `legion` tool refuses every state
	// read of a daemon whose cap is 0.
	DefaultReviewRoundCap = 3
)

// tossedKeys are the settings that no longer exist, mapped to why. A file carrying one is refused
// rather than ignored: an operator who sets one expects it to act, and the daemon has nothing that
// would.
var tossedKeys = map[string]string{
	"worker_cap":                 "the running-worker cap no longer exists (LEGION-208 Requirement 8)",
	"worker_idle_retire_seconds": `an idle window retires no worker: it releases the worker's issue pod, and the key for it is runtime.kubernetes.idle_release (idle_minutes, backstop_minutes), which suspends every claim of the released pod with the source released and brings them back on the next wake (INFRA-945)`,
	"resync_interval_seconds":    `the mirror of Dispatch and GitHub as truth, and resync's drift healing, no longer exist (LEGION-208 Design, "Ported, and tossed")`,
	"max_recursion_depth":        "no agent starts a worker or an architect: the daemon starts every phase worker and every child's architect, one per issue, and the admission cap bounds how many issues run, so there is no spawn recursion to bound",
}

// warnedKeys are the settings that no longer exist and that a file may carry all the same, mapped
// to why setting one changes nothing and what to do instead. The daemon accepts the key, reads no
// value from it, and warns: the reviewer's rule for this loader is that a refusal must close a
// vulnerability, and a count nothing reads closes none, so refusing a boot over it would stop a
// deployment for a word in a file. The refusal this key would otherwise carry is the warning's
// own text (Config.Warnings, readKeys), which boot logs and `legion config check`
// prints, so the operator reads what the refusal would have said and the daemon runs.
var warnedKeys = map[string]string{
	"max_fix_attempts":        "nothing counts fix attempts any more, no CI verdict sends work back on its own (what a settlement names is told to the roles that work the issue), and the architect decides when to stop; remove max_fix_attempts from legion.yaml. review_round_cap is the one cap left on an issue's review rounds, and it moves nothing: after that many counted review rounds (recordRound in internal/workflow/review.go counts them, less the conflict rounds) the daemon posts a message on the issue, sends the architect a pr-blocked notice and prompts each agent of the task's implementation, testing and review steps to agree on one list of the open findings, once for each value the cap holds, and the work goes on (dispatch://INFRA-956 R4)",
	"pod_update_retask_hours": "no update round asks a worker again, since the round publishes its ask once to each role's topic rather than queueing it as a task, and the round ends at its bound whatever the roles answer; remove pod_update_retask_hours from legion.yaml, where pod_update_grace_minutes is the round's one bound (dispatch://INFRA-2981 R7)",
	"pod_update_notice_hours": "the controller is told of an update round that outlives its bound once that bound has passed, on no clock of its own; remove pod_update_notice_hours from legion.yaml, where pod_update_grace_minutes, measured from the round's opening, is that bound (dispatch://INFRA-2981 R6)",
}

// migrationKeys are the keys refused with a migration message, mapped to that message verbatim.
// The text is kept exactly, including `worker_budget`'s pointer at `worker_cap`, which this loader
// tosses in turn: an operator who hits the message searches for the same words, and the second
// refusal names the cap's own fate.
var migrationKeys = map[string]string{
	"dispatch_mcp_url":  "dispatch_mcp_url was replaced by dispatch_url (the service base URL, no /mcp)",
	"dispatch_project":  "dispatch_project was replaced by projects",
	"board_project_ids": "board_project_ids was replaced by projects",
	"repos":             "repos was replaced by projects",
	"app_logins":        "app_logins is not a Legion setting: human approval of a pull request is the repository's own branch protection or CODEOWNERS rule, which Legion never reads or writes",
	"worker_budget":     "worker_budget was replaced by worker_cap",
}

// gatesMergeMessage is readGates' refusal of `gates.merge`.
const gatesMergeMessage = "gates.merge is not a Legion setting: human approval of a pull request is the repository's own branch protection or CODEOWNERS rule, which Legion never reads or writes"

// fileConfig holds the modelled keys as they were read: a pointer per key, so a key the file
// leaves out is distinguishable from one it sets to a zero value.
type fileConfig struct {
	Project          *string
	Port             *int
	Bind             *string
	AdvertiseHost    *string
	PostgresDSN      *string
	StateDir         *string
	AdmissionCap     *int
	AdmissionP0Bound *int
	Kubernetes       *Kubernetes
	Tmux             *Tmux
	DaemonURL        *string
	OmpInvocation    *string
	OmpLaunchPrefix  []string
	ProviderKeys     []ProviderKey
	Instructions     *string
	PlanGuidance     *string
	WorkerStreamPort *int
	// WorkerWakesPerMinute is `worker_wakes_per_minute`, read on its own rather than as a count
	// key: 0 is a value an operator may set, and the count reader refuses it.
	WorkerWakesPerMinute *int
	OperatorTokenFile    *string
	PrivateNameRulesFile *string
	EnvoyURL             *string
	NatsURLs             []string
	EnvoyTokenFile       *string
	NatsNkeySeedFile     *string
	// NatsDaemonNkeySeedFile is `nats_daemon_nkey_seed_file`.
	NatsDaemonNkeySeedFile *string
	// NatsDaemonServiceTokenFile is `nats_daemon_service_token_file`.
	NatsDaemonServiceTokenFile *string
	DispatchURL                *string
	DispatchTokenFile          *string
	// DispatchTokenBroker is `dispatch_token_broker`, nil when the file leaves it out, and
	// DispatchTokenTransitionFile `dispatch_token_transition_file`.
	DispatchTokenBroker         *bool
	DispatchTokenTransitionFile *string
	Projects                    map[string]Project
	Gates                       *Gates
	GitHubApps                  *GitHubApps
	Linger                      *time.Duration
	ProductionCheckBound        *time.Duration
	PodUpdateGrace              *time.Duration
	StalledTreeNotice           *time.Duration
	// WorkerSilence is `worker_silence_minutes` and WorkerBackground `worker_background_hours`,
	// pointers as every other duration key here is: a file that leaves a key out is
	// distinguishable from one that sets it, so resolve leaves the default standing for the
	// first and carries the operator's number for the second.
	WorkerSilence    *time.Duration
	WorkerBackground *time.Duration
	// ControllerTurnBound is `controller_turn_bound_minutes` and ControllerSessionMaxAge
	// `controller_session_max_age_hours`, each read with 0 as the rule off (readMinutesOrOff,
	// readHoursOrOff); nil for a file that names neither, which leaves the default standing.
	ControllerTurnBound     *time.Duration
	ControllerSessionMaxAge *time.Duration
	// PodUpdateMaxOpenRounds is `pod_update_max_open_rounds` and PodUpdateRoundsPerMinute
	// `pod_update_rounds_per_minute`; each stays nil when the file leaves its key out, which is
	// how resolve tells an absent key from a number and leaves Config's own pointer nil.
	PodUpdateMaxOpenRounds   *int
	PodUpdateRoundsPerMinute *int
	ReviewRoundCap           *int
	Controller               *string
	ControllerP0             *bool
	Capabilities             *Capabilities
	Durations                map[string]int
	Counts                   map[string]int
	Roles                    []Role
	RoleTypes                []plan.Type
	WorkerBackends           map[claim.Role]runtime.Backend
	RoleConfigFiles          map[claim.Role][]string
	RolePromptFiles          map[claim.Role]string
	WorkerStallBackstops     map[claim.Role]time.Duration
	RepositoryRenames        []ghrepo.Rename
	LeakCheck                *fileLeakCheck
	// GitHubGraphQLShare is `github_graphql_share` (readShare).
	GitHubGraphQLShare *float64
	// Hooks is `hooks`, a pointer so the settle tells a file that names no key, which runs
	// DefaultHooks(), from one that writes the empty list, which runs no hook.
	Hooks *[]Hook
	// Warnings are the lines the file's keys raise, in file order (warnedKeys, readProjects).
	Warnings []string
}

type loadPurpose uint8

const (
	loadRuntime loadPurpose = iota
	loadValidation
	loadLookup
)

// Load reads the daemon's complete runtime configuration, Warnings among it. App private-key
// commands and secrets resolve only after the YAML's non-secret validation has passed.
func Load(path string, env func(string) string) (Config, error) {
	return load(path, env, loadRuntime)
}

// LoadForValidation checks a configuration without executing its App private-key commands or
// secrets reads, and answers its Warnings as Load does. It is the Go equivalent of the shipped
// daemon's `legion config check` path.
func LoadForValidation(path string, env func(string) string) (Config, error) {
	return load(path, env, loadValidation)
}

// LoadForLookup validates the settings and resolves their paths without reading source files
// or obtaining App credentials. Operator commands use it to find the daemon or its database.
func LoadForLookup(path string, env func(string) string) (Config, error) {
	return load(path, env, loadLookup)
}

func load(path string, env func(string) string, purpose loadPurpose) (Config, error) {
	if env == nil {
		env = os.Getenv
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read %s: %w", path, err)
	}
	// yamlerr: the file holds postgres_dsn, URL userinfo and the Apps' private keys, and yaml.v3's
	// text quotes the document.
	var document yaml.Node
	if err := yaml.Unmarshal(data, &document); err != nil {
		return Config{}, fmt.Errorf("parse %s: %s", path, yamlerr.Reason(err))
	}

	root, err := rootMapping(&document)
	if err != nil {
		return Config{}, err
	}
	file, err := readKeys(root)
	if err != nil {
		return Config{}, err
	}
	cfg, err := resolve(file, env, filepath.Dir(path))
	if err != nil {
		return Config{}, err
	}
	if purpose != loadLookup {
		for _, role := range rolePromptFileRoles {
			if file, ok := cfg.RolePromptFiles[role]; ok {
				if _, err := file.Read(role); err != nil {
					return Config{}, err
				}
			}
		}
	}
	if purpose != loadRuntime || file.GitHubApps == nil {
		return cfg, nil
	}
	apps, err := ResolveGitHubApps(cfg.GitHubApps)
	if err != nil {
		return Config{}, err
	}
	cfg.GitHubApps = apps
	return cfg, nil
}

// rootMapping returns the document's root mapping, or nil for an empty file.
func rootMapping(document *yaml.Node) (*yaml.Node, error) {
	if document.Kind == 0 || len(document.Content) == 0 {
		return nil, nil
	}
	root := document.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil, errors.New("config file root must be a mapping")
	}
	return root, nil
}

// readKeys walks the top-level keys in file order, dispatching each modelled one through the key
// table (keytable.go) and classifying the rest.
func readKeys(root *yaml.Node) (fileConfig, error) {
	file := fileConfig{Durations: map[string]int{}, Counts: map[string]int{}}
	if root == nil {
		return file, nil
	}
	for i := 0; i+1 < len(root.Content); i += 2 {
		key, value := root.Content[i].Value, root.Content[i+1]
		var err error
		descriptor, modelled := topLevelByName[key]
		switch {
		case modelled:
			err = descriptor.Read(value, key, &file)
		case warnedKeys[key] != "":
			// The value is read for nothing, so no shape of it is refused: the key changes
			// nothing whatever it says.
			file.Warnings = append(file.Warnings,
				fmt.Sprintf("setting %s changes nothing: %s", key, warnedKeys[key]))
		default:
			err = classify(root.Content[i])
		}
		if err != nil {
			return fileConfig{}, err
		}
	}
	return file, nil
}

// classify refuses an unmodelled key, naming its class.
func classify(node *yaml.Node) error {
	key := node.Value
	if reason, ok := tossedKeys[key]; ok {
		return fmt.Errorf("unknown key %s: %s", key, reason)
	}
	if message, ok := migrationKeys[key]; ok {
		return errors.New(message)
	}
	if !keyShape(key) {
		return errors.New(unknownKeyAt(node, ""))
	}
	return fmt.Errorf("unknown key %s", key)
}

// keyGrammar is the configuration's key grammar: lower-case letters, digits and "_", from a
// letter, 40 characters at most.
var keyGrammar = regexp.MustCompile(`^[a-z][a-z0-9_]{0,39}$`)

// keyShape reports whether name has a key's shape: keyGrammar's, holding no token's run
// (redact.TokenShaped). No key of the configuration holds a run of 8 hex digits, which a lower-case
// hex token that fits keyGrammar does (an API key of 32 hex digits, a legacy GitHub token of 40),
// a run of 10 letters and digits that holds a digit, as a lower-case base36 token does, or a run
// of 16 letters and digits: its words are joined by "_", none of 10 letters holds a digit, and
// none is 16 letters long. It decides only how a refusal names a name the loader refuses anyway:
// an unknown key of that shape is named as written, so a typo keeps its help (`unknown key
// dispach_url`); any other name, one holding an upper-case letter, a "-", a ":", a "/", an "@", a
// space, a run of hex digits or a long run of letters and digits, as a token (`sk-ant-…`, `ghp_…`,
// a hex key, a base36 token) or a URL does, is named by its line alone (unknownKeyAt). A typo
// holding a "-" or an upper-case letter is named by its line too; a short token of the grammar's
// letters (`abc_0123456`) is still named as written.
func keyShape(name string) bool {
	return keyGrammar.MatchString(name) && !redact.TokenShaped(name)
}

// tokenShaped reports whether name, read in any case, holds a token's run (redact.TokenShaped, the
// daemon's one token rule): a run of 8 hex digits, or a run of 10 letters and digits that holds a
// digit or is 16 long. No key of the configuration and no name of a role holds one. It decides only
// how a refusal names a value: a reader names a value as written only when it fits that reader's
// grammar too, the key grammar (keyShape) or the role grammar (roleWordShape), neither of which a
// token holding an upper-case letter fits, or a grammar that takes capitals, a repository's
// (repositoryShape), an owner's, a workflow's file (workflowFilePattern) or a provider_keys
// variable (providerVarName), whose token of mixed case (`glpat-…`, an access key's id) shows only
// its run. A real name holding such a run (`Python3Utilities`) is then named by its place too:
// only the printing narrows, never what the reader takes.
func tokenShaped(name string) bool {
	return redact.TokenShaped(name)
}

// keyShapeWords is keyShape as a refusal says it.
const keyShapeWords = "lower-case letters, digits and _, from a letter, 40 at most, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits"

// unknownKeyAt is the refusal of an unknown key whose name has no key's shape (keyShape), under the
// mapping under names ("" at the file's root): its line, never its text. Such a name is no typo of
// a key; it can be a credential, or a URL holding one, pasted where a key goes, and the URL rule
// the refusal is printed through (redact.URLCredentials) does not read such a URL whole when a
// character that ends a URL in a text, a "'" among them, stands in its userinfo.
func unknownKeyAt(node *yaml.Node, under string) string {
	if under == "" {
		return fmt.Sprintf("unknown key at line %d, whose name has no key's shape (%s)", node.Line, keyShapeWords)
	}
	return fmt.Sprintf("unknown key at line %d under %s, whose name has no key's shape (%s)", node.Line, under, keyShapeWords)
}

// shapelessWord is the refusal of a word of no key's shape (keyShape) written where a key takes
// one of a few words, each of a key's shape (`off or tester`, `tree or issue`, want): its place,
// never its text. place is the key and, where the reader holds it, its line (lineOf). Such a word
// is no typo of one the key takes; it can be a token pasted where the word goes, which no rule
// that reads a URL or a token's run finds whole, so it is named by its place alone. A word of a
// key's shape that the key does not take is named as written, by the key's own refusal.
func shapelessWord(place, want string) error {
	return fmt.Errorf("%s has no key's shape (%s): it must be %s", place, keyShapeWords, want)
}

// lineOf is field and the line of node, the value the file writes there, as a refusal names its
// place: `hooks[0].on at line 18`.
func lineOf(field string, node *yaml.Node) string {
	return fmt.Sprintf("%s at line %d", field, node.Line)
}

// wordNamed is field and word, the value a reader refuses there, as the refusal names them: field
// and the word quoted where the word has a key's shape (keyShape), and field alone where it has
// none. It names a value whose grammar a token can fit or miss alike (a project's key, a bucket's,
// a ServiceAccount's, a claim's or a variant's name, a metadata member of GKE's form): a word a
// reader refuses that has no key's shape can be a token pasted where the word goes, while one that
// has it is a typo the operator reads back.
func wordNamed(field, word string) string {
	if keyShape(word) {
		return field + " " + strconv.Quote(word)
	}
	return field
}

// entryNamed is wordNamed for word, the entry at index (from 0) of the list field: `field entry
// "word"` where the word has a key's shape, and `field entry 2` where it has none.
func entryNamed(field string, index int, word string) string {
	if keyShape(word) {
		return fmt.Sprintf("%s entry %q", field, word)
	}
	return fmt.Sprintf("%s entry %d", field, index+1)
}

// pathWord is the characters of a path a refusal may name as written: lower-case letters, digits,
// ".", "_", "-" and "/".
var pathWord = regexp.MustCompile(`^[a-z0-9._/-]+$`)

// pathShape reports whether a refusal may name path, a path the file writes, as written: a path
// of pathWord's characters that holds no token's run (tokenShaped). It is keyShape's rule for a
// path. A token of mixed case (`ghp_…`, `sk-ant-…`), a base64 one (which holds a "+" or an "="
// beside its capitals) and one holding white space each fall outside pathWord, and tokenShaped
// refuses a lower-case one that fits it, such as a hex key; a path of capitals, white space or a
// control character goes with them, and its refusal names its key alone. A key whose own grammar
// a path must fit (a clean absolute path, cleanAbsolutePath) names no path that falls outside that
// grammar, whatever its shape; pathShape is for the keys whose path the reader holds to no
// grammar, read only once the file is loaded: `instructions` (readDeploymentInstructions), a
// hook's `prompt_file` (ReadHookPrompt) and a role's `prompt_file` (ReadRolePrompt).
func pathShape(path string) bool {
	return pathWord.MatchString(path) && !tokenShaped(path)
}

// nameShape reports whether a refusal may name name, the name of a thing the reader holds to no
// grammar of its own (a hook's), as written: a name of a key's shape (keyShape) or of the role
// grammar (roleWordShape), lower-case letters and digits joined by "_" or by "-", holding no
// token's run. Any other name, one of capitals or another sign, can be a token pasted where the
// name goes, and is named by its place.
func nameShape(name string) bool {
	return keyShape(name) || roleWordShape(name)
}

// memberField is the path a refusal names a member of the mapping or list key by: `key.name`, the
// member's own name, or `key[n]` (place), its index in the file's order, where the reader names the
// member by its place: a project whose key holds a token's run in any case (readProjects), and an
// experiment or a variant whose name holds one (readExperiments, readVariants). The reader takes
// such a name, since its grammar does; only the refusal's text leaves it out.
func memberField(key, name, place string) string {
	if place != "" {
		return key + place
	}
	return key + "." + name
}

// readRuntime reads `runtime`: the `tmux` scalar (no block), or a one-key mapping, `{kubernetes:
// {...}}` or `{tmux: {...}}`, whose block it reads. A bare `kubernetes` scalar is refused: it
// carries no block, and the block is the only source of what a pod needs.
func readRuntime(value *yaml.Node) (*Kubernetes, *Tmux, error) {
	if value.Tag == "!!null" {
		return nil, nil, nil
	}
	if value.Kind == yaml.ScalarNode {
		switch value.Value {
		case "tmux":
			return nil, nil, nil
		case "kubernetes":
			return nil, nil, errors.New("runtime.kubernetes is required when runtime is kubernetes")
		}
		return nil, nil, errors.New("runtime must be 'tmux' or 'kubernetes'")
	}
	shape := errors.New("runtime accepts tmux, kubernetes, or a mapping with the single key kubernetes or tmux")
	if value.Kind != yaml.MappingNode || len(value.Content) != 2 {
		return nil, nil, shape
	}
	switch value.Content[0].Value {
	case "kubernetes":
		k, err := readKubernetes(value.Content[1])
		return k, nil, err
	case "tmux":
		t, err := readTmux(value.Content[1])
		return nil, t, err
	}
	return nil, nil, shape
}

// readString reads a string key; nil for an unset one (absent from its mapping, or null).
func readString(value *yaml.Node, key string) (*string, error) {
	if value == nil || value.Tag == "!!null" {
		return nil, nil
	}
	var read string
	if value.Kind != yaml.ScalarNode || value.Decode(&read) != nil {
		return nil, fmt.Errorf("%s must be a string", key)
	}
	return &read, nil
}

// readBool reads a key that is only true or false, as the controller's loader reads its own
// `dispatch_token_broker`; nil for an unset one (absent from its mapping, or null).
func readBool(value *yaml.Node, key string) (*bool, error) {
	if value == nil || value.Tag == "!!null" {
		return nil, nil
	}
	var read bool
	if value.Tag != "!!bool" || value.Decode(&read) != nil {
		return nil, fmt.Errorf("%s must be true or false", key)
	}
	return &read, nil
}

// readNonEmptyString is a string key whose blank value is a refusal rather than an unset key
// (the shipped `requireNonEmpty`, config.ts).
func readNonEmptyString(value *yaml.Node, key string) (*string, error) {
	read, err := readString(value, key)
	if err != nil || read == nil {
		return read, err
	}
	if strings.TrimSpace(*read) == "" {
		return nil, fmt.Errorf("%s must not be empty", key)
	}
	return read, nil
}

// stringOf is a string key's value, "" when it is unset.
func stringOf(value *yaml.Node, key string) (string, error) {
	read, err := readString(value, key)
	if err != nil || read == nil {
		return "", err
	}
	return *read, nil
}

// cleanAbsolutePath is a path key's value, refused when it is relative or unclean, the empty
// string (`instructions: ""`) among them: the daemon reads such a file at boot from wherever it
// starts, where a relative path resolves against no directory of the operator's. A key written
// with no value at all never reaches it, since describedMembers leaves a null member out and the
// key then reads as unset. The `memory` block's `instructions` and a variant's read through it
// alike, so the two keys answer one refusal. The refusal names the key alone, never the value: a
// value that is no clean absolute path need not be a path at all, and a token pasted where the
// path goes is one.
func cleanAbsolutePath(value *yaml.Node, key string) (string, error) {
	path, err := stringOf(value, key)
	if err != nil {
		return "", err
	}
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return "", fmt.Errorf("%s must be a clean absolute path: the daemon reads it at boot from wherever it starts", key)
	}
	return path, nil
}

// optionalString is a string key a blank value refuses, "" when it is unset.
func optionalString(value *yaml.Node, key string) (string, error) {
	read, err := readNonEmptyString(value, key)
	if err != nil || read == nil {
		return "", err
	}
	return *read, nil
}

// requiredString is optionalString refusing an unset key: "<key> is required" and why, which
// carries its own leading punctuation.
func requiredString(value *yaml.Node, key, why string) (string, error) {
	read, err := optionalString(value, key)
	if err == nil && read == "" {
		err = errors.New(key + " is required" + why)
	}
	return read, err
}

// unknownKeyError is describedMembers' refusal of a name the mapping may not carry, by its line
// alone when the name has no key's shape (unknownKeyAt).
type unknownKeyError struct {
	key  string
	node *yaml.Node
}

func (e unknownKeyError) Error() string {
	if !keyShape(e.node.Value) {
		return unknownKeyAt(e.node, e.key)
	}
	return fmt.Sprintf("unknown key %s.%s", e.key, e.node.Value)
}

// describedMembers returns a mapping's members by name, refusing a name it does not know or names
// twice. A member whose value is null is left out, as an unset key. It is the one reader of a
// mapping in the loader: group is the dotted path of one nestedKeys entry (keytable.go), whose
// members are the names the mapping may carry, each with the line `legion config reference --json`
// prints for it, so every nested key the loader accepts is described. key is the path this mapping
// was reached by, which a refusal names, and which differs from group where a project key or a
// sequence index stands in it. A group nestedKeys does not hold panics: it is a reader naming a
// mapping the configuration reference does not know, which is a bug TestNoKeyBypassesTheKeyTable
// catches, never a value.
func describedMembers(value *yaml.Node, key, group string) (map[string]*yaml.Node, error) {
	described, ok := nestedByPath[group]
	if !ok {
		panic("config: no nestedKeys group " + group)
	}
	found := map[string]*yaml.Node{}
	seen := map[string]bool{}
	for i := 0; i+1 < len(value.Content); i += 2 {
		name, node := value.Content[i].Value, value.Content[i+1]
		if !slices.ContainsFunc(described.Members, func(m member) bool { return m.Name == name }) {
			return nil, unknownKeyError{key, value.Content[i]}
		}
		if seen[name] {
			return nil, fmt.Errorf("%s names %s twice", key, name)
		}
		seen[name] = true
		if node.Tag != "!!null" {
			found[name] = node
		}
	}
	return found, nil
}

// namesKey reports whether the mapping value names the key name, whatever value follows it. It
// reads the mapping's own keys, since describedMembers leaves out a member whose value is null, so
// a key written with nothing after it counts as named.
func namesKey(value *yaml.Node, name string) bool {
	for i := 0; i+1 < len(value.Content); i += 2 {
		if value.Content[i].Value == name {
			return true
		}
	}
	return false
}

// readNatsURLs is `nats_urls`: valid URLs, in order, each once. Each entry must be a non-empty
// string, and an entry the NATS client would read other than as written once the entries are
// joined with commas is refused too, with natsurl's reason (natsurl.EntryRefusal: a comma, an "@"
// after its host, a websocket path that stops parsing once decoded), and so are:
//
//   - an entry whose host and port are not written as an address the NATS client dials
//     (dialableAuthority): one net.SplitHostPort refuses, as an IPv6 address written with a port
//     and no brackets is, or one with a port outside 1 to 65535. Such a list loaded and failed at
//     boot, but for an IPv6 address with a zone written that way, which the client's lookup
//     returns as it is and the client brackets and dials; it is refused too, so it is written in
//     brackets;
//   - an unquoted item of a flow list, `[...]`, plain or tagged (`!!str`), that carries a user name
//     or password: YAML splits an unquoted flow item at every comma, so a credential holding a
//     comma, `,nats://` among them, reaches here as two entries that each parse, and the daemon
//     would dial the credential's head as a host and print it. A block list or a quoted item is
//     never split: a comma in one is an entry that holds the comma, refused with natsurl's
//     CommaReason;
//   - a list that mixes websocket (ws, wss) and other schemes, which the NATS client refuses at
//     boot, so `legion config check` and boot refuse the same list;
//   - a list natsurl.Check refuses: its tail rule, which at load refuses only a later entry a
//     person wrote with a user name or password and none of the schemes nats, tls, ws and wss,
//     since the two rules above already refuse every list a comma in a credential split.
//
// Every refusal names its entry by its position alone (`nats_urls entry 2`), never by any of its
// text: a credential holding a "/", "?", "#", space or comma ends url.Parse's authority early, so
// the entry does not parse, or parses with a part of the credential as its host, and nothing that
// reads a URL finds such a credential to cut; a query can hold a token too.
func readNatsURLs(value *yaml.Node, key string) ([]string, error) {
	if value.Tag == "!!null" {
		return nil, nil
	}
	if value.Kind != yaml.SequenceNode {
		return nil, fmt.Errorf("%s must be an array of non-empty strings", key)
	}
	flow := value.Style&yaml.FlowStyle != 0
	read := make([]string, 0, len(value.Content))
	urls := make([]string, 0, len(value.Content))
	for index, item := range value.Content {
		var raw string
		if item.Kind != yaml.ScalarNode || item.Tag != "!!str" || item.Decode(&raw) != nil || raw == "" {
			return nil, fmt.Errorf("%s entry %d must be a non-empty string", key, index+1)
		}
		// The quoting bits, not Style == 0: a plain item written with an explicit tag has
		// yaml.TaggedStyle and is split at its commas all the same.
		if flow && item.Style&(yaml.SingleQuotedStyle|yaml.DoubleQuotedStyle) == 0 && strings.Contains(raw, "@") {
			return nil, fmt.Errorf("%s entry %d carries a user name or password in an unquoted [...] list item; quote it, or write the list as a block list", key, index+1)
		}
		// A comma first, so an entry that lists two servers, or a credential holding a comma, gets
		// the comma's reason, which says how to write it, whatever else of it would not parse.
		if strings.Contains(raw, ",") {
			return nil, fmt.Errorf("%s entry %d cannot be read: %s", key, index+1, natsurl.CommaReason)
		}
		parsed, err := endpointURL(raw, key)
		if err != nil {
			return nil, fmt.Errorf("%s entry %d%s", key, index+1, strings.TrimPrefix(err.Error(), key))
		}
		if why := natsurl.EntryRefusal(raw); why != "" {
			return nil, fmt.Errorf("%s entry %d cannot be read: %s", key, index+1, why)
		}
		if !dialableAuthority(parsed) {
			return nil, fmt.Errorf("%s entry %d cannot be read: its host and port are no address the NATS client can dial; write an IPv6 host in brackets ([::1]:4222), and a port from 1 to 65535 or none", key, index+1)
		}
		read = append(read, raw)
		if !slices.Contains(urls, raw) {
			urls = append(urls, raw)
		}
	}
	for index := 1; index < len(read); index++ {
		if websocketURL(read[index]) != websocketURL(read[0]) {
			return nil, fmt.Errorf("%s entry %d cannot be read: the list mixes websocket (ws, wss) and other (nats, tls) schemes, which the NATS client refuses; list servers of one kind", key, index+1)
		}
	}
	// Every entry here is a URL endpointURL took, none blank, so Check drops none and its position
	// is the entry's in the file.
	if _, position, why := natsurl.Check(read); why != "" {
		return nil, fmt.Errorf("%s entry %d cannot be read: %s", key, position, why)
	}
	return urls, nil
}

// dialableAuthority reports whether parsed, a nats_urls entry endpointURL read, names its host and
// port as the NATS client dials them, reading the URL alone: nothing is looked up. The client dials
// the URL's host and port as written (a host that is an IP address, or one whose lookup finds
// nothing) or each address the host's lookup answers, joined with the port, adding the scheme's
// default port where the URL names none (nats.go v1.55.0 addURLToPool and createConn), so the
// authority must split as net.SplitHostPort splits one, an IPv6 host in brackets, and a port it
// names must be 1 to 65535. The one form refused that the client would dial is an IPv6 address
// with a zone, a port and no brackets: its lookup answers the address as it is, and the join
// brackets it.
func dialableAuthority(parsed *url.URL) bool {
	authority, port := strings.TrimSuffix(parsed.Host, ":"), parsed.Port()
	if port == "" {
		// Any valid port stands in for the default the client adds.
		authority += ":4222"
	}
	if _, _, err := net.SplitHostPort(authority); err != nil {
		return false
	}
	if port == "" {
		return true
	}
	number, err := strconv.Atoi(port)
	return err == nil && number >= 1 && number <= 65535
}

// websocketURL reports whether raw, a nats_urls entry endpointURL accepted, names ws or wss, as the
// NATS client reads a server's scheme (isWebsocketScheme).
func websocketURL(raw string) bool {
	parsed, err := url.Parse(raw)
	return err == nil && (strings.EqualFold(parsed.Scheme, "ws") || strings.EqualFold(parsed.Scheme, "wss"))
}

// dispatchBase is `dispatch_url`: a base URL, never its clients' `/mcp` endpoint, which the clients
// append themselves (the shipped `requireNoMcpSuffix`, config.ts). A trailing slash is gone
// by then, so `/mcp/` is caught too. Its scheme must be http or https: anything else — a typo such
// as `htp` — is a misconfiguration `legion config check` should catch now, rather than reaching the
// daemon's HTTP client as "unsupported protocol scheme", which the boot's readiness gate would
// otherwise wait out forever as if Dispatch were merely unreachable (LEGION-580). A scheme of no
// key's shape is refused by the key alone (shapelessWord): url.Parse takes a scheme of letters,
// digits, "+", "-" and ".", which a lower-case token pasted before a `://` is.
func dispatchBase(value, key string) (string, error) {
	parsed, err := validURL(value, key)
	if err != nil {
		return "", err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		if !keyShape(parsed.Scheme) {
			return "", shapelessWord(key+"'s scheme", "http or https")
		}
		return "", fmt.Errorf("%s must be http or https, not %q", key, parsed.Scheme)
	}
	base, err := trimmedBase(parsed, key)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(base, "/mcp") {
		return "", fmt.Errorf("%s must be the dispatch service base URL, not the /mcp endpoint", key)
	}
	return base, nil
}

// readStrings reads a sequence of non-empty strings, in order and with repeats — the shipped
// `readArgv` (config.ts); a caller that wants a set dedupes it.
func readStrings(value *yaml.Node, key string) ([]string, error) {
	if value.Tag == "!!null" {
		return nil, nil
	}
	refusal := fmt.Errorf("%s must be an array of non-empty strings", key)
	if value.Kind != yaml.SequenceNode {
		return nil, refusal
	}
	read := make([]string, 0, len(value.Content))
	for _, entry := range value.Content {
		var s string
		if entry.Kind != yaml.ScalarNode || entry.Tag != "!!str" || entry.Decode(&s) != nil || s == "" {
			return nil, refusal
		}
		read = append(read, s)
	}
	return read, nil
}

// readLaunchPrefix is `omp_launch_prefix`, argv, refused when it runs `secrets`. A pane's XDG home
// is the daemon's isolated one: the secrets client finds no secretsd config there, and sops no age
// identity — and handing a pane that identity would hand every pane every agent-tier secret on the
// box. A provider key is named in provider_keys instead, and reaches OMP as a daemon-held file.
func readLaunchPrefix(value *yaml.Node, key string) ([]string, error) {
	prefix, err := readStrings(value, key)
	if err != nil || len(prefix) == 0 {
		return prefix, err
	}
	if filepath.Base(prefix[0]) == "secrets" {
		return nil, errors.New(`omp_launch_prefix runs "secrets", which cannot decrypt inside a Go pane (its XDG home is isolated); name the keys in provider_keys instead`)
	}
	return prefix, nil
}

// envVarName is a name a shell accepts as a variable: what a provider key becomes in OMP's
// environment, and a single argv word for `secrets get`, never a command line.
var envVarName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// envNameRule is the refusal's words for a name envVarName does not match.
const envNameRule = "must be an environment variable name (letters, digits, and underscores, not starting with a digit)"

// envNameRefusal is the refusal of entry, the 1-based position in key's map of a variable name
// envVarName does not match. It names the entry by its position, never its text: what stands where
// a variable name goes can be a credential pasted into the wrong place, and the refusal is printed
// as it is (`legion stop`, `legion config check`).
func envNameRefusal(key string, entry int) error {
	return fmt.Errorf("%s entry %d: its key %s", key, entry, envNameRule)
}

// providerVarName is the variable a provider_keys entry names: an envVarName in upper case, as every
// provider's variable is (ANTHROPIC_API_KEY, GEMINI_API_KEY). The variable is the entry's name in
// every refusal, log line, settings answer and file name, so a provider's key pasted in its place,
// most of which hold a lowercase letter, is refused rather than printed under that name.
var providerVarName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)

// providerVarRule is the refusal's words for a name providerVarName does not match.
const providerVarRule = "must be an upper-case environment variable name (upper-case letters, digits, and underscores, not starting with a digit)"

// providerVarNamed is env, the variable of the provider_keys entry at entry (from 1), as a refusal
// names it: as written where it holds no token's run in any case (tokenShaped), since
// providerVarName takes capitals and an upper-case token, such as an access key's id, fits it, and
// `the variable of entry n` otherwise.
func providerVarNamed(env string, entry int) string {
	if tokenShaped(env) {
		return fmt.Sprintf("the variable of entry %d", entry)
	}
	return env
}

// spendAttributesRule is the refusal's words for an operator value of
// runtime.SpendAttributesVariable that runtime.SpendAttributesRefusal refuses: one malformed
// member is caught by the detector's caller with an empty hand, so it costs the launch the whole
// variable. The two readers of that value (readPodEnv, readPaneEnv) share this clause and keep
// their own verb before it, so each refusal reads as its own configuration key's sentence.
const spendAttributesRule = "a value the agent's OpenTelemetry detector would throw on, which costs the launch every attribute of the variable, the operator's own among them"

// spendAttributesRefusal is runtime.SpendAttributesRefusal of value, an operator's
// runtime.SpendAttributesVariable, with the member it refuses named by its place among the value's
// comma-separated members (`its member 2 …`), never as written: a member the detector would throw
// on fits no grammar of the variable, and can be a credential pasted there. Each member is judged
// alone, in order, as the runtime judges them, so the first it refuses is the one the runtime's
// own reason quotes; "" where it refuses none.
func spendAttributesRefusal(value string) string {
	for index, member := range strings.Split(value, ",") {
		why := runtime.SpendAttributesRefusal(member)
		if why == "" {
			continue
		}
		rest := strings.TrimPrefix(why, "its member ")
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return fmt.Sprintf("its member %d is one the detector throws on", index+1)
		}
		return fmt.Sprintf("its member %d%s", index+1, strings.TrimPrefix(rest, quoted))
	}
	return ""
}

// ProviderKey is one `provider_keys` entry: Env, the variable Oh My Pi reads (GEMINI_API_KEY), and
// where its value is held in this deployment, named apart because a deployment names its secrets per
// environment while the provider's variable is fixed. Secret is the key that holds it
// (GEMINI_API_KEY_TESTS) — a secretsd key under tmux, a key of the providers Secret under
// kubernetes — or File, set instead when the entry's value is `file:/abs/path`: the file the daemon
// reads the value from at boot, under tmux alone. Exactly one of the two is set.
type ProviderKey struct {
	Env    string
	Secret string
	File   string
}

// providerKeyFilePrefix marks a `provider_keys` value that names a file rather than a key.
const providerKeyFilePrefix = "file:"

// providerKeysShape is the refusal for anything but the mapping.
const providerKeysShape = "provider_keys must be a mapping of the variable OMP reads to the key that holds it (a secretsd key, or file:/abs/path under runtime tmux; under runtime kubernetes, a key of the providers Secret), e.g. {GEMINI_API_KEY: GEMINI_API_KEY_TESTS}"

// paneGitHubEnv are the gh variables the daemon sets on every pane and pod (tmux's panePairs, the
// sandbox runtime's ghAgentEnv): LEGION_GH_OWNERS_DIR, the role's gh bundle (one directory of gh
// files per owner of the project), GH_CONFIG_DIR, its issue's owner's directory, LEGION_GH_PATH,
// the real gh the `legion gh` wrapper runs, and GH_TOKEN, GITHUB_TOKEN and GH_HOST set to the
// empty string so nothing outranks the files. Each runtime's runtimeOwned holds the six and refuses
// a provider key named for one — tmux at its construction, after boot has read every provider key
// from secretsd, kubernetes in CheckPod — so the loader refuses it first, where `legion config
// check` sees it: the shim refuses to start over a provider key its own environment
// already names, an empty value included (shim.ReadProviderEnv, LEGION-186), so such a key would
// stop every pane.
var paneGitHubEnv = []string{"GH_CONFIG_DIR", "GH_TOKEN", "GITHUB_TOKEN", "GH_HOST", "LEGION_GH_OWNERS_DIR", "LEGION_GH_PATH"}

// readProviderKeys is `provider_keys`: a mapping of the variable OMP reads to the key that holds
// it, both sides environment variable names, or to `file:` and the absolute path of the file that
// holds it, in file order. A variable named twice is refused rather than one entry silently
// winning, as is one the daemon sets on every pane itself. Which runtime reads a file, and which
// of the names runtime.PaneVariableRefusal refuses a tmux pane, are resolve's to check
// (checkProviderKeyFiles, checkTmuxProviderKeyNames).
func readProviderKeys(value *yaml.Node, key string) ([]ProviderKey, error) {
	if value.Tag == "!!null" {
		return nil, nil
	}
	if value.Kind != yaml.MappingNode {
		return nil, errors.New(providerKeysShape)
	}
	keys := []ProviderKey{}
	seen := map[string]int{}
	for i := 0; i+1 < len(value.Content); i += 2 {
		envNode, secretNode := value.Content[i], value.Content[i+1]
		env, entry := envNode.Value, i/2+1
		if envNode.Kind != yaml.ScalarNode || !providerVarName.MatchString(env) {
			// By its position, not its text: what stands where a variable name goes can be a key
			// pasted into the wrong place, and this refusal is printed as it is.
			return nil, fmt.Errorf("%s entry %d: its key (the variable OMP reads) %s", key, entry, providerVarRule)
		}
		named := providerVarNamed(env, entry)
		if strings.HasPrefix(env, "AGENT_SECRETS_") {
			return nil, fmt.Errorf("%s names %s: an AGENT_SECRETS_* variable is the runtime's (AGENT_SECRETS_URL, AGENT_SECRETS_KEY_DIR) or the daemon's own agent-secrets machine login, and is never exported into an agent's environment", key, named)
		}
		if env == ghconfig.SessionRESTBudgetVariable {
			return nil, fmt.Errorf("%s names %s, which the daemon sets on every pane and pod from github_session_rest_budget, so a provider key may not use that name", key, env)
		}
		if slices.Contains(paneGitHubEnv, env) {
			return nil, fmt.Errorf("%s names %s, which the daemon sets on every pane and pod (the role's GitHub App tokens are the gh files under LEGION_GH_OWNERS_DIR, GH_CONFIG_DIR its issue's owner's and LEGION_GH_PATH the real gh `legion gh` runs; GH_TOKEN, GITHUB_TOKEN and GH_HOST are emptied so nothing outranks them), so a provider key may not use that name", key, env)
		}
		if earlier, twice := seen[env]; twice {
			if tokenShaped(env) {
				return nil, fmt.Errorf("%s entry %d names the variable entry %d names: a variable is named once", key, entry, earlier)
			}
			return nil, fmt.Errorf("%s names %s twice", key, env)
		}
		seen[env] = entry
		var secret string
		if secretNode.Kind != yaml.ScalarNode || secretNode.Decode(&secret) != nil {
			return nil, fmt.Errorf("%s value for %s (the key that holds it) must be a string", key, named)
		}
		if path, isFile := strings.CutPrefix(secret, providerKeyFilePrefix); isFile {
			if !filepath.IsAbs(path) {
				// By the variable alone: a value that is no path can be the provider's key itself,
				// pasted after the `file:` where its path goes.
				return nil, fmt.Errorf("%s value for %s names a file by a path that is not absolute; write %s/abs/path", key, named, providerKeyFilePrefix)
			}
			keys = append(keys, ProviderKey{Env: env, File: filepath.Clean(path)})
			continue
		}
		if !envVarName.MatchString(secret) {
			// By the variable it is for, not its text: a value that is no secretsd key's name can be
			// the provider's key itself, pasted where its name goes.
			return nil, fmt.Errorf("%s value for %s (the key that holds it) %s, or %s and an absolute path", key, named, envNameRule, providerKeyFilePrefix)
		}
		keys = append(keys, ProviderKey{Env: env, Secret: secret})
	}
	return keys, nil
}

func readInt(value *yaml.Node, key string) (*int, error) {
	if value == nil || value.Tag == "!!null" {
		return nil, nil
	}
	var read int
	if value.Tag != "!!int" || value.Decode(&read) != nil {
		return nil, fmt.Errorf("%s must be an integer", key)
	}
	return &read, nil
}

// readHours is a key in hours (`linger_hours`, `production_check_hours`,
// `worker_background_hours`, `stalled_tree_notice_hours`): a positive number of hours, a
// decimal among them (0.3 is 18 minutes), bounded as the shipped key is, by the timer bound in
// whole hours (config.ts MAX_TIMER_HOURS). A value too small to be a nanosecond is refused, never
// read as zero: the engine arms the deadline it is given, so a zero would close a finished tree
// at once and take its workspace with it, bound a check before its first look, or tell a
// project's controller about every tree of it that is between two turns.
func readHours(value *yaml.Node, key string) (*time.Duration, error) {
	return readUnit(value, key, time.Hour, maxTimerSeconds/3600)
}

// readMinutes is readHours' twin for a key written in minutes (`worker_silence_minutes`,
// `pod_update_grace_minutes`): a positive number of minutes, a decimal among them, bounded by the
// timer bound in whole minutes (maxTimerMinutes), and nil for a key the file writes with no value
// at all.
//
// Why these keys are in minutes where readHours' keys are in hours: their bounds are tens of
// minutes. In hours an operator writes half an hour as 0.5, and a key whose values are written as
// fractions is a key whose floor gets read as a number of hours: worker_silence_minutes' 16-minute
// floor would be 0.2666… there, which neither the file nor a refusal naming it could state
// plainly, and 0.5 meant as half an hour is half a minute to a reader of such a key. The unit an
// operator will write the bound in is therefore the unit the key takes.
//
// A value too small to hold a nanosecond is refused exactly as a non-positive one is, never read
// as zero: a bound of zero or less is the repair switched off (workflow.SilentPhaseWorker names
// no worker silent under one), so a value that rounded to zero would leave that deployment with
// no silence repair at all while its file read as though it had set one. An update round with a
// bound of zero would replace its pod at the tick that opens it, before any role read the ask.
func readMinutes(value *yaml.Node, key string) (*time.Duration, error) {
	return readUnit(value, key, time.Minute, maxTimerMinutes)
}

// readUnit is the body readHours and readMinutes share, for a key written as a number of unit
// and bounded at most of them: a positive number, a decimal among them, refused above most and
// refused when it is too small to hold a nanosecond of unit, and nil for a key the file writes
// with no value at all. It is one function because the two keys differ in nothing but their unit
// and their bound, and because the refusals a test compares whole are then written once.
func readUnit(value *yaml.Node, key string, unit time.Duration, most int) (*time.Duration, error) {
	if value.Tag == "!!null" {
		return nil, nil
	}
	var read float64
	if (value.Tag != "!!int" && value.Tag != "!!float") || value.Decode(&read) != nil {
		return nil, fmt.Errorf("%s must be a number", key)
	}
	if !(read > 0) {
		return nil, fmt.Errorf("%s must be a positive number", key)
	}
	if read > float64(most) {
		return nil, fmt.Errorf("%s must be at most %d", key, most)
	}
	duration := time.Duration(math.Round(read * float64(unit)))
	if duration <= 0 {
		return nil, fmt.Errorf("%s must be a positive number", key)
	}
	return &duration, nil
}

// readMinutesOrOff is readMinutes for a key whose 0 turns its rule off
// (`controller_turn_bound_minutes`), and readHoursOrOff readHours for one in hours
// (`controller_session_max_age_hours`): 0 reads as a zero duration, which the rule reads as off,
// and every other value is read as readUnit reads it, so a negative value, one too small to hold a
// nanosecond and one past the timer bound are still refused, each refusal saying that 0 is the
// rule off.
func readMinutesOrOff(value *yaml.Node, key string) (*time.Duration, error) {
	return readUnitOrOff(value, key, time.Minute, maxTimerMinutes)
}

func readHoursOrOff(value *yaml.Node, key string) (*time.Duration, error) {
	return readUnitOrOff(value, key, time.Hour, maxTimerSeconds/3600)
}

// readUnitOrOff is the body readMinutesOrOff and readHoursOrOff share (readUnit's, with 0 taken).
func readUnitOrOff(value *yaml.Node, key string, unit time.Duration, most int) (*time.Duration, error) {
	var read float64
	if (value.Tag == "!!int" || value.Tag == "!!float") && value.Decode(&read) == nil && read == 0 {
		off := time.Duration(0)
		return &off, nil
	}
	duration, err := readUnit(value, key, unit, most)
	if err != nil {
		return nil, fmt.Errorf("%w, or 0 to turn the rule off", err)
	}
	return duration, nil
}

// readShare is a key written as a share of a whole (`github_graphql_share`): a finite number at
// least MinGitHubGraphQLShare and at most 1, a decimal among them, and nil for a key the file
// writes with no value at all. A share below the floor asks for a pause no deployment needs -
// one of 0 would wait forever after the first query, and a share of 1e-12 a pause past what a
// time.Duration holds - and one above 1 a pause below nothing, so both are refused, as are NaN,
// the infinities and anything that is not a number (`1/4` among them, which YAML reads as a
// string).
func readShare(value *yaml.Node, key string) (*float64, error) {
	if value.Tag == "!!null" {
		return nil, nil
	}
	var read float64
	if (value.Tag != "!!int" && value.Tag != "!!float") || value.Decode(&read) != nil {
		return nil, fmt.Errorf("%s must be a number", key)
	}
	if math.IsNaN(read) || math.IsInf(read, 0) || read < MinGitHubGraphQLShare || read > 1 {
		return nil, fmt.Errorf("%s must be at least %v and at most 1", key, MinGitHubGraphQLShare)
	}
	return &read, nil
}

// validURL is the shipped `validateUrl` (config.ts) for the URLs this daemon dials or
// hands out: a scheme and a host, or the key is refused.
func validURL(value, key string) (*url.URL, error) {
	parsed, err := url.Parse(value)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("%s must be a valid URL", key)
	}
	if natsurl.UserinfoPastHost(parsed) {
		return nil, fmt.Errorf("%s cannot be read: %s", key, natsurl.UserinfoPastHostReason)
	}
	return parsed, nil
}

// endpointURL is validURL for a URL that names an endpoint, never a request: NATS and Envoy
// credentials belong in URL userinfo or a secret, not in a query that would reach a pod's
// environment and any diagnostic that names it. An endpoint path remains valid.
func endpointURL(value, key string) (*url.URL, error) {
	parsed, err := validURL(value, key)
	if err != nil {
		return nil, err
	}
	if err := noQueryOrFragment(parsed, key); err != nil {
		return nil, fmt.Errorf("%w; use URL userinfo or a secret for credentials", err)
	}
	return parsed, nil
}

func noQueryOrFragment(parsed *url.URL, key string) error {
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return fmt.Errorf("%s must not include a query string or fragment", key)
	}
	return nil
}

// baseURL is the shipped `normalizeBaseUrl` (config.ts): a URL a path is appended to, so
// a query or fragment is refused and trailing slashes are dropped.
func baseURL(value, key string) (string, error) {
	parsed, err := validURL(value, key)
	if err != nil {
		return "", err
	}
	return trimmedBase(parsed, key)
}

// trimmedBase is baseURL's own normalization, on an already-validated URL: a query or fragment is
// refused and trailing slashes are dropped. dispatchBase shares it after its own scheme check,
// which must read the parsed URL's Scheme directly rather than re-parsing a normalized string.
func trimmedBase(parsed *url.URL, key string) (string, error) {
	if err := noQueryOrFragment(parsed, key); err != nil {
		return "", err
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

// underConfig resolves a path key against the directory of the file that set it.
func underConfig(path, configDir string) string {
	if filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(configDir, path)
}

// resolve applies the environment and the defaults, and validates what the daemon cannot start
// without. Where a key has both a file and an environment source, the file wins, as it does in
// the shipped loader. configDir is the directory of the file the keys came from: a relative
// path in it is relative to the file, never to the cwd a command was launched from.
func resolve(file fileConfig, env func(string) string, configDir string) (Config, error) {
	cfg := Config{
		Port:                 defaultPort,
		Bind:                 defaultBind,
		Runtime:              Runtime{Name: defaultRuntimeName},
		AdmissionCap:         defaultAdmissionCap,
		WorkerWakesPerMinute: defaultWorkerWakesPerMinute,
		GitHubGraphQLShare:   DefaultGitHubGraphQLShare,
		EnvoyURL:             defaultEnvoyURL,
		Gates:                Gates{Design: DesignGateRootIssues.Steps()},
		Linger:               72 * time.Hour,
		ProductionCheckBound: 336 * time.Hour,
		PodUpdateGrace:       defaultPodUpdateGrace,
		StalledTreeNotice:    6 * time.Hour,
		WorkerSilence:        defaultWorkerSilence,
		WorkerBackground:     defaultWorkerBackground,
		ReviewRoundCap:       DefaultReviewRoundCap,
		// The two controller replacement bounds take their defaults here and the file's number,
		// 0 among them, below.
		ControllerTurnBound:     defaultControllerTurnBound,
		ControllerSessionMaxAge: defaultControllerSessionMaxAge,
		Warnings:                file.Warnings,
	}
	if file.Project == nil || strings.TrimSpace(*file.Project) == "" {
		return Config{}, errors.New("project is required")
	}
	// The key's shape is refused before any other setting is resolved (CheckProjectKey says why).
	if err := CheckProjectKey(*file.Project); err != nil {
		return Config{}, err
	}
	cfg.Project = *file.Project

	if file.StateDir == nil || strings.TrimSpace(*file.StateDir) == "" {
		return Config{}, errors.New("state_dir is required")
	}
	// The state directory is absolute from the load on, made so against the configuration file's
	// directory and then the working directory, and every reader takes this path: the start's
	// registry, the worker stream socket, the panes' files and their home, and the tmux workspace
	// directory each phase task's working copy line names. So the line break the line ends at is
	// refused here, in the very path the daemon uses. Each refusal names the key alone, never the
	// path: a path holding a line break is no clean path, and one may be a secret of several lines
	// pasted where the path goes.
	absolute, err := filepath.Abs(underConfig(*file.StateDir, configDir))
	if err != nil {
		return Config{}, fmt.Errorf("resolve state_dir: %w", err)
	}
	if strings.ContainsAny(absolute, "\n\r") {
		return Config{}, errors.New("state_dir, as the daemon resolves it, holds a line break, which a state directory may not hold: under tmux the working copy line every phase task opens with names a workspace directory under it and ends at its line break")
	}
	cfg.StateDir = absolute

	cfg.PostgresDSN = env("LEGION_POSTGRES_DSN")
	postgresKey := "LEGION_POSTGRES_DSN"
	if file.PostgresDSN != nil {
		cfg.PostgresDSN, postgresKey = *file.PostgresDSN, "postgres_dsn"
	}
	if strings.TrimSpace(cfg.PostgresDSN) == "" {
		return Config{}, errors.New("postgres_dsn is required (or set LEGION_POSTGRES_DSN)")
	}
	// By the key alone (pgdsn.Refusal): an unencoded "@" after the user part is where a password
	// holding an "@" or a "/" leaves part of itself, read as the host, the database or the query,
	// which every connect error prints.
	if err := pgdsn.Refusal(postgresKey, cfg.PostgresDSN); err != nil {
		return Config{}, err
	}

	// The deployment's private-name rule file: the variable first and the file's key over it, as
	// postgres_dsn is read. A variable set to the empty string names none, as a role's guard reads
	// the same variable (leakguard.Guard.rules); a key set to it is refused by its reader, as every
	// other path key's is. The variable is a setting of its own and not a fallback the key retires:
	// a daemon of an earlier release refuses the key, so a deployment that may roll back names the
	// file there.
	if named := env(leakguard.RulesFileVar); named != "" {
		cfg.PrivateNameRulesFile, cfg.PrivateNameRulesNamedBy = named, leakguard.RulesFileVar
	}
	if file.PrivateNameRulesFile != nil {
		cfg.PrivateNameRulesFile, cfg.PrivateNameRulesNamedBy = underConfig(*file.PrivateNameRulesFile, configDir), "private_name_rules_file"
	}

	if file.Port != nil {
		cfg.Port = *file.Port
	}
	if cfg.Port < 1 || cfg.Port > 65535 {
		return Config{}, errors.New("port must be a valid TCP port (1-65535)")
	}

	if file.Bind != nil {
		cfg.Bind = *file.Bind
	}
	if strings.TrimSpace(cfg.Bind) == "" {
		return Config{}, errors.New("bind must not be empty")
	}
	if file.AdvertiseHost != nil {
		if file.Kubernetes == nil {
			return Config{}, errors.New("advertise_host is not used when runtime is tmux: every pane dials the daemon's own unix socket; remove advertise_host")
		}
		cfg.AdvertiseHost = *file.AdvertiseHost
	}
	if err := resolveDispatchTokenBroker(file, configDir, &cfg); err != nil {
		return Config{}, err
	}

	if file.Kubernetes != nil {
		if err := resolveKubernetes(file, configDir, &cfg); err != nil {
			return Config{}, err
		}
	}
	cfg.Runtime.Tmux = resolveTmux(file.Tmux, configDir)
	if err := checkProviderKeyFiles(file); err != nil {
		return Config{}, err
	}
	if err := checkTmuxProviderKeyNames(file); err != nil {
		return Config{}, err
	}

	switch {
	case file.AdmissionCap != nil:
		cfg.AdmissionCap = *file.AdmissionCap
	case env("LEGION_ADMISSION_CAP") != "":
		parsed, err := strconv.Atoi(env("LEGION_ADMISSION_CAP"))
		if err != nil || parsed < 1 {
			return Config{}, errors.New("LEGION_ADMISSION_CAP must be a positive integer")
		}
		cfg.AdmissionCap = parsed
	}
	if cfg.AdmissionCap < 1 {
		return Config{}, errors.New("admission_cap must be a positive integer")
	}
	if file.AdmissionP0Bound != nil {
		if !store.ValidP0Bound(*file.AdmissionP0Bound) {
			return Config{}, fmt.Errorf("admission_p0_bound must be %s, or left out for no bound", store.P0BoundRange)
		}
		cfg.AdmissionP0Bound = new(*file.AdmissionP0Bound)
	}

	if file.WorkerWakesPerMinute != nil {
		cfg.WorkerWakesPerMinute = *file.WorkerWakesPerMinute
	}
	// 0 is the pacing off, which is why the rate's row names no positive default: that reader
	// refuses it.
	if cfg.WorkerWakesPerMinute < 0 {
		return Config{}, errors.New("worker_wakes_per_minute must be 0 (the pacing off) or a positive integer")
	}
	if file.ControllerTurnBound != nil {
		cfg.ControllerTurnBound = *file.ControllerTurnBound
	}
	if file.ControllerSessionMaxAge != nil {
		cfg.ControllerSessionMaxAge = *file.ControllerSessionMaxAge
	}

	if file.GitHubGraphQLShare != nil {
		cfg.GitHubGraphQLShare = *file.GitHubGraphQLShare
	}

	if err := resolveStage2(file, configDir, &cfg); err != nil {
		return Config{}, err
	}
	if err := resolveStage3(file, configDir, &cfg); err != nil {
		return Config{}, err
	}
	if err := resolveRoles(file, configDir, &cfg); err != nil {
		return Config{}, err
	}
	if err := resolveControllerLaunch(file, &cfg); err != nil {
		return Config{}, err
	}
	resolveControllerP0(file, &cfg)
	if err := checkSlackChannels(cfg); err != nil {
		return Config{}, err
	}
	if file.Capabilities != nil {
		cfg.Capabilities = *file.Capabilities
	}
	cfg.WorkerBackends = file.WorkerBackends
	cfg.RoleConfigFiles = file.RoleConfigFiles
	if err := checkRoleConfigFiles(cfg); err != nil {
		return Config{}, err
	}
	rolePromptFiles, err := resolveRolePromptFiles(file.RolePromptFiles, configDir)
	if err != nil {
		return Config{}, err
	}
	cfg.RolePromptFiles = rolePromptFiles
	cfg.WorkerStallBackstops, cfg.StallLimits = file.WorkerStallBackstops, resolveStallLimits(env)
	if err := checkStallBackstops(cfg); err != nil {
		return Config{}, err
	}
	if err := checkWorkerSilence(cfg); err != nil {
		return Config{}, err
	}
	if err := checkWorkerBackground(cfg); err != nil {
		return Config{}, err
	}
	if err := checkMemory(cfg); err != nil {
		return Config{}, err
	}
	if err := checkExperiments(cfg); err != nil {
		return Config{}, err
	}
	if err := checkRepositoryRenames(file, &cfg); err != nil {
		return Config{}, err
	}
	if err := resolveLeakCheck(file, env, &cfg); err != nil {
		return Config{}, err
	}
	if err := checkCommitIssueTrailerRenames(&cfg); err != nil {
		return Config{}, err
	}
	cfg.Hooks = settleHooks(file.Hooks, configDir)
	// Every key whose names it judges is set by now.
	if err := checkDeploymentRoleKeys(cfg); err != nil {
		return Config{}, err
	}
	if cfg.Runtime.Name == "kubernetes" {
		if err := checkPodReachable(cfg); err != nil {
			return Config{}, err
		}
		// The floor is the pod's lease release: a role's shim waits for its CodeGraph warm-up to
		// release its lease on the issue volume inside the pod's terminationGracePeriodSeconds,
		// which is this key (the launcher passes it the shim as --stop-grace), and the whole stop
		// fits only from shim.MinStopGrace up; a smaller grace would have the launcher kill the
		// shim with the lease held. Kubernetes-only: the tmux runtime passes its shims neither
		// --stop-grace nor --warm-codegraph, and the daemon warms tmux workspaces itself.
		if cfg.WorkerStopTimeout < shim.MinStopGrace {
			return Config{}, fmt.Errorf("worker_stop_timeout_seconds must be at least %d when runtime is kubernetes: a role's stop gives its agent %s to exit, drains its output for %s and waits %s for the CodeGraph warm-up to release its lease (%s + %s + %s = %s)",
				int(shim.MinStopGrace/time.Second), shim.DefaultGrace, shim.DrainTimeout, shim.MinWarmUpDrain,
				shim.DefaultGrace, shim.DrainTimeout, shim.MinWarmUpDrain, shim.MinStopGrace)
		}
	}
	return cfg, nil
}

// resolveControllerLaunch settles `controller`: the operator's launch unless the file names the
// daemon's — an Agent Sandbox pod of its own under kubernetes (which already requires Dispatch), a
// pane in a window of its own under tmux, where the controller's Dispatch is dispatch_url, so the
// daemon's launch needs it. runtime.kubernetes.resources.controller sizes that pod, so the
// operator's launch refuses the key wherever the file names it, an entry setting no field included,
// rather than read a key that sizes nothing. The file's own block is read: the settled one holds
// the controller's default reservation whether or not the file named it.
// runtime.kubernetes.pod.controller_service_account names the ServiceAccount that same pod runs as,
// so the operator's launch refuses it too, as a key that names the account of no pod; a named one
// is never blank, since the loader refuses a blank value (optionalString). A word the key does not
// take is named only where it has a key's shape, and refused by the key alone otherwise
// (shapelessWord).
func resolveControllerLaunch(file fileConfig, cfg *Config) error {
	cfg.ControllerLaunch = ControllerLaunchOperator
	if file.Controller != nil {
		switch launch := ControllerLaunch(*file.Controller); launch {
		case ControllerLaunchOperator:
		case ControllerLaunchDaemon:
			if cfg.DispatchURL == "" {
				return errors.New("controller: daemon needs dispatch_url: the controller the daemon launches works the project's Dispatch issues")
			}
			cfg.ControllerLaunch = launch
		default:
			if !keyShape(*file.Controller) {
				return shapelessWord("controller", "'operator' or 'daemon'")
			}
			return fmt.Errorf("controller must be 'operator' or 'daemon' (got %q)", *file.Controller)
		}
	}
	if k := file.Kubernetes; k != nil && cfg.ControllerLaunch != ControllerLaunchDaemon && k.controllerNamed {
		return errors.New("runtime.kubernetes.resources.controller sizes the pod of the controller the daemon launches, and controller: operator launches none: set controller: daemon or drop the key")
	}
	if k := file.Kubernetes; k != nil && cfg.ControllerLaunch != ControllerLaunchDaemon && k.Pod.ControllerServiceAccount != "" {
		return errors.New("runtime.kubernetes.pod.controller_service_account names the ServiceAccount of the pod of the controller the daemon launches, and controller: operator launches none: set controller: daemon or drop the key")
	}
	return nil
}

// controllerP0WithoutBroker is the warning of `controller_p0: true` beside a shared Dispatch token.
const controllerP0WithoutBroker = "setting controller_p0 changes nothing while dispatch_token_broker is not true: Dispatch lets the controller make work P0 only with a broker credential that proves the controller's session, and the daemon publishes that session only under dispatch_token_broker"

// resolveControllerP0 settles `controller_p0`, off unless the file sets it true. Beside a shared
// Dispatch token it is taken with a warning rather than refused, so a deployment can turn it on
// before it moves to dispatch_token_broker, and the two changes need not ship together.
func resolveControllerP0(file fileConfig, cfg *Config) {
	cfg.ControllerP0 = file.ControllerP0 != nil && *file.ControllerP0
	if cfg.ControllerP0 && !cfg.DispatchTokenBroker {
		cfg.Warnings = append(cfg.Warnings, controllerP0WithoutBroker)
	}
}

// checkProviderKeyFiles refuses a `provider_keys` entry naming a file (`file:/abs/path`) under
// runtime kubernetes: there a provider key is a key of the providers Secret, which every pod mounts,
// and a file on the daemon's own disk reaches no pod.
func checkProviderKeyFiles(file fileConfig) error {
	if file.Kubernetes == nil {
		return nil
	}
	for index, key := range file.ProviderKeys {
		if key.File != "" {
			// By the variable alone: the path can be the provider's key itself, pasted after `file:/`.
			field := "provider_keys." + key.Env
			if tokenShaped(key.Env) {
				field = fmt.Sprintf("provider_keys entry %d", index+1)
			}
			return fmt.Errorf("%s names a file, which only runtime tmux reads: under runtime kubernetes a provider key is a key of the providers Secret", field)
		}
	}
	return nil
}

// checkTmuxProviderKeyNames refuses, under runtime tmux, a `provider_keys` entry with a name
// runtime.PaneVariableRefusal refuses with no value, naming the variable and that function's
// reason. The shim exports a provider key into the agent's environment, where it acts as the pane
// variable of that name, so the tmux runtime refuses the same name at its construction, at boot
// (tmux's readProviderKeyNames, which also refuses names only the tmux runtime knows, such as one
// every pane carries); refusing it here lets `legion config check` see it. Under runtime
// kubernetes it refuses nothing: there sandbox.CheckPod holds each provider key to the variables a
// pod sets (podVariables).
func checkTmuxProviderKeyNames(file fileConfig) error {
	if file.Kubernetes != nil {
		return nil
	}
	for _, key := range file.ProviderKeys {
		if why := runtime.PaneVariableRefusal(key.Env, ""); why != "" {
			return fmt.Errorf("provider_keys names %s: %s", key.Env, why)
		}
	}
	return nil
}

// checkSlackChannels refuses a project's slack_channels unless the daemon launches the
// controller (`controller: daemon`) enrolled with the secrets broker
// (`runtime.kubernetes.agent_secrets`): the controller answers a mention with slack_post, whose
// bot token, LEGION_SLACK_BOT_TOKEN, is a shared agent secret the broker grants a session with a
// broker identity, which that enrollment gives the controller. Anywhere else the controller would
// hear mentions it could never answer. Projects are checked in key order, so the refusal names the
// same one every load.
func checkSlackChannels(cfg Config) error {
	if cfg.ControllerLaunch == ControllerLaunchDaemon && cfg.Runtime.Kubernetes != nil && cfg.Runtime.Kubernetes.AgentSecrets != nil {
		return nil
	}
	for _, key := range slices.Sorted(maps.Keys(cfg.Projects)) {
		if len(cfg.Projects[key].SlackChannels) > 0 {
			return fmt.Errorf("%s.slack_channels needs controller: daemon and runtime.kubernetes.agent_secrets: Slack replies need the daemon-launched controller enrolled with the secrets broker, which grants it the Slack bot token (LEGION_SLACK_BOT_TOKEN)", projectField(key, cfg.Projects[key]))
		}
	}
	return nil
}

// durationShown is d, a duration made from an operator's number, as a refusal prints it: its text
// where that holds no token's run (tokenShaped), and otherwise name, the key or the variable that
// set it. The text of a number of many digits or of a decimal of many places can hold one
// (36000000000 milliseconds is `10000h0m0s`, 15.123456789 minutes `15m7.40740734s`).
func durationShown(d time.Duration, name string) string {
	if text := d.String(); !tokenShaped(text) {
		return text
	}
	return name
}

// keyWithDuration is key and d, the duration the operator's number for it reads as, as a refusal
// names the two: `key (d)`, or key alone where d's text holds a token's run (durationShown).
func keyWithDuration(key string, d time.Duration) string {
	if text := d.String(); !tokenShaped(text) {
		return key + " (" + text + ")"
	}
	return key
}

// checkWorkerSilence refuses a `worker_silence_minutes` under the floor every deployment shares
// (minWorkerSilence, whose comment holds the wait the floor is reckoned from), in the
// register checkStallBackstops refuses a backstop bound in: the key, the value it read and the
// floor, since the operator's own number is the only one of the three in the file being read. The
// value is left out where its text holds a token's run (keyWithDuration).
// The default is above the floor, so a file that names the key nowhere is refused nothing, and a
// value exactly at the floor is taken.
func checkWorkerSilence(cfg Config) error {
	if cfg.WorkerSilence >= minWorkerSilence {
		return nil
	}
	return fmt.Errorf("%s is below the %s floor under it: a healthy phase worker that answers its reminder with a WAITING line is quiet for the 15m that reply buys before the reminder comes again (DEFAULT_STALL_LIMITS.waitingMs), so a shorter bound would send a second task for work the worker already holds, to a worker whose own reminder is about to start a turn",
		keyWithDuration("worker_silence_minutes", cfg.WorkerSilence), minWorkerSilence)
}

// checkWorkerBackground refuses a `worker_background_hours` at or under `worker_silence_minutes`.
// The floor is a relation rather than a number, so the refusal names both keys and both values
// (each value left out where its text holds a token's run, keyWithDuration): which of the two the
// operator must move is theirs to choose, and neither number means anything without the other.
//
// Under the silence bound the telling would be about a background job that has barely begun, and
// it would race the silence repair of the same worker: the one sweep reads both bounds over one
// claim (internal/daemon's tellSilentPhaseWorkers), so a worker whose session reports background
// work would be named to its architect in the same minute the repair would otherwise have left
// it alone for. Both defaults hold the relation (four hours against half an hour), so a file
// that names neither key is refused nothing.
func checkWorkerBackground(cfg Config) error {
	if cfg.WorkerBackground > cfg.WorkerSilence {
		return nil
	}
	return fmt.Errorf("%s is at or below %s: the bound on background work a worker reports must be above the bound on its silence, since a shorter one would name a job that has barely begun and would race the repair that sends the same worker its phase's task again",
		keyWithDuration("worker_background_hours", cfg.WorkerBackground), keyWithDuration("worker_silence_minutes", cfg.WorkerSilence))
}

// resolveStage2 settles the keys Stage 2 models. Each is read from the file alone: the shipped
// loader's environment twins (`LEGION_DAEMON_URL`, `ENVOY_NATS_URL`, `LEGION_WORKER_*_SECONDS`, …)
// are not read, because a daemon started from inside a Legion pane inherits that pane's values for
// exactly those names (resolveDaemonConfig's daemon_url rule in config.ts is the shipped loader
// working around it).
func resolveStage2(file fileConfig, configDir string, cfg *Config) error {
	cfg.DaemonURL = fmt.Sprintf("http://127.0.0.1:%d", cfg.Port)
	if file.DaemonURL != nil {
		normalized, err := baseURL(*file.DaemonURL, "daemon_url")
		if err != nil {
			return err
		}
		cfg.DaemonURL = normalized
	}

	if file.OmpInvocation != nil {
		cfg.OmpInvocation = *file.OmpInvocation
	}
	cfg.OmpLaunchPrefix = file.OmpLaunchPrefix
	cfg.ProviderKeys = file.ProviderKeys
	if file.Instructions != nil {
		cfg.InstructionsPath = underConfig(*file.Instructions, configDir)
		cfg.instructionsUnshaped = !pathShape(*file.Instructions)
	}
	if file.PlanGuidance != nil {
		cfg.PlanGuidancePath = underConfig(*file.PlanGuidance, configDir)
		cfg.planGuidanceUnshaped = !pathShape(*file.PlanGuidance)
	}

	switch {
	case file.WorkerStreamPort != nil:
		port := *file.WorkerStreamPort
		if port <= 0 {
			return errors.New("worker_stream_port must be a positive integer")
		}
		if port > 65535 {
			return errors.New("worker_stream_port must be at most 65535")
		}
		cfg.WorkerStreamPort = port
	case cfg.Port+1 > 65535:
		return fmt.Errorf("worker_stream_port defaults to port + 1 (%d), which is not a valid TCP port; set worker_stream_port", cfg.Port+1)
	default:
		cfg.WorkerStreamPort = cfg.Port + 1
	}
	if cfg.WorkerStreamPort == cfg.Port {
		return fmt.Errorf("worker_stream_port must differ from port (both %d)", cfg.Port)
	}

	// Every positive-integer key, each onto the field its own row names (keytable.go's
	// positiveKey): the number the file carries, or that row's default where it carries none.
	for _, row := range topLevelKeys {
		if row.Positive != nil {
			row.Positive.resolve(row.Name, file, cfg)
		}
	}
	// The registration deadline is one timer for the product, so each factor fitting is not
	// enough (resolveDaemonConfig in config.ts). The product is judged by dividing the bound
	// rather than by multiplying the two: the timeout carries the timer bound, but a count
	// carries none of its own, and `9223372036854775807` intervals multiplied by it wraps to a
	// negative number of seconds, which is at most anything. Dividing refuses exactly what
	// multiplying refuses wherever multiplying holds — for whole seconds of 1 or more,
	// seconds × intervals > bound is intervals > bound / seconds.
	seconds := int64(cfg.WorkerBootTimeout / time.Second)
	if int64(cfg.WorkerBootRegistrationDeadlineIntervals) > maxTimerSeconds/seconds {
		return fmt.Errorf("worker_boot_timeout_seconds * worker_boot_registration_deadline_intervals must be at most %d", maxTimerSeconds)
	}

	if file.OperatorTokenFile != nil {
		cfg.OperatorTokenFile = underConfig(*file.OperatorTokenFile, configDir)
	}
	if file.EnvoyURL != nil {
		if _, err := endpointURL(*file.EnvoyURL, "envoy_url"); err != nil {
			return err
		}
		cfg.EnvoyURL = *file.EnvoyURL
	}
	cfg.NatsURLs = file.NatsURLs
	if file.EnvoyTokenFile != nil {
		cfg.EnvoyTokenFile = underConfig(*file.EnvoyTokenFile, configDir)
	}
	if file.NatsNkeySeedFile != nil {
		cfg.NatsNkeySeedFile = underConfig(*file.NatsNkeySeedFile, configDir)
	}
	if file.NatsDaemonNkeySeedFile != nil {
		cfg.NatsDaemonNkeySeedFile = underConfig(*file.NatsDaemonNkeySeedFile, configDir)
	}
	if file.NatsDaemonServiceTokenFile != nil {
		cfg.NatsDaemonServiceTokenFile = underConfig(*file.NatsDaemonServiceTokenFile, configDir)
	}
	return nil
}
