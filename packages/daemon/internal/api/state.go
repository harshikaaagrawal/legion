// Package api serves the Go daemon's HTTP surface and owns the wire shape of its state.
//
// The shape here is designed from the LEGION-208 spec's Issue record, not ported from the
// TypeScript daemon's `packages/contracts/src/legion-daemon-api.ts` (which still carries the
// tossed worker queue and the Dispatch/GitHub mirror). Go is the source of truth for the wire:
// `packages/contracts/src/legion-api.ts` mirrors these types as zod objects, which strip a key
// they do not name on the answer side, and is held to them by the golden fixture in
// `packages/contracts/fixtures/daemon-api/`.
package api

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/capabilities"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/controller"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/stateevent"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/supervise"
)

// Unrecorded is what this route reads for an issue the workflow does not record, where an
// operator's claim exists and an issue does not (LEGION-272), and the phase a state event names for
// such an issue: stateevent.Unrecorded, the one source of the word for both wire shapes.
const Unrecorded = stateevent.Unrecorded

// State is the daemon's own facts, and nothing another system owns (spec: State and store).
type State struct {
	Daemon DaemonInfo `json:"daemon"`
	// Contract is the contract this body was built at and the contract the shaping served the
	// caller (ContractView): the two numbers the serving-down's own log line names (shaping.go's
	// stateFor). Absent from a body served to a caller below the contract that added it;
	// written on every other body, the operator's `legion state --json` among them, which is
	// served whole and says by this which contract it was built at.
	Contract            *ContractView        `json:"contract,omitempty"`
	Admission           Admission            `json:"admission"`
	Issues              map[string]Issue     `json:"issues"`
	PendingStatusWrites []PendingStatusWrite `json:"pendingStatusWrites"`
	// HeldOutboxRows is every due lifecycle outbox row held behind its issue's running lifecycle
	// row (record.Store.HeldRows), in the order the store lists them: next_at, then id. Never null;
	// empty while every due lifecycle row runs (contract 28).
	HeldOutboxRows []HeldOutboxRow `json:"heldOutboxRows"`
	// StrandedClaims is every claim nothing will wake (workflow.Stranded), by issue and then
	// role: the trees that will not move again until someone acts. Never null; empty while every
	// claim is running or waits on something that will wake it.
	StrandedClaims []StrandedClaim `json:"strandedClaims"`
	// WakesWaiting is every wake the daemon's pacing holds until its turn
	// (worker_wakes_per_minute), in claim order: the wave a restart, a re-admission or a
	// stale-plugin refresh raised, as far as it has not gone out. It is the two places a wake
	// waits read as one list — the launches and refresh relaunches the machines hold
	// (supervise.ClaimView.WakeWaiting) and the catch-ups waiting on their outbox rows
	// (WakesWaitingOf, PacedWakes). A launch held out of the pacing for its claim's failed
	// launches (`launch-held`) is no such wake and is not listed: it takes no turn, and only its
	// claim's view names it (ClaimView.Wake). Never null; empty while nothing waits, which is
	// every moment outside a wave. With `daemon.startedAt` and ClaimsToRefresh it is what says
	// whether a wave is still running.
	WakesWaiting []WakeWaiting `json:"wakesWaiting"`
	// ClaimsToRefresh is how many claims the stale-plugin lane still has to relaunch onto this
	// daemon's plugin: a claim with a recorded session, whose process holds a capability, whose
	// recorded plugin contract is not DaemonAPIVersion, that is in no pod update round, and whose
	// launch installs a plugin — the set the daemon's own pass walks
	// (daemon's refreshStalePlugins). Always a number, never null, and 0 when the lane has
	// nothing left, which is every moment outside a wave (contract 73).
	//
	// It is what `wakesWaiting` alone cannot say. The lane holds at most one minute of the
	// pacing at a time (supervise.RefreshGate), so the wakes waiting are what it has admitted,
	// never what it has left; a reader of the 2026-11-10 wave counted 395 live processes on the
	// old contract against about 600 of the lane's wakes and nothing in the body reconciled the
	// two (dispatch://INFRA-2712 R4).
	//
	// A daemon that can relaunch onto no plugin at all is in the count like any other: the
	// number stands at what that lane cannot act on, beside the Error line such a daemon writes
	// for each of those claims (supervise.NoPluginSourceMessage).
	ClaimsToRefresh int `json:"claimsToRefresh"`
	// Paused is the project's open pause while the project is paused (dispatch://INFRA-3759,
	// decision 25): who paused, since when and why, the claims whose stop it still waits on, and
	// every row it holds (PausedView, PauseStateTx). Absent while the project runs, and from a body
	// served a caller below pauseContract (shaping.go's withoutPause).
	Paused *PausedView `json:"paused,omitempty"`
	// LastPause is the project's newest ended pause while the project runs, with who ended it and
	// when; absent while the project is paused, before any pause has ended, and from a body served
	// a caller below pauseContract.
	LastPause *PauseView `json:"lastPause,omitempty"`
	// ControllerLocator is the project's controller, absent until a session registers as it: with
	// the capability `legion controller start` fetched, or, under `controller: daemon`, with the boot
	// token of the daemon's own controller launch.
	ControllerLocator *ControllerLocator `json:"controllerLocator,omitempty"`
	// AgentSecretsLogin is the daemon's own agent-secrets token login
	// (runtime.kubernetes.agent_secrets), absent when the deployment configures
	// no broker.
	AgentSecretsLogin *AgentSecretsLoginView `json:"agentSecretsLogin,omitempty"`
	// DispatchCredential is the daemon's own Dispatch credential under dispatch_token_broker and
	// the two counts a deployment reads before it removes dispatch_token_transition_file
	// (DispatchCredentialView), absent when the setting is off (contract 275).
	DispatchCredential *DispatchCredentialView `json:"dispatchCredential,omitempty"`
	// Capabilities is the deployment's capability report (capabilities.Deployment.Report), one row
	// per capability in the table's order: what the worker image was probed for, what the live
	// sessions' reports prove (present), fail (open) or have not reported yet (unchecked), what a
	// cited issue withholds, and what the deployment's own configuration closes, decides or leaves open
	// — each open deployment row with the legion.yaml line that records a decision. Never null; a
	// gap is reported here, never refused (contract 16).
	Capabilities []CapabilityState `json:"capabilities"`
	// Repositories is the repositories the project's live records name, each with what GitHub and
	// Dispatch answered of it and its cache, the ones of them Dispatch's webhook App is not known to
	// be installed on, and the caches of repositories no live record names (RepositoriesView). Never
	// null: a daemon with no workflow reports none.
	Repositories RepositoriesView `json:"repositories"`
	// Settings is the daemon's resolved legion.yaml with every credential, credential source and
	// credential file path left out, keyed as the file is (SettingsOf). Required, never null
	// inside: every collection in it is emitted non-nil (contract 35).
	Settings Settings `json:"settings"`
	// Consumers is the lag of the daemon's durable consumers (ConsumerLagView), read from
	// NATS at the request after the state's transaction commits, so no NATS read holds the
	// snapshot open. Never null: a daemon with no workflow has none (contract 43).
	Consumers []ConsumerLagView `json:"consumers"`
	// LowestPluginContract is the lowest plugin contract among the claims of the project whose
	// locator names a pod and that record one — the claims that hold a process, which are the
	// ones a plugin reads this daemon's answers from (api's lowestPluginContract). Absent where
	// no such claim exists, which is a project with nothing running.
	//
	// It is the number that says which shapes the serving-down must still cover, and the one to
	// read before the floor this daemon shapes an answer from (ServingFloor) is raised: no claim
	// holding a process reads below it. A claim that is suspended, failed or retired gave its
	// locator up with its process and lowers it by nothing, however old the plugin it last
	// recorded (contract 193).
	LowestPluginContract *int `json:"lowestPluginContract,omitempty"`
	// IntakeGiveUps is the intake's open give-ups: the messages it gave up on that no replay or
	// discard has closed, counted per consumer with the newest stream sequence among each
	// consumer's (the `throughSeq` a bulk replay or discard of them all names), and the newest of
	// them listed (IntakeGiveUpsView). Always written, its lists empty rather than null; a daemon
	// with no workflow has none, and a body served a caller below intakeGiveUpsContract carries no
	// such key (shaping.go's withoutIntakeGiveUps, contract 228).
	IntakeGiveUps IntakeGiveUpsView `json:"intakeGiveUps"`
	// wakesWaitingHidden is set on the copy the state route serves a caller whose plugin is older
	// than the contract that added WakesWaiting (api's withoutWakesWaiting, below shaping.go's
	// wakesWaitingContract): that reader knows no `wakesWaiting` and refuses the key as surely
	// when it is empty as when it names a wake, so MarshalJSON leaves the key off that one body
	// rather than writing it empty, as Admission.treesHidden does for `trees`.
	wakesWaitingHidden bool
	// claimsToRefreshHidden is the same for ClaimsToRefresh, set on the copy the route serves a
	// caller below shaping.go's claimsToRefreshContract (api's withoutClaimsToRefresh): the count
	// is written on every other body, 0 included, and a strict reader before that contract
	// refuses the key when it is zero as surely as when it names a number, so MarshalJSON
	// leaves it off that one body. The two flags compose on one body: a caller below
	// wakesWaitingContract is below this contract too, and is served neither key.
	claimsToRefreshHidden bool
	// intakeGiveUpsHidden is the same for IntakeGiveUps, set on the copy the route serves a caller
	// below shaping.go's intakeGiveUpsContract (api's withoutIntakeGiveUps).
	intakeGiveUpsHidden bool
}

// ClaimsToRefreshField is the name ClaimsToRefresh carries on the wire, read from here by the
// tests of its contract band, which look for the key rather than repeating the string: whether
// the key is on the wire at all is what the band is read by, since the reader below it refuses
// the key when it is 0 as surely as when it names a number (server's withoutClaimsToRefresh).
const ClaimsToRefreshField = "claimsToRefresh"

// ConsumerLagView is one durable consumer's lag as the state shows it (intake.ConsumerLag): its
// name; how many messages wait for it (Waiting); the stream time of the oldest and its age in whole
// seconds at the read, both null when nothing waits or when that message could not be read; when
// the daemon last handled one of its messages, null before the first; whether it is stalled,
// messages waiting and none handled for 60 seconds; and Unavailable, what NATS did not answer or
// refused, absent when every read answered.
type ConsumerLagView struct {
	Name             string     `json:"name"`
	Waiting          uint64     `json:"waiting"`
	OldestAt         *time.Time `json:"oldestAt"`
	OldestAgeSeconds *int64     `json:"oldestAgeSeconds"`
	LastHandledAt    *time.Time `json:"lastHandledAt"`
	Stalled          bool       `json:"stalled"`
	Unavailable      string     `json:"unavailable,omitempty"`
}

// ConsumerLagViewsOf is lags as the state shows them, consumer for consumer; no lags is an empty
// list.
func ConsumerLagViewsOf(lags []intake.ConsumerLag) []ConsumerLagView {
	views := make([]ConsumerLagView, len(lags))
	for i, lag := range lags {
		view := ConsumerLagView{Name: lag.Name, Waiting: lag.Waiting, Stalled: lag.Stalled, Unavailable: lag.Unavailable}
		if !lag.OldestAt.IsZero() {
			oldestAt, age := lag.OldestAt, int64(lag.OldestAge/time.Second)
			view.OldestAt, view.OldestAgeSeconds = &oldestAt, &age
		}
		if !lag.LastHandledAt.IsZero() {
			handledAt := lag.LastHandledAt
			view.LastHandledAt = &handledAt
		}
		views[i] = view
	}
	return views
}

// IntakeGiveUpsView is the intake's open give-ups as the state shows them (record.IntakeGiveUps):
// Consumers, each consumer with an open give-up, by name, with how many it has and the newest
// stream sequence among them; and Newest, the newest open give-ups, latest given up first, as many
// as the projection lists (projection's stateNewestGiveUps), so a reader of the state finds the id
// of a record to replay or discard and the consumer and sequence of a bulk one.
type IntakeGiveUpsView struct {
	Consumers []IntakeGiveUpCountView `json:"consumers"`
	Newest    []IntakeGiveUpView      `json:"newest"`
}

// IntakeGiveUpCountView is one consumer's open give-ups: how many, and the newest stream sequence
// among them, which a bulk replay or discard of all of them names as its `throughSeq`.
type IntakeGiveUpCountView struct {
	Name      string `json:"name"`
	Open      int    `json:"open"`
	NewestSeq uint64 `json:"newestSeq"`
}

// IntakeGiveUpView is one open give-up as the state lists it, without the message's headers and
// payload, which the record keeps whole: its record id, the consumer that delivered it, its
// subject as the store keeps text (storetext.Text: each NUL and each run of bytes that is no UTF-8
// shown as U+FFFD, where the record keeps the publisher's bytes), stream sequence and stored
// time, the fact's event id (null for a message that did not decode), how many deliveries
// JetStream made of it, when the intake gave it up and why (record.IntakeGiveUpReason), and the
// start of its last error, cut where the projection cuts it (projection's stateGiveUpErrorRunes).
type IntakeGiveUpView struct {
	ID         int64                     `json:"id"`
	Consumer   string                    `json:"consumer"`
	Subject    string                    `json:"subject"`
	StreamSeq  uint64                    `json:"streamSeq"`
	StoredAt   time.Time                 `json:"storedAt"`
	EventID    *string                   `json:"eventId"`
	Deliveries int                       `json:"deliveries"`
	GaveUpAt   time.Time                 `json:"gaveUpAt"`
	Reason     record.IntakeGiveUpReason `json:"reason"`
	LastError  string                    `json:"lastError"`
}

// MarshalJSON keeps `consumers` and `newest` arrays on the wire: a nil Go slice is `null`, which
// the plugin's reader refuses, and a daemon with no give-up open writes both empty.
func (v IntakeGiveUpsView) MarshalJSON() ([]byte, error) {
	type wire IntakeGiveUpsView
	out := wire(v)
	if out.Consumers == nil {
		out.Consumers = []IntakeGiveUpCountView{}
	}
	if out.Newest == nil {
		out.Newest = []IntakeGiveUpView{}
	}
	return json.Marshal(out)
}

// RepositoriesView is the repositories the daemon works in, as legion state reports them
// (INFRA-4401 A6): Live, one entry for each repository the project's live records name — the
// records of the state's own read, so the list and the issues beside it come from one snapshot —
// WithoutWebhookApp, each of those that Dispatch's webhook App is not known to be installed on,
// with why, and Caches, the repository caches of repositories no live record names, each kept until
// its RetainedUntil (contract 32). All three are never null on the wire, Live sorted by each
// repository's lowercased <owner>/<name>, WithoutWebhookApp in Live's order and Caches as the
// runtime lists them. A repository is served once GitHub answered that both role Apps are installed
// on it, whatever names it, so no entry is reported as a project's default or as refused for want
// of a listing in Dispatch.
//
// WithoutWebhookApp is the block's one report of Dispatch's webhook App, and no Live entry carries
// a copy of it. It keeps the shape contract 152 gave it for every caller: an operator's `legion
// state` states no contract and asks from no pod, so the route serves it this block whatever
// binary it is, and a `legion state` of 152 reads its webhook App lines from this list alone. A
// body without the key, as a daemon before contract 43 serves, decodes nil.
//
// narrowed is set on the copy the state route serves a caller below shaping.go's
// repositoriesLiveContract (api's withoutRepositoriesLive). A plugin from 152 to 189 reads the
// block with the schema of contract 152, which requires `owners`, `mapped`, `refused` and
// `withoutWebhookApp` beside `caches` and knows no `live`, and one below 152 with an earlier schema
// that requires them too, so it would refuse the whole state for the block this contract writes,
// which lacks the first three. A plugin from 193 on reads every key of the block as optional
// (main's #3659), and it is served the older block all the same. MarshalJSON writes that one body
// in the shape contract 152 gave the block, from these same entries (at152), rather than this
// block with keys taken out, since no part of it is a block that schema parses.
//
// appsHidden is set on the copy the route serves a caller below shaping.go's
// repositoryAppsContract (api's withoutRepositoryApps): the strict reader at 46 and 48 knows no
// `apps` on an entry of `mapped` or `refused` and refuses the whole body for it, so at152 leaves
// the key off every entry of that older block. Every such caller is below repositoriesLiveContract
// too, so the flag is read by at152 alone, and the block this contract writes carries `apps`
// wherever an entry holds it.
type RepositoriesView struct {
	Live              []LiveRepositoryView `json:"live"`
	WithoutWebhookApp []WebhookAppGapView  `json:"withoutWebhookApp"`
	Caches            []CacheView          `json:"caches"`
	narrowed          bool
	appsHidden        bool
}

// LiveRepositoryView is one repository a live record names: Repo, the name the records keep it
// under (GitHub's spelling, as the record holds it); ServedAs, the other name of its configured
// pair (`repository_renames`) where the rename rule serves it under that one, absent otherwise;
// and, from what GitHub last answered for the name it is served under, Apps, each role App's
// installation on it, absent until GitHub answered both reads; ReadError, why GitHub's last read
// did not name it — a refusal such as a 404, or a read that did not answer — absent once a read
// named it; and, under the Kubernetes runtime, Cache, its repository cache once the runtime has
// made one (absent before, and under tmux). What Dispatch answered of its webhook App is in the
// block's WithoutWebhookApp alone.
type LiveRepositoryView struct {
	Repo      string                `json:"repo"`
	ServedAs  string                `json:"servedAs,omitempty"`
	Apps      *AppInstallationsView `json:"apps,omitempty"`
	ReadError string                `json:"readError,omitempty"`
	Cache     *CacheView            `json:"cache,omitempty"`
}

// NotInstalled is the sentence naming each role App GitHub answered is not installed on the name r
// is served under (servedName), in the words the daemon refuses an admission with
// (appauth.NotInstalledOn): "the review App is not installed on acme/gadgets", or both Apps named
// in one sentence. It is "" while GitHub has not answered both reads, and where it answered both
// installed.
func (r LiveRepositoryView) NotInstalled() string {
	if r.Apps == nil {
		return ""
	}
	var missing []appauth.AppRole
	if !r.Apps.Implement {
		missing = append(missing, appauth.Implement)
	}
	if !r.Apps.Review {
		missing = append(missing, appauth.Review)
	}
	if len(missing) == 0 {
		return ""
	}
	return appauth.NotInstalledOn(missing, r.servedName())
}

// servedName is the name r is served under: ServedAs where the rename rule serves it under the
// other name of its configured pair, else Repo.
func (r LiveRepositoryView) servedName() string { return cmp.Or(r.ServedAs, r.Repo) }

// AppInstallationsView is each role App's installation on one repository, which is what decides
// whether a project can work there at all (INFRA-2543 R6): the implement App a worker pushes and
// opens pull requests with, and the review App a reviewer approves with. It is a field rather
// than a sentence a reader must parse out of a reason, because it is the answer an operator and a
// plugin both ask of a repository, and the daemon holds it for every repository it has read.
type AppInstallationsView struct {
	Implement bool `json:"implement"`
	Review    bool `json:"review"`
}

// CacheView is a repository cache as the Kubernetes runtime shows it: its repository and Sandbox;
// its state — starting, cloning, ready, failing with the kubelet's reason, or refused, naming the
// Service of its name that is not its own and why — and, while its pod is Ready behind its own
// Service, its address; from its last health read (the runtime's minute tick) the default
// branch's head, when it last fetched GitHub and the bytes it serves, or why its /healthz could not
// be read; and, for a repository no live record names any more, until when it is kept (contract
// 32).
type CacheView struct {
	Repo          string    `json:"repo"`
	Sandbox       string    `json:"sandbox"`
	State         string    `json:"state"`
	Reason        string    `json:"reason,omitempty"`
	Ready         bool      `json:"ready"`
	Address       string    `json:"address,omitempty"`
	Head          string    `json:"head,omitempty"`
	LastFetchAt   time.Time `json:"lastFetchAt,omitzero"`
	Bytes         int64     `json:"bytes,omitzero"`
	HealthError   string    `json:"healthError,omitempty"`
	RetainedUntil time.Time `json:"retainedUntil,omitzero"`
}

// MarshalJSON keeps the three lists arrays on the wire, and writes the block in contract 152's
// shape on the copy the route narrows for a caller below repositoriesLiveContract (narrowed,
// at152).
func (r RepositoriesView) MarshalJSON() ([]byte, error) {
	if r.narrowed {
		return json.Marshal(r.at152())
	}
	type wire RepositoriesView
	out := wire(r)
	if out.Live == nil {
		out.Live = []LiveRepositoryView{}
	}
	if out.WithoutWebhookApp == nil {
		out.WithoutWebhookApp = []WebhookAppGapView{}
	}
	if out.Caches == nil {
		out.Caches = []CacheView{}
	}
	return json.Marshal(out)
}

// repositoriesAt152 is the repositories block as contract 152 wrote it, which a plugin of that
// contract, or of one before it, requires whole: every list sorted and never null.
type repositoriesAt152 struct {
	Owners            []string                 `json:"owners"`
	Mapped            []servedRepositoryAt152  `json:"mapped"`
	Refused           []refusedRepositoryAt152 `json:"refused"`
	WithoutWebhookApp []WebhookAppGapView      `json:"withoutWebhookApp"`
	Caches            []CacheView              `json:"caches"`
}

// servedRepositoryAt152 is an entry of contract 152's `mapped`: a repository both role Apps are
// installed on, under the name it is served under, with `default`, which that contract's schema
// requires and which the daemon no longer knows, so it is false on every entry, and Apps, absent
// only on a block served a caller below repositoryAppsContract (at152).
type servedRepositoryAt152 struct {
	Repo    string                `json:"repo"`
	Default bool                  `json:"default"`
	Apps    *AppInstallationsView `json:"apps,omitempty"`
	Cache   *CacheView            `json:"cache,omitempty"`
}

// refusedRepositoryAt152 is an entry of contract 152's `refused`: a repository a role App is not
// known to be installed on, with why, and Apps where GitHub answered both reads.
type refusedRepositoryAt152 struct {
	Repo   string                `json:"repo"`
	Reason string                `json:"reason"`
	Apps   *AppInstallationsView `json:"apps,omitempty"`
}

// WebhookAppGapView is an entry of `withoutWebhookApp`, in the shape contract 152 gave it and this
// contract keeps: a live repository Dispatch's webhook App is not known to be installed on, under
// the name the records keep it under, with why (not installed, the check failed, or Dispatch does
// not answer the check). The daemon works it all the same.
type WebhookAppGapView struct {
	Repo   string `json:"repo"`
	Reason string `json:"reason"`
}

// notAnsweredAt152 is the reason contract 152's `refused` gives a repository GitHub has neither
// refused nor answered both role Apps' installation reads of yet.
const notAnsweredAt152 = "GitHub has not answered for it yet"

// at152 is r in contract 152's shape, written from r's entries alone: owners, the lowercased
// owner of the name each entry both role Apps are installed on is served under, once each and
// sorted; mapped, each of those entries under that name, with its Apps and its cache and a false
// `default`, sorted by that name; refused, each other entry under its own name, with its Apps
// where GitHub answered both reads and why — its ReadError, the Apps not installed on it
// (NotInstalled), or GitHub's answer not come yet; and withoutWebhookApp and caches, as r holds
// them. On a block whose appsHidden is set, no entry of mapped or refused carries `apps`.
func (r RepositoriesView) at152() repositoriesAt152 {
	block := repositoriesAt152{
		Owners: []string{}, Mapped: []servedRepositoryAt152{}, Refused: []refusedRepositoryAt152{},
		WithoutWebhookApp: r.WithoutWebhookApp, Caches: r.Caches,
	}
	if block.WithoutWebhookApp == nil {
		block.WithoutWebhookApp = []WebhookAppGapView{}
	}
	if block.Caches == nil {
		block.Caches = []CacheView{}
	}
	for _, repo := range r.Live {
		apps := repo.Apps
		if r.appsHidden {
			apps = nil
		}
		if repo.Apps != nil && repo.Apps.Implement && repo.Apps.Review {
			served := repo.servedName()
			owner, _, _ := strings.Cut(served, "/")
			block.Owners = append(block.Owners, strings.ToLower(owner))
			block.Mapped = append(block.Mapped, servedRepositoryAt152{Repo: served, Apps: apps, Cache: repo.Cache})
			continue
		}
		reason := cmp.Or(repo.ReadError, repo.NotInstalled(), notAnsweredAt152)
		block.Refused = append(block.Refused, refusedRepositoryAt152{Repo: repo.Repo, Reason: reason, Apps: apps})
	}
	slices.Sort(block.Owners)
	block.Owners = slices.Compact(block.Owners)
	slices.SortStableFunc(block.Mapped, func(a, b servedRepositoryAt152) int {
		return cmp.Compare(strings.ToLower(a.Repo), strings.ToLower(b.Repo))
	})
	return block
}

// CapabilityState is one row of that report. Status is "present", "unchecked", "withheld",
// "decided" or "open" (the probe's own table also prints "missing" and "reported", which never
// reach the state); Detail is the row's evidence whatever the status; Decision is the operator's
// reason on a decided row; ConfigLine is, on an open deployment row, the legion.yaml line that
// records a decision (`capabilities.decided.<name>: "<reason>"`); an open live row has none.
// Source is, on a deployment row, "configuration" (what legion.yaml alone decides), "boot" (what
// boot measured) or "caches" (what the repository caches' last health reads said of their room,
// served without the word to a caller whose stated contract, else its pod's lowest, is below
// cachesSourceContract: withoutUnadmittedCapabilitySources); absent on every other row.
type CapabilityState struct {
	Name       string `json:"name"`
	Status     string `json:"status"`
	Detail     string `json:"detail"`
	Decision   string `json:"decision,omitempty"`
	ConfigLine string `json:"configLine,omitempty"`
	Source     string `json:"source,omitempty"`
}

// CapabilityStatesOf is report as the state shows it, row for row.
func CapabilityStatesOf(report []capabilities.State) []CapabilityState {
	states := make([]CapabilityState, len(report))
	for i, row := range report {
		states[i] = CapabilityState{Name: string(row.Name), Status: row.Status, Detail: row.Detail, Decision: row.Decision, ConfigLine: row.ConfigLine, Source: string(row.Source)}
	}
	return states
}

// ControllerLocator is the record of the session registered as the project's controller: the
// runtime the daemon runs under, the session, and when it registered. External is true for both
// launches, a wire constant since contract 4: the operator's controller has no process the daemon
// can address, and the daemon's own (`controller: daemon`) is a claim whose process the operator
// routes and the claims list show, as any claim's. The operator's is alive while the Envoy listener
// names that session as the controller role's holder within the liveness window
// (`controller.Prober`).
type ControllerLocator struct {
	Runtime      string    `json:"runtime"`
	External     bool      `json:"external"`
	SessionID    string    `json:"sessionId"`
	RegisteredAt time.Time `json:"registeredAt"`
	// PluginContract is the contract the registered session's plugin declared, 0 when none
	// recorded, always emitted.
	PluginContract int `json:"pluginContract"`
}

// ControllerLocatorOf is record as the state shows it under the runtime runtimeName names: the
// registered session's external record, or nil while no session holds the current capability.
func ControllerLocatorOf(runtimeName string, record controller.Record) *ControllerLocator {
	if !record.Registered() {
		return nil
	}
	return &ControllerLocator{Runtime: runtimeName, External: true, SessionID: record.Session, RegisteredAt: record.RegisteredAt, PluginContract: record.PluginContract}
}

// AgentSecretsLoginView is the daemon's own agent-secrets token login's current status
// (cipher.Client.LoginStatus): State is one of "none" (no login has finished yet), "issued",
// or "failed" (the latest login won no credential). Never a key, a token, a launcher credential, or
// why a login failed — those live only in the daemon's process memory and its log.
type AgentSecretsLoginView struct {
	State string `json:"state"`
}

// DispatchCredentialView is the daemon's Dispatch credential under dispatch_token_broker, as the
// state shows it: Session, the session of the daemon's own project (`legion-daemon:<project>`,
// dispatch.DaemonSession), which the secrets broker grants a token of and every write of the
// daemon's names, on an issue of any project (dispatch.WritesAs); TransitionLaunches, the
// launches since the daemon's boot that carried the transition token of
// dispatch_token_transition_file, and LastTransitionLaunchAt, when the latest of them was sent,
// null before the first; and LiveLaunchesWithDispatchToken, the live launches whose start carried a
// Dispatch token, whichever daemon started them (sandbox.Runtime.DispatchTokens). A deployment
// removes dispatch_token_transition_file once the last is zero: a pod started before the setting
// holds the shared token while a generation started with it runs. Never a token.
type DispatchCredentialView struct {
	Session                       string     `json:"session"`
	TransitionLaunches            int        `json:"transitionLaunches"`
	LastTransitionLaunchAt        *time.Time `json:"lastTransitionLaunchAt"`
	LiveLaunchesWithDispatchToken int        `json:"liveLaunchesWithDispatchToken"`
}

// MarshalJSON keeps `issues` an object and `pendingStatusWrites`, `heldOutboxRows`,
// `strandedClaims`, `wakesWaiting`, `capabilities` and `consumers` arrays on the wire: a nil Go map
// or slice is `null`, which the plugin's reader refuses. The exceptions are the three keys a
// contract band hides from a caller below it, `wakesWaiting`, `claimsToRefresh` and
// `intakeGiveUps`: such a body carries no key of that name at all, and is marshaled through a
// value whose own field of that name shadows the embedded one. Admission.MarshalJSON hides `trees`
// and `held`, the two keys of its own block a downgrade hides, with `omitzero` on those fields
// instead. The optional keys need none of this: `controllerLocator`, `agentSecretsLogin`, `paused`
// and `lastPause` are pointers with `omitempty`, absent wherever the state holds none, which is
// how a band hides them too (withoutPause).
//
// One shadow type carries the three keys, and its fields are pointers. `omitempty` leaves out a
// nil pointer, and a pointer at a value writes that value whatever it holds: `[]` for the empty
// `wakesWaiting` every other body carries, `0` for the `claimsToRefresh` of a drained lane, two
// empty lists for the `intakeGiveUps` of an intake with none open. A `[]WakeWaiting` field could
// not write the empty array, since an empty slice is what `omitempty` drops, so the pointer is
// what lets one type serve every key — each field set when its key is not hidden and left nil
// when it is — rather than a struct per set of flags. The bands compose, so a caller below
// wakesWaitingContract (53) is below claimsToRefreshContract (73) and intakeGiveUpsContract (228)
// as well and is served none of the three.
//
// A body that hides none of them is marshaled through the embedded value alone. The shadow's own
// fields are declared after the embedded one, so encoding/json writes a key that comes from them
// after every other key of the body, and the fixtures under `packages/contracts/fixtures/daemon-api`
// pin bodies that hide nothing: marshaling those through the shadow would move those keys to the
// end of each pinned body.
func (s State) MarshalJSON() ([]byte, error) {
	type wire State
	out := wire(s)
	if out.Issues == nil {
		out.Issues = map[string]Issue{}
	}
	if out.PendingStatusWrites == nil {
		out.PendingStatusWrites = []PendingStatusWrite{}
	}
	if out.HeldOutboxRows == nil {
		out.HeldOutboxRows = []HeldOutboxRow{}
	}
	if out.StrandedClaims == nil {
		out.StrandedClaims = []StrandedClaim{}
	}
	if out.Capabilities == nil {
		out.Capabilities = []CapabilityState{}
	}
	if out.Consumers == nil {
		out.Consumers = []ConsumerLagView{}
	}
	if out.WakesWaiting == nil {
		out.WakesWaiting = []WakeWaiting{}
	}
	if !s.wakesWaitingHidden && !s.claimsToRefreshHidden && !s.intakeGiveUpsHidden {
		return json.Marshal(out)
	}
	shadow := struct {
		wire
		WakesWaiting    *[]WakeWaiting     `json:"wakesWaiting,omitempty"`
		ClaimsToRefresh *int               `json:"claimsToRefresh,omitempty"`
		IntakeGiveUps   *IntakeGiveUpsView `json:"intakeGiveUps,omitempty"`
	}{wire: out}
	if !s.wakesWaitingHidden {
		shadow.WakesWaiting = &shadow.wire.WakesWaiting
	}
	if !s.claimsToRefreshHidden {
		shadow.ClaimsToRefresh = &shadow.wire.ClaimsToRefresh
	}
	if !s.intakeGiveUpsHidden {
		shadow.IntakeGiveUps = &shadow.wire.IntakeGiveUps
	}
	return json.Marshal(shadow)
}

// DaemonInfo is the running daemon itself: which project it coordinates, the schema its store is
// migrated to, its boot history, and the state event its snapshot reflects.
type DaemonInfo struct {
	Project       string    `json:"project"`
	SchemaVersion int       `json:"schemaVersion"`
	Boots         int       `json:"boots"`
	FirstBootAt   time.Time `json:"firstBootAt"`
	StartedAt     time.Time `json:"startedAt"`
	// StateSeq is the sequence of the newest state event the project's daemon committed
	// (record.Store.StatePublication, state_publication.last_seq), read in the same
	// repeatable-read snapshot as the rest of the body: every state event at or below it is in
	// this body and every event above it is not, so a reader of the state events starts after this
	// body at StateSeq + 1, with nothing lost and nothing applied twice. The route's source sets it
	// on every body, 0 while the project has no state row; it is a pointer so that the one body
	// without it is the one stateSeqContract's narrowing serves a caller below that entry's number
	// (withoutStateSeq), not a 0 a reader would take for a sequence.
	StateSeq *int64 `json:"stateSeq,omitempty"`
	// StateID is the id of the store the state events are counted in (state_publication.store_id),
	// read in the same read as StateSeq: the commit trigger makes it at the project's first state
	// row and nothing changes it after, and every state message carries it, so a reader that took
	// this body as its starting point applies only messages whose `stateId` is this one. It is
	// empty, and left off the wire, while the project has no state row, and stateSeqContract's
	// narrowing leaves it off with StateSeq.
	StateID string `json:"stateId,omitempty"`
	// StateRun is the id of the daemon run that serves this body, minted once at the process's
	// start, which is the `run` every state message that run publishes carries. A reader that took
	// this body as its starting point takes it as the run of that starting point: a boot event of
	// this run at or below StateSeq is one the body already holds, not a daemon whose sequence went
	// back. Only a daemon whose state events are on (one with a workflow) serves it; it is empty,
	// and left off the wire, from any other, and stateSeqContract's narrowing leaves it off with
	// StateSeq.
	StateRun string `json:"stateRun,omitempty"`
}

// ContractView is the mark of the serving-down: the contract this body was built at and the
// contract it was shaped to (`contract`, contract 75). Daemon is DaemonAPIVersion, what this
// binary declares and serves; Caller is the contract the answer was shaped to. From contract 193
// on, Caller is written for every caller. A caller served this daemon's own shape — the
// operator's `legion state --json`, a tmux pane, a pod whose claims record no contract, a
// caller that states this contract or a higher one — is told DaemonAPIVersion, which is the
// contract whose shape it gets. Before 193 the daemon left Caller off for such a caller. Now the
// key is in the record of the daemon's own contract (contract-shapes.json), so that record does
// not change when a later contract lands above it and serves such a caller a body below the
// daemon's own, which carries the key. The two stand beside the daemon's own block rather than
// inside it, because the second number is the caller's and no fact of the daemon.
//
// The mark rides under the contract that decided the record (shaping.go's recordFieldsContract),
// so a caller below that contract is served no `contract` key at all (withoutContractMark): a
// key added to a body served down is exactly what the serving-down exists to prevent, since the
// plugin that body is shaped for reads the state with a strict schema and would refuse the whole
// of it for one key it does not name. Such a caller is told nothing of it here; the daemon's own
// log says it, one line per band (shaping.go's stateNarrowings).
type ContractView struct {
	Daemon int `json:"daemon"`
	Caller int `json:"caller"`
}

// Admission is the issue cap and the issues under it, in Dispatch rank order. Concurrency is
// capped on issues, never on workers, so there is no worker queue here.
type Admission struct {
	Cap int `json:"cap"`
	// P0Holders is how many of the issues holding a slot admission treats as P0 (record.HoldersOf,
	// record.Issue.StartsNow): Dispatch resolves them to P0 (own or inherited), or with an older
	// Dispatch release that sends no `resolved_priority` their own priority is P0. They start and
	// hold their slot outside the cap, so the cap counts the other holders of `active` alone (R10
	// of dispatch://INFRA-3199). Every body at p0BoundContract carries it, 0 included; a body
	// served a caller below that contract leaves it out (shaping.go's withoutP0Start).
	P0Holders *int `json:"p0Holders,omitempty"`
	// P0Bound is the P0 bound in force, legion.yaml's and the live value that stands, with who set
	// it and when (P0BoundView, P0BoundStateTx). Every body the daemon's state route serves at
	// p0BoundContract carries it; a body served a caller below that contract leaves it out.
	P0Bound *P0BoundView `json:"p0Bound,omitempty"`
	// Active is every issue holding an admission slot, a child as much as a root. The cap counts
	// the issues the daemon has started rather than the trees (dispatch://INFRA-980), so one tree
	// with three slot holders has three entries here. A slot holder can be at work, held or
	// waiting on a person. In accepting, retro and merging an issue keeps a slot only with a live
	// approval binding (record.SlotRule.KeepsSlotAt). An issue at work in those phases without
	// that binding is in neither `active` nor `waiting`. Neither is an issue in verifying, whose
	// merge out of merging ended its binding and which keeps no slot, nor one that is done or out
	// of the workflow.
	// A step after accepting that requires a slot waits for one if the issue does not already hold
	// one.
	// An issue released to wait on another issue holds no slot while it waits
	// (record.Issue.ReleasedForWaitAt, admit.releaseSlotsForWaits). It stands in `waiting` and
	// `blocked`, unlike a parked issue, which stands in none of the three lists. Not every wait
	// releases a slot. In particular, under the daemon's rule a wait in accepting, retro or
	// merging gives no slot back (blockers.waitsOf).
	Active []string `json:"active"`
	// Waiting is the admission line. Dispatch's decision orders the bands and the new starts
	// in each band. Within a band, returned work comes first, oldest first. Without a current
	// decision the list shows the waiting members but gives no admission order. It includes roots
	// and children, for the same reason `active` does. An owed start in it holds no row
	// and waits for one, as does an issue released for what it waits
	// on; an issue in it that holds a row already (the kinds record.LineEntry.Holds names)
	// stands in both lists until the pass that promotes it, which takes no second row.
	Waiting []string `json:"waiting"`
	// Trees is the root of every live tree the daemon judges (record.TreeLive), sorted by key: a
	// tree whose lifecycle stands open under the workflow and does not linger, one whose root
	// waits in the line, and one whose root waits on a person. A slot is no longer one per tree,
	// so a live tree can hold no slot at all — a root still waiting in the line for its tree to
	// be opened holds none, and neither does a child of it — and `active` alone no longer tells
	// a reader such as the controller which trees run. Never null; empty when no tree is live.
	Trees []string `json:"trees,omitzero"`
	// Blocked is every issue Legion waits on a Dispatch issue nobody has finished for
	// (INFRA-225), by issue key: a waiting root admission skips, a child the workflow holds at
	// `admitted`, and an issue the daemon has started that gave its slot back for the wait,
	// together in one list, each with what it still waits on. A blocked issue the line carries
	// is in Waiting too. Never null; empty when nothing waits on a link.
	Blocked []BlockedIssue `json:"blocked"`
	// Held is every issue the daemon's record holds in the workflow that stands in neither
	// `active` nor `waiting`: the work the daemon runs nothing of and queues nowhere, each row
	// carrying the one word for why (record.HeldReason) and the issues that hold it, sorted by
	// issue key. It is the other half of the three lists above — a reader that has `active`,
	// `waiting` and this one has every issue of the workflow and what each is doing — so the
	// list names no issue `active` or `waiting` names. `heldBy` is absent where no issue holds
	// the one that waits: a root whose Legion label is off, a task that was stopped
	// (`task_stopped`), an issue none of the other words is true of, or an issue in accepting, retro or merging
	// under `at_work`, which no other issue holds (record.HeldAtWork says which issues read it).
	// Never null; empty when every issue of the workflow runs or waits in the line.
	Held []HeldIssue `json:"held,omitzero"`
	// Rank is the last decision read from Dispatch and why it cannot be used, if it cannot.
	Rank *AdmissionRankView `json:"rank,omitempty"`
	// Slots is what the slots in use are spent on (SlotsReading): the holders counted by what
	// each is doing (record.HolderState), the two readings of started work that waits without a
	// slot, the holders that rank below the first issue that waits for one, and the sentence
	// `legion state` prints for it as the first line after its admission count. The controller's
	// tick notice carries the same reading (record.Notice.Slots). Absent where the daemon read
	// none.
	Slots *SlotsReading `json:"slots,omitempty"`
	// treesHidden is set on the copy the state route serves a caller whose plugin is older than
	// the contract that added Trees (api's withoutTrees, below shaping.go's treeContract): that
	// reader knows no `trees` and refuses the key as surely when it is empty as when it names a
	// tree, so MarshalJSON leaves the key off that one body rather than writing it empty.
	treesHidden bool
	// heldHidden is the same for Held: it is set on the copy served a caller whose plugin is
	// older than the contract that added the list (api's withoutHeld, below shaping.go's
	// heldContract), whose reader refuses `held` emptied as surely as filled, so MarshalJSON
	// leaves that key off too.
	heldHidden bool
}

// AdmissionRankView is the same rank object the admission pass publishes.
type AdmissionRankView = record.AdmissionRank

// BlockedIssue is one issue of Blocked and the issues it waits on that are not done. It is
// record.BlockedIssue: the state's `blocked` and a tick controller notice's are the same list
// read two ways, and the row is declared once, under both.
type BlockedIssue = record.BlockedIssue

// HeldIssue is one issue of Held: the issue, the one word for why nothing of it runs, and the
// issues that hold it where there are any. It is record.HeldIssue, as BlockedIssue is
// record.BlockedIssue: the state's `admission.held` and the controller tick's notice are the
// same list read two ways, and the row is declared once, under both.
type HeldIssue = record.HeldIssue

// SlotsReading is the state's reading of the slots in use. It is record.SlotsReading, as
// BlockedIssue is record.BlockedIssue: the state's `admission.slots` and a tick controller
// notice's `slots` are one reading read two ways, and it is declared once, under both.
type SlotsReading = record.SlotsReading

// MarshalJSON keeps `active`, `waiting`, `trees`, `blocked` and `held` arrays on the wire, empty
// rather than `null` — except on an admission whose trees are hidden, which carries no `trees`
// key at all, and one whose held list is hidden, which carries no `held`. Those two keys are
// tagged `omitzero`, so a nil slice writes no key and an empty one writes `[]`: a hidden list
// is left nil here and every other list is filled, which is the whole of the rule. The keys
// keep their place in the object, because they are written from the fields they are declared
// on and from nowhere else.
//
// A caller below treeContract is below heldContract too and is served both strips at once; a
// caller served the held strip alone is the reader of a contract between the two. Every golden
// body of this repository is compared byte for byte, so a key written anywhere but on its own
// field would rewrite them all.
func (a Admission) MarshalJSON() ([]byte, error) {
	type wire Admission
	out := wire(a)
	if out.Active == nil {
		out.Active = []string{}
	}
	if out.Waiting == nil {
		out.Waiting = []string{}
	}
	if out.Blocked == nil {
		out.Blocked = []BlockedIssue{}
	}
	if a.treesHidden {
		out.Trees = nil
	} else if out.Trees == nil {
		out.Trees = []string{}
	}
	if a.heldHidden {
		out.Held = nil
	} else if out.Held == nil {
		out.Held = []HeldIssue{}
	}
	return json.Marshal(out)
}

// AdmissionOf serves the block blockers.AdmissionOf builds, field for field, including rank.
// The state route adds `p0Bound` from its own read (P0BoundStateTx). The event does not carry it.
func AdmissionOf(block record.AdmissionBlock) Admission {
	p0Holders := block.P0Holders
	return Admission{Cap: block.Cap, P0Holders: &p0Holders, Active: block.Active, Waiting: block.Waiting,
		Trees: block.Trees, Blocked: block.Blocked, Held: block.Held, Rank: &block.Rank}
}

type Issue struct {
	Key        string      `json:"key"`
	Generation uint64      `json:"generation"`
	Phase      phase.Phase `json:"phase"`
	// StepRole is the role that works the issue's running step where the issue stands at step or
	// its hold took it out of step (record.Issue.ObservedStepRole): a role of the deployment, which no
	// phase names, so the phase alone does not say who works the issue. Absent at every other
	// phase, whose role the phase names (phase.RoleFor).
	StepRole string `json:"stepRole,omitempty"`
	// Status is the status the daemon means the issue to have and writes to Dispatch
	// (record.Issue.Status). It is not the status Dispatch shows: that is
	// record.Issue.DispatchStatus, which this state does not carry. The two differ while a status
	// write is queued, and go on differing where one was lost until the status repair puts it
	// back, so a reader who wants the status Dispatch shows must read Dispatch.
	Status string `json:"status"`
	// Tree is the key of the root of the issue's tree, which equals Key on a root. Since a child
	// holds a slot of its own, neither `admission.active` nor `admission.waiting` says any more
	// which tree an issue belongs to, and a reader needs it to tell a child from a root and to
	// find the members of a tree that lingers. Absent on an issue the workflow does not record
	// (an operator's claim, Unrecorded), which stands in no tree.
	Tree string `json:"tree,omitempty"`
	// Rank is the issue's Dispatch board rank (record.Issue.Rank) and RootRank its tree root's.
	// Absent where the record holds no rank, and on an issue the workflow does not record.
	Rank     string `json:"rank,omitempty"`
	RootRank string `json:"rootRank,omitempty"`
	// TreeRuns is whether the tree this root roots is running under the workflow, as the daemon's
	// own rule answers it (record.TreeRuns): its lifecycle stands open under the workflow, the
	// root does not linger, and the root does not wait in the line for that tree to be opened
	// (record.QueuedRoot). It is on every root the record holds of this daemon's project and on
	// no other issue, since no other field of the record decides it in every case: a root a
	// re-admission left at todo waiting for a slot runs nothing whatever its architect's claim
	// reads, and a root a person answered runs while it waits in the line for its resume
	// (dispatch://INFRA-3320, R4). A pointer, so a tree that does not run writes `false`. It is
	// absent from the body the route serves a caller below gateBasisContract (api's stateFor,
	// withoutGateBasis).
	TreeRuns *bool `json:"treeRuns,omitempty"`
	// Repo is the repository (owner/name) the issue targets and DefaultBranch that repository's
	// default branch, both taken when the daemon first recorded the issue and kept after, except
	// that a correction of the issue's repository moves both (RepoBefore below) and the daemon's
	// one-time rename pass writes a `repository_renames` pair's `to` over Repo.
	// Both are absent on an issue the workflow does not record (an operator's claim, Unrecorded).
	Repo          string `json:"repo,omitempty"`
	DefaultBranch string `json:"defaultBranch,omitempty"`
	// RepoBefore is the repository the record held before the newest correction of the issue's
	// repository (record.Issue.RepoCorrection's Before), absent for an issue no correction has
	// reached. The issue's branch and its pull request are on it, and Repo is the repository the
	// issue works now.
	RepoBefore string `json:"repoBefore,omitempty"`
	// RepoCorrectedAt is the moment the daemon applied that correction
	// (record.Issue.RepoCorrection's At), absent with RepoBefore: the two are one value of the
	// record, and a reader takes work saved before it as work of the repository the issue left.
	RepoCorrectedAt *time.Time `json:"repoCorrectedAt,omitempty"`
	// RepoChangePending is a repository Dispatch has named that the daemon has not applied to the
	// record (record.Issue.RepoChange's Pending), absent while nothing waits: Repo still names the
	// repository the issue works until the daemon applies it.
	RepoChangePending string `json:"repoChangePending,omitempty"`
	// RepoChangeReason is why the daemon has not applied that change yet
	// (record.Issue.RepoChange's Reason), absent with RepoChangePending. It is what tells a reader
	// of a record that still names the old repository why it does.
	RepoChangeReason string `json:"repoChangeReason,omitempty"`
	// HoldReason is why a held issue is held, when its hold has one: `escalated` once its architect
	// sent it to the controller (record.HoldEscalated), `task-stopped` once its owner stopped the task
	// it ran (record.HoldTaskStopped), and `children` while a parent whose task's last step is not
	// the owner's acceptance waits, before its retro, for the issues beneath it, the roots that rest
	// on its approval or its open Dispatch children (record.HoldForChildren). A hold of either of
	// the last two is no architect's to retry or escalate: a later version of the plan
	// starts a stopped task again, and a parent's retro starts once none of those holds it. A
	// caller below OwnerPlanContract is served no reason for those two (withoutUnadmittedHoldReason).
	// Absent otherwise, and absent while the issue's tree lingers or is closed: the record keeps the
	// reason, and the view shows it again once the tree is re-admitted.
	HoldReason string `json:"holdReason,omitempty"`
	// HeldFrom is the phase the hold took the issue out of (record.Hold.From), and absent for an
	// issue that is not held. Unlike HoldReason it is shown whatever the issue's tree is doing:
	// the reason is a decision someone must act on, which a lingering tree has none of, while the
	// phase is a fact of the record that costs one word, so a reader of this body is held to the
	// simple rule that every issue at `phase: held` names the phase that stopped.
	HeldFrom string `json:"heldFrom,omitempty"`
	// LingerUntil is when the linger of a tree whose work finished runs out
	// (record.Issue.LingerUntil), and is absent for every issue that is not a lingering root:
	// only a root carries a linger, and re-admission clears it. It is what keeps HoldReason's
	// own suppression honest — a held issue of a lingering tree is served no reason, so without
	// this key an absent reason reads either as a hold nobody has given a reason or as a tree
	// that lingers, and a reader of the two cannot tell which. The controller's texts turn on
	// that difference.
	LingerUntil *time.Time `json:"lingerUntil,omitempty"`
	// Ancestry is the keys of a labelled root's Dispatch parent chain, from its parent upward
	// (record.Issue.Ancestry), and is absent for every issue the record holds none for — a root
	// that ran as a tree of its own, and every member of a tree. It is what a root held under an
	// unreleased child of a live tree is held by: that root waits for no slot while any live root
	// stands on its chain, and until now the chain reached no surface at all, so the wait had no
	// reading on this wire.
	Ancestry  []string   `json:"ancestry,omitempty"`
	Architect *ClaimView `json:"architect,omitempty"`
	// Priority is the issue's own Dispatch priority (record.Issue.Priority): its number, 0 for P0
	// to 3 for P3, or null for an issue with none. It is the issue's own and never an inherited
	// priority: Dispatch's resolved priority is in ResolvedPriority, and the priority that placed
	// a member of the line is in WaitingLine.Priority. It is set on every issue the workflow
	// records, and absent on an issue it does not record (an operator's claim, Unrecorded) and
	// from every issue of the body served a caller below priorityContract (shaping.go's
	// withoutPriority).
	Priority *PriorityView `json:"priority,omitempty"`
	// ResolvedPriority is the priority Dispatch resolves the issue to (record.Issue.Resolved, J1 of
	// dispatch://INFRA-5793), the one admission reads: its number, 0 for P0 to 3 for P3, or null
	// for none. It is absent where Dispatch sent no `resolved_priority`, as a release before
	// INFRA-5793 sends none, and then admission reads the issue's own priority alone. PriorityFrom
	// is the key of the issue it comes from (`priority_from`), absent where it is the issue's own or
	// none. A body served a caller below the P0 start's entry (p0BoundContract) carries neither
	// (withoutResolvedPriority).
	ResolvedPriority *PriorityView `json:"resolvedPriority,omitempty"`
	PriorityFrom     string        `json:"priorityFrom,omitempty"`
	// Workers is keyed by the role that holds the claim; the vocabulary of a claim belongs to
	// `internal/claim`, which the runtime, the worker stream, and the supervisor all speak
	// without importing this package.
	Workers     map[claim.Role]PhaseView `json:"workers"`
	PullRequest *PullRequestView         `json:"pullRequest,omitempty"`
	DesignGate  *GateView                `json:"designGate,omitempty"`
	// GatedSteps is the tree's design gate as this issue stands in it: one entry for each step
	// the tree is gated on (record.TreeSteps), in the order the deployment gates them with a
	// criteria row the root's architect registered beside a deployment that gates spec and not
	// criteria after them (contract 55). It is absent, as the gate itself is, for an issue that
	// is not its tree's root, for a deployment that gates no step and for an issue the workflow
	// does not record, so the wire never carries an empty list. DesignGate is unchanged beside it:
	// it is the spec step's row, which every reader that asks one question of one gate still takes.
	// A caller below gateBasisContract is served no GatedSteps on an issue any step of which reads
	// `open_on_basis` or `pending_on_basis`, since no word such a caller knows is true of that step
	// (api's shapeIssue: the band withoutGateBasis and the value strip
	// withoutUnadmittedStepStatuses).
	GatedSteps []GatedStepView `json:"gatedSteps,omitempty"`
	Slot       *SlotView       `json:"slot,omitempty"`
	// WaitingLine is where this issue stands in `admission.waiting` (contract 58). It is present
	// only for an issue that list names, a slot holder whose work came back among them, and
	// absent for every other issue.
	WaitingLine *WaitingLineView `json:"waitingLine,omitempty"`
	// Why is the one rendered answer for an issue that is not working now (WhyView). It sits
	// here beside `waitingLine` and never inside it, because an issue whose claim has stopped
	// can stand in the line or outside it — such a member carries this key and its
	// `waitingLine` both, and reads `claim_stopped`, the state that wins where both hold
	// (projection's whyStates) — and it is the same answer for every issue that carries one.
	// The projection decides each issue's state and renders its sentence; an issue that is
	// working, and one the record does not hold in the workflow, carries no such key.
	Why *WhyView `json:"why,omitempty"`
	// WaitingOn is present only while the root is in awaiting_person: what it waits on from a
	// person, when the wait began and, once a person answered, when and by what act.
	WaitingOn *WaitingOnView `json:"waitingOn,omitempty"`
	// Check is the newest open production check, absent when no check is open.
	Check *CheckView `json:"check,omitempty"`
	// ProductionChecks lists all open checks, oldest first.
	ProductionChecks []CheckView `json:"productionChecks,omitempty"`
	// MergeWait is what the issue's review round waits on from GitHub, present only while it
	// waits on GitHub's merge state for the pull request's head and absent for every other
	// round (MergeWaitView).
	MergeWait *MergeWaitView `json:"mergeWait,omitempty"`
	// MemoryGroup is the memory group of the issue's tree, read off the assignment of the
	// experiment named `memory`, whichever spelling declared it (config.Project.ExperimentsDeclared),
	// and only where that row records a draw: `memory` for a tree whose roles run with the
	// project's memory overlays and instructions, and `none` for one that runs without them —
	// the control arm `none` as much as the empty arm an experiment at mode off draws, which the
	// memory draw before contract 141 wrote as the word `none`. MemoryDrawMode is the mode in
	// force at that draw (config.ExperimentMode's words) and MemoryDrawnAt the instant of it.
	// All three are absent together for an issue no `memory` answer applies to — a tree first
	// opened before the setting existed, or one the draw never reached — and for one whose only
	// `memory` answer records no draw, which is a hand-over settling a unit at no arm: that tree
	// answered none of the three before contract 141 and answers none of them now, so a reader
	// counting the trees a group reached counts the same trees it did. The draw is made once, for
	// the unit, and every issue of a tree shows its tree's: an issue's memory group is its tree's
	// (contract 49). They are the one experiment's answer spelled out for the readers that knew
	// it before any experiment was declared; Assignments below carries that row, and the settled
	// row these three leave out.
	MemoryGroup    string     `json:"memoryGroup,omitempty"`
	MemoryDrawMode string     `json:"memoryDrawMode,omitempty"`
	MemoryDrawnAt  *time.Time `json:"memoryDrawnAt,omitempty"`
	// PhaseEntry is the number of the phase entry the role of the issue's current phase stands on
	// (record.PhaseRow.Entry, the role phase.RoleFor names for that phase, and at step the role
	// of the running step, StepRole), and GivenEntry the
	// entry of the last task that role's claim was queued (supervise.Claim.GivenEntry). The daemon
	// sends the entry's own work to a role whose given number is below the entry its row names, on
	// every admission pass and on a sweep of its own each minute (workflow.OwedEntry, admit's
	// resumeSlottedWorkers), so a reader tells a role holding the work its row names from one the
	// daemon has still to reach.
	//
	// A root carries them as a child does: phase.RoleFor answers the architect for admitted, the
	// phase a root's own architect works, so the two numbers there are the architect's as they
	// are the implementer's in implementing. Both are absent together for a phase no role works —
	// awaiting_person, awaiting_children, done and held — where no row is read and a difference
	// written for one would never close. GivenEntry alone is absent where it is 0, which is a role
	// the daemon holds no claim row of — the start is what creates the claim — and one whose claim
	// has been queued no task carrying an entry; PhaseEntry alone is absent where it is 0, a role no
	// transition has raised an entry for. They are keys of the issue and not of PhaseView because
	// a phases row exists for a role whose claim row does not, where PhaseView.Claim is a
	// required value no reader parses empty.
	PhaseEntry int64 `json:"phaseEntry,omitempty"`
	GivenEntry int64 `json:"givenEntry,omitempty"`
	// EntryQueuedAt is when a task of an entry was first queued to a claim, and EntryConfirmedAt
	// is when a turn of that claim's worker first confirmed one (the turn the task's prompt
	// started). They are the two halves of the handshake between the daemon and the role it hands
	// work to, beside the two numbers above, which say which work it is: a reader sees that the
	// entry's task was queued and whether a worker took it.
	//
	// Both are read from the claim's own record of the handshake of the last entry it was queued
	// a task of (supervise.Claim.Handshake), which outlasts the task: the delivery is retired when
	// the turn that confirmed it ends, and the two times stay. A tree's own root carries its
	// architect's handshake whatever phase it stands in — admitted, awaiting_person, accepting,
	// and each phase a phase role works, where the two numbers above are that role's and the two
	// times are still the architect's. Any other issue carries the handshake of the claim of the
	// role of its current phase, and none in a phase no role works. Both are absent where no entry
	// was queued to that claim in the issue's current generation: a role the daemon holds no claim
	// row of, a re-admitted root whose new architect entry is not queued yet, and one of the
	// release before this one, whose migration gives the claim the two numbers and no handshake.
	// EntryConfirmedAt alone is absent while no turn of its worker has confirmed a task of the
	// entry, which is the root whose architect took nothing.
	EntryQueuedAt    *time.Time `json:"entryQueuedAt,omitempty"`
	EntryConfirmedAt *time.Time `json:"entryConfirmedAt,omitempty"`
	// ArchitectStalls is, for a tree's own root, every arm of the daemon's architect-stalled
	// reading that holds for that root's architect at this read, in the order the controller is
	// told them: `took-nothing`, `claim-unreachable` and `slow-before-gate`
	// (record.ArchitectStallArm). It is the reading the admission pass wakes the controller from
	// (admit.Admission.ArchitectStallArms, the same reads and the same three predicates), made in
	// this state's own snapshot, and it carries an arm whether or not the controller was told of
	// it: the daemon tells each arm once per run and only while a controller is registered. It is
	// absent for a root no arm holds for and for every issue that is not a tree's root.
	// `legion state`'s plain line prints it and reads no arm of its own. It arrived with the two
	// times above (contract 146), and a caller below that contract is served the issues without
	// all three (shapeIssue, withoutEntryTimes).
	ArchitectStalls []record.ArchitectStallArm `json:"architectStalls,omitempty"`
	// TreeMovedAt is when the daemon last saw anything of this issue's tree move and QuietHours
	// is how long that tree has been still at this read, in hours (contract 111). The two are one
	// measure read at one instant (record.TreeQuiet, through projection's quietTrees), so every
	// issue of one tree carries the same pair, including an issue in accepting, retro or merging
	// with no slot bound by the effective review approval of its head, and a done child recorded
	// under a live tree. What has stopped is the tree, not the issue a reader happens to hold.
	// Both are absent together for an issue whose tree is not live — one whose tree has left
	// the workflow, and one the workflow does not record — since there is no tree of the
	// deployment's to measure, and both are absent from the body the route serves a caller
	// below quietTimeContract
	// (shaping.go's stateFor, withoutQuietTime). A tree the record shows no movement for at
	// all is measured from the zero time, as the measure defines it, and a Go duration saturates
	// there, so such a tree reads as quiet for 2562047.788 hours — the largest span a duration
	// holds, 292 years. That is the pair saying the tree has never moved, not a fault: the
	// alternative, leaving the keys off, would read as a tree nobody measures at all.
	TreeMovedAt *time.Time `json:"treeMovedAt,omitempty"`
	QuietHours  *float64   `json:"quietHours,omitempty"`
	// Assignments is every experiment answer that applies to the issue (record.Assignment): the
	// arm its tree was drawn into for an experiment whose unit is the tree, and the arm the issue
	// itself was drawn into for one whose unit is the issue, in the order the project's file
	// declares the experiments (config.Project.ExperimentsDeclared): the `memory` block's
	// experiment first, unless `experiments.memory` declares it instead, then the experiments
	// `settings.projects.<KEY>.experiments` names, in its order, then any experiment the file no
	// longer names, in the order of their names (contract 141). Absent for an issue no experiment
	// holds an answer for, so the wire never carries an empty list, and absent from every issue of
	// the body the route serves a caller below 141 (shapeIssue, withoutAssignments).
	Assignments []AssignmentView `json:"assignments,omitempty"`
	// PodHold is the standing hold of the issue's pod: why the idle rule keeps that pod running
	// past the idle period, from when, until which pass, and what holds it (PodHoldView). It is
	// the streak of store's pod_holds that no pass has ended, read in this state's own snapshot
	// (store.StandingPodHoldsTx). Absent for an issue whose pod no hold stands on: a pod the rule
	// has not held, one it released, and one whose streak a later pass ended. Absent from every
	// issue of the body the route serves a caller below podHoldContract (shapeIssue,
	// withoutPodHold).
	PodHold *PodHoldView `json:"podHold,omitempty"`
	// CloseWait is what the issue's close waits for (CloseWaitView): present for an issue in
	// verifying, and for one in retro or merging, or held from either, that holds a reported
	// defect (report_defect). It is the issue's stored wait, which close-wait.md renders
	// (record.StoredWait), read in this state's own snapshot. Absent from every issue of the body
	// served a caller below the verifying entry (withoutCloseWait).
	CloseWait *CloseWaitView `json:"closeWait,omitempty"`
	// BranchRefused is the refusal for good of the issue's branch row at the generation it stands
	// in now (BranchRefusedView): the create or the move of its branch was refused in a way a retry
	// meets again, so the row ended rather than retried. Absent while no such refusal stands, and
	// from every issue of the body served a caller below the branch-refused entry
	// (withoutBranchRefused).
	BranchRefused *BranchRefusedView `json:"branchRefused,omitempty"`
	// ClaimLeft is why the newest claim release that judged the issue's Dispatch holder left that
	// holder's claim (record.Issue.ClaimLeft): absent where the record holds none, since a release
	// that takes the claim, or that finds none, clears it, and absent on an issue the workflow does
	// not record. It is how a role reads why a claim stays without the daemon's log. Absent from
	// every issue of the body the route serves a caller below claimLeftContract (shapeIssue,
	// withoutClaimLeft).
	ClaimLeft *ClaimLeftView `json:"claimLeft,omitempty"`
	// StartWaitsForPod are the roles whose start waits for the issue's pod, built before the
	// deployment defined them or, for a start on a task's own branch, by a daemon whose shim cannot
	// adopt that branch (record.Store.StartsWaitingForPod), each once in the order their starts
	// were queued: the pod runs no process of that start yet, and only the pod's update round or
	// its release lets them start. A role whose claim exists already, a resume's or a retry's,
	// is under `workers` too. Absent where none waits, and absent from every issue of the body the
	// route serves a caller below startWaitsForPodContract (shapeIssue, withoutStartWaitsForPod).
	StartWaitsForPod []string `json:"startWaitsForPod,omitempty"`
}

// BranchRefusedView is a branch row refused for good, as the state shows it (record.BranchRefusal):
// the outbox row, what it wrote (`create` or `move`), the refusal's kind, the row's error as the
// row kept it, and when it was refused.
type BranchRefusedView struct {
	Row    int64              `json:"row"`
	Write  record.BranchWrite `json:"write"`
	Kind   string             `json:"kind"`
	Reason string             `json:"reason"`
	At     time.Time          `json:"at"`
}

// PodHoldView is one pod's standing hold as the state shows it (store.PodHold): Reason, the idle
// rule's own name for what holds the pod (workflow.IdleHold's String, as the daemon's hold
// records and its per-pass log line spell it); FirstAt, the first pass of the streak; At, its
// newest pass, so a reader tells a streak the passes still read from one whose passes stopped,
// since a streak stays standing until the next pass of its pod ends it; and Detail, what that one
// word leaves out (the kinds a background-work hold's session reported), cut to its first
// podHoldDetailChars characters, and absent where the record holds none.
type PodHoldView struct {
	Reason  string    `json:"reason"`
	FirstAt time.Time `json:"firstAt"`
	At      time.Time `json:"at"`
	Detail  string    `json:"detail,omitempty"`
}

// podHoldDetailChars is how many characters of a hold's detail the state shows: enough to name
// every kind a session reports, and a bound on what one row adds to a body every issue carries.
const podHoldDetailChars = 200

// PodHoldViewOf is hold as the state shows it, its detail cut to its first podHoldDetailChars
// characters. A character is a rune, so a cut never splits one.
func PodHoldViewOf(hold store.PodHold) *PodHoldView {
	detail, chars := hold.Detail, 0
	for at := range detail {
		if chars == podHoldDetailChars {
			detail = detail[:at]
			break
		}
		chars++
	}
	return &PodHoldView{Reason: hold.Reason, FirstAt: hold.FirstAt, At: hold.At, Detail: detail}
}

// CloseWaitView is what an issue's close waits for, as the state shows it (record.StoredWait):
// since when the issue waits (the merge's time, absent before a merge), each issue beneath it in
// the workflow and each open child Dispatch holds, each check of its Verification document with
// no pass, its production check where it holds the close, each reported defect, the count of the
// next changes the issue has started, the checks a person must approve and a read of the checks
// that does not count. Each item says since when it stands. An issue in retro or merging, or held
// from either, carries only its reported defects, `nextChanges` and `since` where set: nothing else
// of the close is read before the merge. No plugin code reads a member of it, so none is
// enumerated: each word is the daemon's own, as close-wait.md writes it.
type CloseWaitView struct {
	Since            *time.Time                `json:"since,omitempty"`
	Beneath          []CloseWaitIssueView      `json:"beneath,omitempty"`
	OpenChildren     []CloseWaitIssueView      `json:"openChildren,omitempty"`
	Checks           []CloseWaitCheckView      `json:"checks,omitempty"`
	Production       *CloseWaitProductionView  `json:"production,omitempty"`
	ProductionChecks []CloseWaitProductionView `json:"productionChecks,omitempty"`
	Defects          []CloseWaitDefectView     `json:"defects,omitempty"`
	NextChanges      int                       `json:"nextChanges"`
	Unapproved       *CloseWaitUnapprovedView  `json:"unapproved,omitempty"`
	Unread           *CloseWaitUnreadView      `json:"unread,omitempty"`
}

// CloseWaitIssueView is an issue the close waits for, with its status (record.WaitIssue).
type CloseWaitIssueView struct {
	Key    string    `json:"key"`
	Status string    `json:"status"`
	Since  time.Time `json:"since"`
}

// CloseWaitCheckView is a check with no pass: its block id, its `when`, and Dispatch's answer and
// reason (record.WaitCheck).
type CloseWaitCheckView struct {
	ID     string    `json:"id"`
	When   string    `json:"when"`
	Answer string    `json:"answer"`
	Reason string    `json:"reason,omitempty"`
	Since  time.Time `json:"since"`
}

// CloseWaitProductionView is the production check where it holds the close: its state as the
// close reads it, its generation and merge commit, and its outcome or its next look
// (record.WaitProduction).
type CloseWaitProductionView struct {
	State      string     `json:"state"`
	Generation uint64     `json:"generation"`
	Merge      string     `json:"merge,omitempty"`
	OpenedAt   *time.Time `json:"openedAt,omitempty"`
	Outcome    string     `json:"outcome,omitempty"`
	NextLookAt *time.Time `json:"nextLookAt,omitempty"`
	Since      time.Time  `json:"since"`
}

// CloseWaitDefectView is a reported defect that holds the close: its id as the decimal string of
// the number the stored wait holds (record.WaitReason.ID); its kind, the role that reported it,
// its text, the head it was seen at and the check it names, where it names one
// (record.WaitReason).
type CloseWaitDefectView struct {
	ID    string    `json:"id"`
	Kind  string    `json:"kind"`
	Role  string    `json:"role,omitempty"`
	Text  string    `json:"text"`
	Head  string    `json:"head,omitempty"`
	Check string    `json:"check,omitempty"`
	Since time.Time `json:"since"`
}

// CloseWaitUnapprovedView names each check changed since the approved Verification document,
// which a person must approve (record.WaitUnapproved).
type CloseWaitUnapprovedView struct {
	Checks []string  `json:"checks,omitempty"`
	Since  time.Time `json:"since"`
}

// CloseWaitUnreadView says the newest read of the checks does not count, and why
// (record.WaitUnread).
type CloseWaitUnreadView struct {
	Cause string    `json:"cause"`
	Since time.Time `json:"since"`
}

// ClaimLeftView is a claim release's entry of why it left the issue's Dispatch claim
// (record.ClaimLeft): Holder, the holder Dispatch named (`<kind>:<id>`), absent where it named none
// (reason `unread`, and a read Dispatch refused); Reason, one word of record.ClaimLeftReasons; and
// At, the executor's clock when its row left the claim, which dates the entry, since a reader takes
// the claim's current holder from Dispatch.
type ClaimLeftView struct {
	Holder string                 `json:"holder,omitempty"`
	Reason record.ClaimLeftReason `json:"reason"`
	At     time.Time              `json:"at"`
}

// ClaimLeftViewOf is left as the state shows it, its time in UTC; nil for no entry.
func ClaimLeftViewOf(left *record.ClaimLeft) *ClaimLeftView {
	if left == nil {
		return nil
	}
	return &ClaimLeftView{Holder: left.Holder, Reason: left.Reason, At: left.At.UTC()}
}

// AssignmentView is one experiment's answer for an issue as the state shows it
// (record.Assignment): the name the project declares the experiment under, the arm the draw gave
// the unit, the mode in force at that draw, the instant of it, and the group the arm set (Plan,
// `owner` or `default`), as the draw recorded it.
//
// Variant and Mode ride the wire whatever they hold, the empty string included, and DrawnAt is
// absent where the row holds none: a hand-over settles a child at no arm for an experiment the
// tree it left held no row for, and that row — an empty variant, an empty mode and no instant —
// is how a reader tells a unit settled at no arm from a unit never drawn, which is no row at all.
// Carried, the record's mark of such a row, is no part of the view: what a reader of the state
// measures is the arm the unit ran under, and a carried row names the arm as a drawn one does.
// Plan is absent where the arm named none. It is the group the issue runs on for its whole life,
// read from the record rather than from the settings, which can change an arm's plan or rename
// the arm after the draw.
type AssignmentView struct {
	Experiment string     `json:"experiment"`
	Variant    string     `json:"variant"`
	Mode       string     `json:"mode"`
	DrawnAt    *time.Time `json:"drawnAt,omitempty"`
	Plan       string     `json:"plan,omitempty"`
}

// WaitingOnView is what a root in awaiting_person waits on from a person: record.WaitingOnView,
// which declares its fields. An answered root then stands in admission's waiting line as well,
// within its band of Dispatch's delivery rank, among the issues whose work came back, oldest
// first, until the pass that resumes it (record.Waiting). The state's `waitingOn` and a state event's are the same value read
// two ways (record.ObservationOf), and the view is declared once, under both.
type WaitingOnView = record.WaitingOnView

// PriorityView is a Dispatch priority on this wire, as Dispatch sends one: its number, 0 for P0
// to 3 for P3, or null for none (record.Priority). A field of it is a pointer with `omitempty`,
// so a view that carries the field says null for none, and a body served a caller below the
// contract that added it carries no key at all.
type PriorityView record.Priority

// MarshalJSON writes the priority's number, or null for none (record.Priority.Level).
func (p PriorityView) MarshalJSON() ([]byte, error) {
	return json.Marshal(record.Priority(p).Level())
}

// UnmarshalJSON reads the number back, 0 for P0 to 3 for P3; null reads as none
// (record.DecodePriority).
func (p *PriorityView) UnmarshalJSON(data []byte) error {
	priority, read, err := record.DecodePriority(data)
	if err != nil {
		return err
	}
	if !read {
		return fmt.Errorf("priority %s is no priority Dispatch sends", data)
	}
	*p = PriorityView(priority)
	return nil
}

// MarshalJSON keeps `workers` an object on the wire for an issue that has no worker yet.
func (i Issue) MarshalJSON() ([]byte, error) {
	type wire Issue
	out := wire(i)
	if out.Workers == nil {
		out.Workers = map[claim.Role]PhaseView{}
	}
	return json.Marshal(out)
}

// ClaimView is one role claim as the record holds it: the session its agent registered as, where
// it is in its life (`supervise.ClaimState`), its locator, and the capability report its session
// sent on a `claims/ready` of its own while it ran (LEGION-663, INFRA-927). The locator is the
// runtime's own nested shape —
// `{"runtime":"tmux","claim":…,"incarnation":…,"tmux":{"window":…,"pane":…}}` or the `sandbox`
// member for a pod — marshalled by the standard library from `runtime.Locator`; the process
// incarnation lives there and in the capability report's `incarnation`, which is the reporting
// process's: a reader compares it with `locator.incarnation` to tell the running process's report
// from a predecessor's. A socket path never appears in the view. A claim with no process (queued,
// suspended, failed, retired) has no locator; a claim whose session has not reported, or whose
// role never reports (the controller), has no capabilities. A claim whose agent has stepped —
// begun a turn, or made a call the daemon's stream saw — carries that step too (StepView), and a
// claim the daemon holds a failure record for carries why it failed (ClaimFailureView).
type ClaimView struct {
	Session      string                `json:"session"`
	State        string                `json:"state"`
	Locator      *runtime.Locator      `json:"locator,omitempty"`
	Capabilities *CapabilityReportView `json:"capabilities,omitempty"`
	// ServingGeneration is the issue generation of the last confirmed delivery this claim
	// retired — the run it goes on working until a delivery of another run replaces it
	// (supervise.Claim.ServingGeneration) — and is absent for a claim that has retired no
	// confirmed task of a run. It is what says whether the work a claim serves is of this
	// generation: a reader holding it against the issue's own `generation` sees a worker still
	// turning over a run its issue has left, which nothing else on this wire says.
	ServingGeneration uint64 `json:"servingGeneration,omitempty"`
	// PluginContract is the contract the claim's current registration declared, 0 when none
	// recorded, always emitted.
	PluginContract int `json:"pluginContract"`
	// UpdateRound is the update round the claim is in, and absent when none is open: the pod's
	// drift round (`pod:<pod uid>`), which every claim of that pod shares, and which is the one
	// round this daemon opens. A claim's own plugin round (`plugin:<daemon contract>`) is an
	// earlier daemon's: the stale-plugin lane asks its worker nothing and opens no round, and a
	// boot takes every claim out of one it finds (daemon's endPluginRounds), so the key carries
	// such a round only in the moments before that boot pass reaches it. Once its worker has
	// answered, the process holding
	// this claim is waiting to be replaced and the daemon holds the claim's next task. UpdateHead
	// is the commit the worker reported as the head of its issue branch at origin when it answered
	// the round, and is absent until it answers and for a worker that reported none (a planner
	// before its first push). It is the worker's word, which nothing verifies. UpdateReasons is
	// what the round was opened for, as the daemon found the drift, and is absent while no round
	// is open: the worker answering a round is told to act on it, so the seat that answers reads
	// why its pod is being replaced rather than the task's word for it alone.
	UpdateRound   string `json:"updateRound,omitempty"`
	UpdateHead    string `json:"updateHead,omitempty"`
	UpdateReasons string `json:"updateReasons,omitempty"`
	// UpdateState is where the round above stands on this claim, as UpdateStateOf reads the
	// claim's own update columns: `none`, `open`, `asked` or `answered` (contract 193). A
	// reader takes it rather than spelling the same reading out of `updateRound` and
	// `updateHead`, which tell a worker that answered with no head from one nobody asked.
	UpdateState UpdateState `json:"updateState,omitempty"`
	// LastTurnStart and LastTurnEnd are when the claim's agent last began a turn and last ended
	// one, each absent until that happens: a claim that has worked since this release records
	// them, and one that last ran before it records neither. They are what says whether a worker
	// is still making progress — a working claim whose turn began hours ago is wedged, and an idle
	// one that last ended a turn yesterday has been told nothing since.
	LastTurnStart *time.Time `json:"lastTurnStart,omitempty"`
	LastTurnEnd   *time.Time `json:"lastTurnEnd,omitempty"`
	// LastDeathCause is why the claim's process was last found gone, LastStartFailure why its last
	// start did not produce a running agent — a launcher that refused it, a failed init container,
	// a pod that never became ready — and LastReady when its agent last said it could be prompted.
	// Each is absent until it happens. The two causes are separate because they answer separate
	// questions. LastDeathAt and LastStartFailureAt are when the daemon recorded the cause beside
	// each (causeTimesContract), set and cleared only with it, as supervise.Claim.LastDeathAt
	// states; each is absent beside a cause an earlier release recorded, which wrote no time,
	// except after a rollback (the migration's header, 20261124073512_claim_cause_times).
	// LastDeathAt dates the death: a LastDeathAt before LastReady is a death the agent running now
	// has survived. The claim drops its start failure, with its time, when its agent says it is
	// ready (supervise.Claim.LastStartFailure says which older claims can still hold one from
	// before).
	LastDeathCause     string     `json:"lastDeathCause,omitempty"`
	LastDeathAt        *time.Time `json:"lastDeathAt,omitempty"`
	LastStartFailure   string     `json:"lastStartFailure,omitempty"`
	LastStartFailureAt *time.Time `json:"lastStartFailureAt,omitempty"`
	LastReady          *time.Time `json:"lastReady,omitempty"`
	// ProviderErrorRun is how many turns of this claim ended in a provider error in a row
	// (supervise.Claim.ProviderErrorRun), and is absent for a claim whose last turn ended with
	// none. It bounds nothing — a limit here would fail every claim of a project at once in a
	// provider outage (dispatch://INFRA-956's R2). At a run of six the daemon sends the
	// provider-errors notice once (internal/daemon's providerErrorRunReached says to whom), so this
	// key is the only surface that shows the count before or after that notice.
	ProviderErrorRun int `json:"providerErrorRun,omitempty"`
	// PendingTask is the task the claim holds, reduced to what a reader of this surface decides
	// on and never carrying its text (PendingTaskView); absent for a claim holding none.
	PendingTask *PendingTaskView `json:"pendingTask,omitempty"`
	// Step is what the daemon last saw this claim's agent do (supervise.StepRecord), and is
	// absent for a claim whose agent has neither begun a turn nor made a call the daemon saw.
	Step *StepView `json:"step,omitempty"`
	// Wake is the wake the daemon's pacing holds for this claim — the same wake the state names
	// under `wakesWaiting`, beside the claim it will wake — or the launch the daemon holds out of
	// the pacing because the claim's launches failed launch_failure_limit times within the hour,
	// kind `launch-held`, which no row of `wakesWaiting` names; absent where neither waits
	// (WakeView). A claim that was never asked and carries a waiting launch is read here as the
	// claim of a process the daemon has still to start.
	Wake *WakeView `json:"wake,omitempty"`
	// Failure is why the claim failed, and is absent for a claim the daemon holds no cause and
	// sentence for (ClaimFailureView, FailureViewOf). PendingCause beside it is what failed the
	// process whose relaunch is now in flight (supervise.Claim.PendingCause), and is absent for a
	// claim relaunching after no failure: a claim that died and whose relaunch the runtime then
	// refused fails under the cause of the death rather than under the refusal, so the cause of
	// the death whose relaunch is in flight is what an architect deciding a retry or an
	// escalation reads while that relaunch is still going on and `failure` is empty.
	Failure      *ClaimFailureView      `json:"failure,omitempty"`
	PendingCause supervise.FailureCause `json:"pendingCause,omitempty"`
	// LeakCheckCause is the sentence the claim's latest launch try was refused with because the
	// shared public leak check could not be installed in the role's pod
	// (supervise.Claim.LeakCheckCause), and is absent when that try started its process or failed
	// for another reason. It sits beside `failure` rather than in it: a claim that runs out of
	// launches on it fails with `failure.detail` `launch failures ran out: <the error>` and the
	// cause word the launch chooses, and this key says which check refused it, from the first
	// refused try on.
	LeakCheckCause string `json:"leakCheckCause,omitempty"`
}

// ClaimFailureView is the failure record a claim carries as a claim view shows it: Cause is the
// one word the site that failed the claim chose (supervise.FailureCause), Detail the sentence
// that site wrote beside it (supervise.Claim.Failure), At the moment it failed and Attempts the
// four counts it failed with (supervise.Budgets), which the limits in `settings` are read
// against. At is absent for a claim whose record carries no moment, which is every failure the
// migration that added the columns backfilled.
//
// A claim carries the record until it is given another run, because that is what clears it: the
// retry clears the cause with the counts it names and the launch of that run clears it again
// (supervise's retry and launchNow). A claim an operator retired after it failed carries it
// still, which is what lets an agent reading a retired claim say why it is there, and a claim
// that never failed carries none of it.
type ClaimFailureView struct {
	Cause    supervise.FailureCause `json:"cause"`
	Detail   string                 `json:"detail"`
	At       *time.Time             `json:"at,omitempty"`
	Attempts BudgetsView            `json:"attempts"`
}

// FailureViewOf is c's failure record as a claim view shows it, and nil for a claim the daemon
// holds no cause and sentence for, so no such claim carries the key. It is keyed on the record
// rather than on the claim's state: the state says where the claim is now, and the record says
// what the daemon last recorded about it, which outlives a retirement.
//
// Both the cause and the sentence are read, because an image rolled back and forward again can
// leave the one without the other. The release before this one clears `failure` at every launch
// and names `failure_cause` and `failed_at` in no statement (its upsert), so a claim it
// relaunched carries a cause and no sentence, and serving that would say a working claim failed.
// Keying on both loses nothing correct: every live `fail` writes a sentence, and the migration
// backfills only the rows that hold one. The one state it cannot tell apart is a claim that
// failed again under the older daemon, which wrote the new sentence and left the cause and the
// moment of the failure before it: the record then reads with an earlier failure's cause beside
// a later failure's sentence, and nothing in the row says so.
func FailureViewOf(c supervise.Claim) *ClaimFailureView {
	if c.FailureCause == "" || c.Failure == "" {
		return nil
	}
	return &ClaimFailureView{
		Cause:    c.FailureCause,
		Detail:   c.Failure,
		At:       instant(c.FailedAt),
		Attempts: BudgetsViewOf(c.Budgets),
	}
}

// PendingTaskView is the task a claim holds as a claim view shows it (supervise.Delivery),
// reduced to the five facts a reader of an agent surface decides on: that one is held, which the
// key's own presence says; Phase, the issue phase it was queued for, empty for a task of no
// phase (an operator's own, an architect's); QueuedAt, when it was queued; and SendFailures with
// LastSendError, how many sends of it came back without reaching a turn and the error the last
// of them failed with, each absent for a task no send has failed for.
//
// The task's own text is never here. The operator routes serve it whole (DeliveryView), and what
// an agent decides on is that a worker holds a task and has held it since a moment it can read,
// not the prose another seat was sent: a sibling's task text on this surface would be a second
// copy of the workflow's own words, served to every reader of the state.
type PendingTaskView struct {
	Phase         phase.Phase `json:"phase,omitempty"`
	QueuedAt      time.Time   `json:"queuedAt"`
	SendFailures  int         `json:"sendFailures,omitempty"`
	LastSendError string      `json:"lastSendError,omitempty"`
}

// PendingTaskViewOf is d as a claim view shows it, and nil for a claim holding no task, so no
// such claim carries the key.
func PendingTaskViewOf(d *supervise.Delivery) *PendingTaskView {
	if d == nil {
		return nil
	}
	return &PendingTaskView{
		Phase:         d.Phase,
		QueuedAt:      d.QueuedAt,
		SendFailures:  d.SendFailures,
		LastSendError: d.LastSendError,
	}
}

// ClaimViewOf is c as every agent surface shows it: the one place a claim record becomes the
// view `read_record` and `read_state` carry, so what those surfaces serve of a claim is decided
// here and nowhere else (ClaimRecordFields names the decision for each field of the record). The
// capability report is not of the claim — it is what the claim's session last reported — so its
// caller sets it beside this.
func ClaimViewOf(c supervise.Claim) ClaimView {
	return ClaimView{
		Session:           c.Session,
		State:             string(c.State),
		Locator:           c.Locator,
		ServingGeneration: c.ServingGeneration,
		PluginContract:    c.PluginContract,
		UpdateRound:       c.UpdateRound,
		UpdateHead:        c.UpdateHead,
		UpdateReasons:     c.UpdateReasons,
		ProviderErrorRun:  c.ProviderErrorRun,
		PendingTask:       PendingTaskViewOf(c.Pending),
		// What the daemon last saw this claim's agent do, which the stall backstop and an
		// operator read alike; nil for a claim whose agent has not stepped (StepViewOf).
		Step: StepViewOf(c.Step),
		// When the agent last began and last ended a turn, when it last said it could be
		// prompted, and when each cause was recorded, each absent until it happens: they are what
		// tells a worker still making progress from one wedged in a turn, and a LastDeathAt before
		// the ready is a death the running agent survived.
		LastTurnStart:      instant(c.LastTurnStart),
		LastTurnEnd:        instant(c.LastTurnEnd),
		LastReady:          instant(c.LastReady),
		LastDeathCause:     c.LastDeathCause,
		LastDeathAt:        instant(c.LastDeathAt),
		LastStartFailure:   c.LastStartFailure,
		LastStartFailureAt: instant(c.LastStartFailureAt),
		// Why the claim failed, for as long as the daemon holds a record of it: a claim an
		// operator retired after it failed carries the record still, since nothing but the launch
		// that runs it again clears it (FailureViewOf). It is keyed on the stored record rather
		// than on the claim's state for exactly that reason.
		Failure:        FailureViewOf(c),
		PendingCause:   c.PendingCause,
		LeakCheckCause: c.LeakCheckCause,
	}
}

// StepView is the claim's step record as a claim view shows it (supervise.StepRecord): when the
// daemon last saw the claim's agent step, when the turn that step belongs to began, and the call
// the agent is in. It is what says a worker mid-turn is still moving, so the stall backstop and
// an operator read the same record.
//
// The call's arguments are never here: their length and an eight-byte fingerprint of them stand
// for them, because a shell command routinely holds a credential and this record reaches every
// surface an operator reads (supervise.StepRecord). Every field is absent where the record holds
// nothing for it: a claim whose turn has begun and whose agent has called nothing carries
// `turnStartedAt` alone; a call still open carries `startedAt` and no `endedAt`, which is the
// shape a stalled turn leaves behind; `argsBytes` and `argsHash` are absent for a call the
// daemon saw no arguments of.
type StepView struct {
	At            *time.Time `json:"at,omitempty"`
	TurnStartedAt *time.Time `json:"turnStartedAt,omitempty"`
	Tool          string     `json:"tool,omitempty"`
	CallID        string     `json:"callId,omitempty"`
	ArgsBytes     int        `json:"argsBytes,omitempty"`
	ArgsHash      string     `json:"argsHash,omitempty"`
	StartedAt     *time.Time `json:"startedAt,omitempty"`
	EndedAt       *time.Time `json:"endedAt,omitempty"`
}

// StepViewOf is step as a claim view shows it, and nil for the zero record — a claim whose agent
// has neither begun a turn nor made a call the daemon saw — so no such claim carries the key.
func StepViewOf(step supervise.StepRecord) *StepView {
	if step == (supervise.StepRecord{}) {
		return nil
	}
	return &StepView{
		At:            instant(step.At),
		TurnStartedAt: instant(step.TurnStartedAt),
		Tool:          step.Tool,
		CallID:        step.CallID,
		ArgsBytes:     step.ArgsBytes,
		ArgsHash:      step.ArgsHash,
		StartedAt:     instant(step.StartedAt),
		EndedAt:       instant(step.EndedAt),
	}
}

// CapabilityReportView is one session's capability report as the state shows it: when the session
// measured, the incarnation of the process that reported, the live rows it proved (OK) and the
// rows it did not, each with the fact its check found (Open). OK and Open are never null.
type CapabilityReportView struct {
	MeasuredAt  time.Time       `json:"measuredAt"`
	Incarnation string          `json:"incarnation"`
	OK          []string        `json:"ok"`
	Open        []CapabilityGap `json:"open"`
}

// CapabilityGap is one live row a session's check failed, with the fact the check found.
type CapabilityGap struct {
	Name   string `json:"name"`
	Detail string `json:"detail"`
}

// CapabilityReportViewOf is report as the state shows it: its rows partitioned into the names that
// passed and the gaps that did not, each side in the report's (Table) order.
func CapabilityReportViewOf(report capabilities.Report) *CapabilityReportView {
	view := &CapabilityReportView{
		MeasuredAt:  report.MeasuredAt,
		Incarnation: report.Locator.Incarnation,
		OK:          []string{},
		Open:        []CapabilityGap{},
	}
	for _, row := range report.Rows {
		if row.OK {
			view.OK = append(view.OK, string(row.Name))
		} else {
			view.Open = append(view.Open, CapabilityGap{Name: string(row.Name), Detail: row.Detail})
		}
	}
	return view
}

// PhaseView is one phase worker's claim, the handoff of its current phase — the commit its
// completion reported, the Dispatch handoff record it named — and the three counts the phase
// carries: the passes it has made through its stretch of the workflow, which every backward move
// counts one of, the review rounds, which only a review that requested changes counts, and the
// counts of the moves back, by kind, that made those passes.
type PhaseView struct {
	Claim         ClaimView          `json:"claim"`
	HandoffCommit string             `json:"handoffCommit,omitempty"`
	HandoffRecord *HandoffRecordView `json:"handoffRecord,omitempty"`
	Pass          int                `json:"pass"`
	Rounds        int                `json:"rounds"`
	// BackwardMoves is how many times the issue's work has gone back by each kind of move, keyed
	// "<from>-<to>" as phase.MovePairs() writes the pairs: "testing-implementing",
	// "reviewing-implementing", "merging-implementing" and the rest. It is absent, and never
	// `{}`, for an issue that has had no move back, so a reader tells an issue that carries no
	// counts at all from one whose counts the daemon holds. Rounds beside it counts review rounds
	// alone, a conflict round included, and Pass counts every move back, where no pair counts a
	// move made at a conflicting head, since nobody sent the work back. The counts start empty at
	// the migration that added them and are never filled in from the past, so an issue already in
	// flight reads counts that add up to less than its `pass`.
	BackwardMoves map[string]int `json:"backwardMoves,omitempty"`
	// passHidden is set on the copy the state route serves a caller below the contract that added
	// Pass (api's withoutStateMachineFields, below shaping.go's stateMachineContract): that reader
	// knows no `pass` and refuses the whole body for it, so MarshalJSON leaves the key off that
	// one body rather than writing it as 0, which the key being no `omitempty` field would
	// otherwise write.
	passHidden bool
}

// MarshalJSON leaves `pass` off the one body whose reader knows no such key, and writes it on
// every other, exactly as CheckView.MarshalJSON leaves off `role`: that body is marshalled
// through a value whose own zero `pass` field, being `omitempty`, shadows the embedded one and so
// is written by nothing. The shadowing field is the whole mechanism, and the embedded `pass` is
// left as the phase counted it.
func (p PhaseView) MarshalJSON() ([]byte, error) {
	type wire PhaseView
	out := wire(p)
	if p.passHidden {
		return json.Marshal(struct {
			wire
			Pass int `json:"pass,omitempty"`
		}{wire: out})
	}
	return json.Marshal(out)
}

// HandoffRecordView is the Dispatch handoff record a worker's completion of its current
// file-backed phase named: the record's id, and its version among its phase's records, which
// `dispatch handoff-read --issue <KEY> --phase <word> --version <n>` reads.
type HandoffRecordView struct {
	ID      string `json:"id"`
	Version int    `json:"version"`
}

// PullRequestView is the issue's pull request as the daemon observes it from GitHub.
// ReviewDecision is the latest review round's decision (changes_requested or approved), the one
// the workflow ends the round on when the reviewer completes. It shows from the review that
// decided it until the next round opens or a new generation clears it, so a request for changes
// stays through implementing and testing, and an approval through retro and every phase after
// it; absent until a review in a round decides.
// State is whether the pull request is open, merged, or closed unmerged, always one of the three:
// a merged issue waits in verifying for the checks of its goal and for the issues beneath it, a
// root for the rest of its tree (workflow's closeMerged), so an operator reads the merge here
// rather than guessing at it.
// MergeState is GitHub's own merge state for the head, in GitHub's lowercase spelling, as the
// daemon's last read of the pull request found it (record.PullRequest.MergeState); absent until
// that read has run. It is what says whether GitHub would merge the head now ("clean") or holds
// it on a check or a review the repository requires ("blocked").
// No CI verdict is shown: a CI result moves no issue, so the daemon keeps none
// (dispatch://INFRA-714/spec R1), and GitHub's own merge state is what says whether a check the
// repository requires holds the head.
type PullRequestView struct {
	// Repo is the repository (owner/name) the pull request is in, which is the issue's own until
	// a correction of the issue's repository leaves it behind: the correction moves the issue's
	// record alone (Issue.RepoBefore), so this keeps the repository the pull request was opened
	// on. A reader of a record whose Repo and this name two repositories reads work that stands
	// on a repository the issue has left, and the daemon applies no GitHub event of it to the
	// issue any more. The issue's next task says the same (daemon's addressingFragment).
	Repo           string `json:"repo"`
	Number         int    `json:"number"`
	Head           string `json:"head"`
	State          string `json:"state"`
	MergeState     string `json:"mergeState,omitempty"`
	ReviewDecision string `json:"reviewDecision,omitempty"`
	// fixAttemptsShown is set on the copy the state route serves a caller below the contract
	// that removed `fixAttempts` from this view (api's withFixAttempts, below shaping.go's
	// fixAttemptsContract): that reader parses the pull request strictly and refuses the whole
	// body for want of the key, so MarshalJSON writes the stand-in on that one body and no
	// other. It is a flag of the view's own and the stand-in is a constant, as
	// CheckView.roleHidden is a flag and no value: one body in a hundred carries the key, and
	// the value it carries is the same on every one of them.
	fixAttemptsShown bool
}

// MarshalJSON writes `fixAttempts` on the bodies that carry its stand-in, and leaves the key off
// every other, which is how State.MarshalJSON leaves off `wakesWaiting` and `claimsToRefresh`:
// the key is written by a field of the outer value rather than by one of the view, so no body
// this contract writes can carry it. The outer value holds one pointer per stand-in, filled
// where the view's flag is set and nil elsewhere, so a later stand-in is one more pointer and
// one more flag.
func (p PullRequestView) MarshalJSON() ([]byte, error) {
	type wire PullRequestView
	out := struct {
		wire
		FixAttempts *int `json:"fixAttempts,omitempty"`
	}{wire: wire(p)}
	if p.fixAttemptsShown {
		standIn := fixAttemptsStandIn
		out.FixAttempts = &standIn
	}
	return json.Marshal(out)
}

// GateView is the design gate: the spec document, the version Dispatch currently holds, and the
// version a human approved. ApprovedVersion is nil until someone approves one. With a Dispatch that
// sends no digest verdict the gate is open exactly when it equals CurrentVersion; with one that
// does, the gate can stand open with ApprovedVersion below CurrentVersion, where Dispatch reports
// that approval current for the latest version (dispatch://INFRA-6065, R1 and R5), so a reader of
// whether the gate is open reads the step's status in GatedSteps, not these two numbers. A spec
// step that stands open on an ancestor's approval (dispatch://INFRA-3320, R1) holds the version its
// root registered there, which no person approved: the step's entry in GatedSteps reads
// `open_on_basis` and names that approval.
type GateView struct {
	ArtifactID      string `json:"artifactId"`
	CurrentVersion  int    `json:"currentVersion"`
	ApprovedVersion *int   `json:"approvedVersion"`
}

// GatedStepStatus is where one step of a tree's design gate (record.TreeSteps) stands, as the
// issue's gate records say it: the six answers a record can give.
type GatedStepStatus string

const (
	// GatedStepUnregistered is a step the deployment gates that the issue holds no gate record
	// for: its architect has registered no document for that step, and the step holds the tree's
	// work until it does.
	GatedStepUnregistered GatedStepStatus = "unregistered"
	// GatedStepWaiting is a registered step whose current document version no person has reviewed:
	// the approval or the changes request it records, if any, is of a version below the current
	// one, which a newer version of the document left behind, and no digest verdict of Dispatch
	// reports that approval current for it. It waits on a person.
	GatedStepWaiting GatedStepStatus = "waiting"
	// GatedStepApproved is a step whose approval by a person stands for its current document
	// version, which lets the tree's work past the step: an approval of that version, or, with a
	// Dispatch that sends a digest verdict, an approval of an older version (ApprovedVersion below
	// CurrentVersion) that Dispatch reports current for it (dispatch://INFRA-6065, R1 and R5). It is
	// the standing the daemon last told (record.ToldStanding), so a step whose newer version owes
	// Dispatch's digest keeps the word until the digest settles it.
	GatedStepApproved GatedStepStatus = "approved"
	// GatedStepChangesRequested is a step whose reviewer asked for changes at its current document
	// version, which the architect was told of; ChangesReason carries the reason the reviewer gave.
	GatedStepChangesRequested GatedStepStatus = "changes_requested"
	// GatedStepOpenOnBasis is a step that stands open on an ancestor's approval
	// (record.DesignGate.OnBasis): its root's architect registered the current version of the
	// root's document on a person's approval of the ancestor's document, which Basis names, and
	// no person approved the root's own version. It lets the tree's work past the step as an
	// approval does, and is no person's approval of the root.
	GatedStepOpenOnBasis GatedStepStatus = "open_on_basis"
	// GatedStepPendingOnBasis is a step that waits, closed, on an ancestor's open approval request
	// (record.DesignGate.PendingOnBasis), which Basis names with its ask id: the person's approval
	// of that version opens the step, and the step asks for no approval of the root's own.
	GatedStepPendingOnBasis GatedStepStatus = "pending_on_basis"
)

// GatedStepView is one step of a tree's design gate (record.TreeSteps) as its root stands in it:
// the step, the document its architect registered for the step, that document's current version,
// the version a person approved, where the step stands and, for a step whose reviewer asked for
// changes, the reason they gave. A step nobody has registered carries no document, no version and
// no approval. A step `approved` can carry an ApprovedVersion below its CurrentVersion, where
// Dispatch reports that approval current for the current version (GatedStepApproved). A step open
// on an ancestor's approval carries the root's version registered as its ApprovedVersion, which the
// planner reads as the version its tree works from, and Basis beside it says that no person
// approved that version; a step pending on an ancestor's request carries the version a person
// approved of the root's own document, if any, and Basis names the request.
type GatedStepView struct {
	Step            record.DesignStep `json:"step"`
	ArtifactID      string            `json:"artifactId,omitempty"`
	CurrentVersion  int               `json:"currentVersion,omitempty"`
	ApprovedVersion *int              `json:"approvedVersion"`
	Status          GatedStepStatus   `json:"status"`
	ChangesReason   string            `json:"changesReason,omitempty"`
	Basis           *GatedStepBasis   `json:"basis,omitempty"`
}

// GatedStepBasis is the ancestor's approval a step stands open on, or the ancestor's open approval
// request it waits on (record.GateBasis): the ancestor issue, its document and a version of it. For
// an approval, Version is the ancestor's latest version when the root registered, whose approval by
// a person Dispatch reported standing then: the version that person approved, or, with a Dispatch
// that sends a digest verdict, a later one Dispatch reported that approval current for
// (dispatch://INFRA-6065, R5), so it names no version a person approved; who gave the approval as
// Dispatch names an actor and Dispatch's time of it, where Dispatch gave one, ride beside it. For a
// request, Version is the version the request asks a person to approve, beside its ask id. It is
// present only on a step whose status is GatedStepOpenOnBasis or GatedStepPendingOnBasis.
type GatedStepBasis struct {
	Issue      string     `json:"issue"`
	ArtifactID string     `json:"artifactId"`
	Version    int        `json:"version"`
	Approver   string     `json:"approver,omitempty"`
	ApprovedAt *time.Time `json:"approvedAt,omitempty"`
	AskID      string     `json:"askId,omitempty"`
}

// gatedStepBasisOf is basis as a step's entry names it.
func gatedStepBasisOf(basis record.GateBasis) *GatedStepBasis {
	view := &GatedStepBasis{Issue: basis.Issue, ArtifactID: basis.ArtifactID, Version: basis.Version, Approver: basis.Approver,
		ApprovedAt: instant(basis.Approval.At)}
	if basis.Pending != nil {
		view.AskID = basis.Pending.Ask
	}
	return view
}

// GatedStepViewsOf is steps, the design-gate steps one tree is gated on (record.TreeSteps), as
// its root stands in them: gates are that issue's gate rows by step (record.Store.GatesOf), and
// the answer is one entry for each step, in the order steps names them, never nil.
//
// The entries are the tree's steps and not the issue's rows. A row of a step the deployment no
// longer gates stays in the record — a deployment that gates that step again reads its true
// state — and appears in no entry here, because it holds no work: every reader of the gate asks
// the tree's steps (classify.DesignGatesOpen). A criteria row the architect registered beside a
// deployment that gates spec and not criteria is one of the tree's steps, because it holds the
// work, so the caller passes record.TreeSteps' answer and the row is an entry. A step with no row
// is the other direction, and is answered unregistered: it holds the tree's work, so a reader must
// see it.
//
// A step on an ancestor's basis is read before the person's review, so a step a basis opened is
// never answered `approved`, the word for a person's approval, and a step waiting on the
// ancestor's request never `waiting`, which would send its architect to ask a person for an
// approval of its own (dispatch://INFRA-3320, R2).
//
// A step reads open by the standing the daemon last told (record.ToldStanding), the standing its
// architect and its tree were told, rather than by the rule the work it holds reads
// (record.GateOpen): with a Dispatch that sends a digest verdict, a newer version that owes its
// digest holds the work while the told standing stays as it was, so the step keeps the word it
// was last told, `approved` or `open_on_basis`, until the digest settles it (dispatch://INFRA-6065,
// R3). With a Dispatch that sends none the two are one rule.
func GatedStepViewsOf(steps []record.DesignStep, gates map[record.DesignStep]record.DesignGate) []GatedStepView {
	views := make([]GatedStepView, 0, len(steps))
	for _, step := range steps {
		gate, registered := gates[step]
		if !registered {
			views = append(views, GatedStepView{Step: step, Status: GatedStepUnregistered})
			continue
		}
		view := GatedStepView{
			Step:            step,
			ArtifactID:      gate.ArtifactID,
			CurrentVersion:  gate.LatestVersion,
			ApprovedVersion: gate.ApprovedVersion,
			Status:          GatedStepWaiting,
		}
		switch {
		case gate.PendingOnBasis():
			view.Status, view.Basis = GatedStepPendingOnBasis, gatedStepBasisOf(*gate.Basis)
		case gate.OnBasis() && record.ToldStanding(gate):
			view.Status, view.Basis = GatedStepOpenOnBasis, gatedStepBasisOf(*gate.Basis)
		case record.ToldStanding(gate):
			view.Status = GatedStepApproved
		case gate.ToldChangesVersion != nil && *gate.ToldChangesVersion == gate.LatestVersion:
			view.Status, view.ChangesReason = GatedStepChangesRequested, gate.ToldChangesReason
		}
		views = append(views, view)
	}
	return views
}

// SlotView is the admission slot the issue occupies and when it took it, and what the issue is
// doing with it: its holder state (record.HolderState, the word `admission.slots` counts it
// under) and when it entered that state, absent where the record holds no such time.
type SlotView struct {
	Index      int        `json:"index"`
	AdmittedAt time.Time  `json:"admittedAt"`
	State      string     `json:"state,omitempty"`
	Since      *time.Time `json:"since,omitempty"`
}

// WaitingLineField is the name `waitingLine` carries on the wire, read from here by a test that
// looks for the field rather than repeating the string.
const WaitingLineField = "waitingLine"

// MergeWaitField is the name `mergeWait` carries on the wire, read from here by the tests that
// look for the field rather than repeating the string.
const MergeWaitField = "mergeWait"

// WaitingLineView is the issue's place in `admission.waiting`, where 1 is first in the line,
// and the length of that list at this read, beside the waiting line's own fields for a program
// that acts on the line rather than reading Reason: which part the issue waits in and why
// (record.LinePart and record.LineKind), whether it already holds an admission slot, and
// when its work came back or its own board rank and tree key if it has not started. When the
// decision is current, PartPlace and PartLength count within the same band and part.
// The view says where the issue stands. `admission.blocked` names what holds it.
//
// Every field beside Place and Length is omitempty, for two readers at once: a member carries
// the fields of its own part alone, so a returned member's body names no rank and a starting
// member's no `since`; and the strip that serves a caller below the contract these fields
// arrive in empties them from a view it still serves Place and Length on, which must leave no
// field of theirs on the wire.
type WaitingLineView struct {
	Place      int    `json:"place"`
	Length     int    `json:"length"`
	Part       string `json:"part,omitempty"`
	Kind       string `json:"kind,omitempty"`
	PartPlace  int    `json:"partPlace,omitempty"`
	PartLength int    `json:"partLength,omitempty"`
	// HoldsSlot says the member already holds one of the cap's slots (record.LineEntry.Holds),
	// so its promotion takes no second one. It is a pointer because `false` is one of the two
	// values this field carries and the strip above is written over the same omitempty: a plain
	// bool would be absent for every member that holds no slot, which is a fact the view must
	// state, and would be written as `false` on the emptied view that strip serves, where no
	// field of this contract is to appear at all.
	HoldsSlot *bool      `json:"holdsSlot,omitempty"`
	Since     *time.Time `json:"since,omitempty"`
	OwnRank   string     `json:"ownRank,omitempty"`
	RootKey   string     `json:"rootKey,omitempty"`
	// Priority is the decision band's priority, P0 through P3 or null for the band with none.
	// It is absent under board rank alone and while there is no current decision.
	Priority *PriorityView `json:"priority,omitempty"`
	// Reason is the rendered sentence of this member's wait, the one answer a person reads: what
	// put it in the line and when, where it stands in its own part, and what that place means
	// for the slot it waits for. With no current decision it says why nothing starts from the line.
	Reason string `json:"reason,omitempty"`

	// LegacyRootRank is the tree root's board place for pre-delivery-rank callers only.
	LegacyRootRank string `json:"-"`
	showRootRank   bool
}

// MarshalJSON restores rootRank only for callers that predate its removal.
func (v WaitingLineView) MarshalJSON() ([]byte, error) {
	type wire WaitingLineView
	if !v.showRootRank {
		return json.Marshal(wire(v))
	}
	return json.Marshal(struct {
		wire
		RootRank string `json:"rootRank,omitempty"`
	}{wire(v), v.LegacyRootRank})
}

// WhyView is one rendered answer for an issue that is not working now: State, one of the four
// words below, and Reason, the sentence that says why. The projection reads the four states in
// one order over the facts the pass already holds and renders the sentence of whichever holds
// the issue (projection's whyStates), so an issue carries one answer and never two.
type WhyView struct {
	State  WhyState `json:"state"`
	Reason string   `json:"reason"`
}

// WhyState is the word WhyView.State carries, a closed set a reader branches on, so it is a type
// of its own as GatedStepStatus is: a word no daemon writes cannot be put in the field by
// mistake. A word added to it is a change of the wire that the daemon's own contract number
// covers (version.go), since a reader before it parses the four with a strict enum.
type WhyState string

// The four states WhyView.State carries: the issue's claim has stopped (WhyClaimStopped); it waits
// (WhyWaiting): in the admission line, as a merged issue in verifying whose close waits, or as an
// issue of `admission.active` whose next change's start waits for the head its last pull request
// merged; something holds it where it stands (WhyBlocked); or it stands in neither the line nor
// the work at all (WhyUnlisted).
const (
	WhyClaimStopped WhyState = "claim_stopped"
	WhyWaiting      WhyState = "waiting"
	WhyBlocked      WhyState = "blocked"
	WhyUnlisted     WhyState = "unlisted"
)

// TreeMovedAtField and QuietHoursField are the names `treeMovedAt` and `quietHours` carry on the
// wire, read from here by the tests that look for the fields rather than repeating the strings.
// The two are named together because they are served and stripped together: a reader that holds
// one without the other holds half a measure.
const (
	TreeMovedAtField = "treeMovedAt"
	QuietHoursField  = "quietHours"
)

// CheckView is an issue's open production check as the state shows it: the repository, pull
// request and merge commit the check looks for in production (MergeCommit is empty for a pull
// request merged before the daemon recorded merge commits), when it opened, the role that works
// it (Role, the one the check recorded from the project's `production_check` when it opened), how
// many looks that role has taken and whether the latest is still open, what woke the latest look
// (LastWake, absent before the first look wakes), when the next look is due (NextWakeAt), and
// whether the last look has started.
//
// NextWakeAt is the next look's time, whichever names it: the moment the checking agent named for
// itself on a pending report, the retry of a look nobody reported, or — where neither stands —
// the check's own bound, the moment its last look starts. The bound stays readable without a
// field of its own: NextWakeAt is the bound whenever no agent's time is set, OpenedAt is here,
// and `production_check_hours` is in the state's settings.
type CheckView struct {
	Repo        string         `json:"repo"`
	PullRequest int            `json:"pullRequest"`
	MergeCommit string         `json:"mergeCommit"`
	OpenedAt    time.Time      `json:"openedAt"`
	Role        string         `json:"role"`
	Looks       int            `json:"looks"`
	LookOpen    bool           `json:"lookOpen"`
	LastWake    *CheckWakeView `json:"lastWake,omitempty"`
	NextWakeAt  time.Time      `json:"nextWakeAt"`
	Last        bool           `json:"last"`
	// roleHidden is set on the copy the state route serves a caller below the contract that added
	// Role (api's withoutCheckRole, below shaping.go's checkRoleContract): that reader knows no
	// `role` and refuses the whole body for it, so MarshalJSON leaves the key off that one body
	// rather than writing it empty.
	roleHidden bool
}

// MarshalJSON leaves `role` off the one body whose reader knows no such key, and writes it on
// every other, as State.MarshalJSON leaves off `wakesWaiting`: that body is marshalled through a
// value whose own empty `role` field, being `omitempty`, shadows the embedded one and so is
// written by nothing. The shadowing field is the whole mechanism, and the embedded `role`
// is left as the check records it: a second way to the same end would leave a reader free to
// delete the one that works. shaped_answers_test.go reads the key off the wire for a caller
// below the contract (wantStandIns), which fails if it ever comes back.
func (c CheckView) MarshalJSON() ([]byte, error) {
	type wire CheckView
	out := wire(c)
	if c.roleHidden {
		return json.Marshal(struct {
			wire
			Role string `json:"role,omitempty"`
		}{wire: out})
	}
	return json.Marshal(out)
}

// CheckWakeView is what woke a production check's latest look: Kind names the cause (`merge` for
// the look the close opens, `check wake` for one the checking agent's own wake_at or the retry of
// a look nobody reported starts, and `bound` for the last look; a check whose look was woken
// before the daemon stopped reading production can hold one of the causes that are gone), Detail
// the cause's own detail — for `check wake`, the summary the agent's report gave or the retry's
// own words — and At when.
type CheckWakeView struct {
	Kind   string    `json:"kind"`
	Detail string    `json:"detail"`
	At     time.Time `json:"at"`
}

// MergeWaitView is what an issue's review round waits on from GitHub. It is present only while
// the round waits on GitHub's merge state for the pull request's head, which is one rule the
// daemon reads everywhere (classify.RoundWaitsOnMergeState, over the issue, its reviewer's row
// and its open pull request): a reviewer's approval stands on the head the pull request is at,
// and the merge state the record holds for that head is not one the issue may advance on. The
// engine reads that same rule to decide whether to read GitHub for the round, so the object is
// on the view exactly for the rounds the daemon is reading for.
//
// It stands for the round waiting for a first answer and for the stuck round alike — both wait on
// GitHub's next answer about the same head — and ToldHead with ToldState say what the architect and
// the reviewer were last told of for it. The reading it is here for is the approval that stands for
// days while GitHub holds the head on a state the issue may not advance on: the merge state alone
// is on the pull request's view, but not when it was read, nor what the round's own wait is.
type MergeWaitView struct {
	// WaitsOn is the head the round waits on, the pull request's current head: the head the
	// approval stands on, and the head GitHub's answer is about.
	WaitsOn string `json:"waitsOn"`
	// MergeState is the merge state the record holds for that head
	// (record.PullRequest.MergeState), in GitHub's own spelling — `blocked`, `behind`, `draft`,
	// `dirty`, `unknown`. It is absent while the record holds no state for this head: beside no
	// StateReadAt the record holds no read of this head, and beside a StateReadAt it holds a read
	// whose answer carried no state (record.PullRequest.StateReadAt says when each is the case).
	MergeState string `json:"mergeState,omitempty"`
	// StateReadAt is record.PullRequest.StateReadAt, the moment GitHub's last answer about this
	// head was in hand, a confirming answer included; that field's doc says who stamps it, what
	// clears it and what its zero means. It is absent rather than zero when the record holds none,
	// so a reader never takes a read at the zero instant for a time; absent beside a recorded
	// MergeState, the record holds a state with no read time.
	StateReadAt *time.Time `json:"stateReadAt,omitempty"`
	// HeadUpdatedAt is the record's HeadUpdatedAt, the newest `updated_at` GitHub gave among the
	// pull request's lifecycle observations: a reopen at the same head moves it, and a push whose
	// event carried no clock does not raise it. Absent when it is zero.
	HeadUpdatedAt *time.Time `json:"headUpdatedAt,omitempty"`
	// CheckRuns counts the fence's runs stamped with the current head
	// (record.PullRequest.CheckRuns, record.AttemptRun.Head): the runs a CI settlement has applied
	// for this head. The listener settles a head only once every check it has seen there is
	// terminal, so the count is 0 until CI on the head has settled, and 0 is no evidence of what
	// GitHub holds: a head whose CI is still running, a head GitHub ran no check on, and a head
	// whose runs all concluded with their settlement not yet arrived all read 0, so a reader reads
	// the head's runs and their status on GitHub before acting on it. It is written whatever its
	// value, so 0 is that reading and not a gap.
	CheckRuns int `json:"checkRuns"`
	// ToldHead and ToldState are the reviewer's record.ReviewDecision.ToldStuckHead and
	// ToldStuckState, the marks workflow's tellStuckMergeState leaves once the architect and the
	// reviewer have been told of this round. They name the head and state the reviewer's decision
	// last records as told, whatever the record holds of the merge state and the read time now,
	// and a later answer may have moved past them; they are empty when that decision records none.
	ToldHead  string `json:"toldHead,omitempty"`
	ToldState string `json:"toldState,omitempty"`
}

// PendingStatusWrite is a Dispatch-status effect the outbox has not finished, due now or backing off
// after a failed attempt: NextAt is the earliest it can run, and Attempts and LastError say why it
// is still pending. An issue's writes run in the order they were made, so a write waits behind an
// older unfinished one for the same issue, which is listed too; the list runs oldest first, so it
// shows each issue's writes in that order. The payload is intentionally opaque at this boundary:
// the workflow owns its exact effect shape.
type PendingStatusWrite struct {
	Issue     string          `json:"issue"`
	Payload   json.RawMessage `json:"payload"`
	Attempts  int             `json:"attempts"`
	NextAt    time.Time       `json:"nextAt"`
	LastError string          `json:"lastError,omitempty"`
}

// HeldOutboxRow is a due lifecycle effect its issue's lifecycle lane cannot run yet, because
// another lifecycle row of the issue is running: the lane runs an issue's lifecycle rows one at a
// time, in the order they were queued, so a start, a suspend or a workspace removal waits while an
// earlier one of its issue is under a live lease. WaitedSeconds counts from the moment the row
// became due (its next_at), so a retried row's earlier backoffs are not counted as waiting on its
// sibling; WaitsOn is the id of the running row — or, for a role's start fenced behind its issue's
// branch row, that branch row while it runs.
type HeldOutboxRow struct {
	ID            int64  `json:"id"`
	Kind          string `json:"kind"`
	Issue         string `json:"issue"`
	WaitedSeconds int64  `json:"waitedSeconds"`
	WaitsOn       int64  `json:"waitsOn"`
}

// StrandedClaim is one claim nothing will wake — a worker of its issue's phase, or its tree's
// architect, in a tree that runs — named by its issue, its role and its state; the issue's own
// entry under `issues` carries the rest. Its state, its role and who suspended it say the move
// that brings it back (Move), and that suspender is no field of it: every plugin parses this
// body with the schema of the contract it was built at, and a session whose plugin predates
// INFRA-1048 refuses the whole state over a key it does not know — a daemon that relaunches no
// stale session (spec R10) would break every such pod the moment a claim is stranded. A plugin
// built after it strips the key instead, which loses the field rather than the state, and the
// drift gate in packages/contracts names it at the next golden write. It is served on the
// operator claim routes, which no plugin calls (OperatorClaim.SuspendedBy), so a reader hands
// Move the suspender it holds: the daemon's own boot the claim's (SuspendersOf), `legion state`
// the operator claim list's.
type StrandedClaim struct {
	Issue string     `json:"issue"`
	Role  claim.Role `json:"role"`
	State string     `json:"state"`
}

// Suspenders is who suspended each claim, by the key its issue and role make: the fact a
// stranded claim's move turns on, which the state body does not carry.
type Suspenders map[string]string

// SuspendersOf is who suspended each suspended claim of stranded, as the daemon's own boot reads
// it from the claims themselves. A failed claim carries no suspension.
func SuspendersOf(stranded []supervise.Claim) Suspenders {
	by := make(Suspenders, len(stranded))
	for _, c := range stranded {
		if c.State == supervise.StateSuspended {
			by[strandedKey(c.Issue, c.Role)] = string(c.SuspendedBy)
		}
	}
	return by
}

// SuspendersOfOperatorClaims is who suspended each claim of the operator claim list, the one
// surface that serves it (OperatorClaim.SuspendedBy): how a reader off the daemon, `legion
// state`, names the move of a stranded claim.
func SuspendersOfOperatorClaims(claims []OperatorClaim) Suspenders {
	by := make(Suspenders, len(claims))
	for _, c := range claims {
		by[strandedKey(c.Issue, c.Role)] = c.SuspendedBy
	}
	return by
}

// Of is who suspended c, "" when nobody did or when this lookup does not name it.
func (s Suspenders) Of(c StrandedClaim) string {
	return s[strandedKey(c.Issue, c.Role)]
}

// strandedKey names one claim of a tree in both lookups: an issue runs one claim of a role.
func strandedKey(issue string, role claim.Role) string {
	return issue + " " + string(role)
}

// StrandedMove is the move that brings a stranded claim back (StrandedClaim.Move). Its value is the
// key the boot's `claims nothing will wake` log line lists the claim under.
type StrandedMove string

const (
	StrandedResume           StrandedMove = "resume"
	StrandedSuspendedWorkers StrandedMove = "suspendedWorkers"
	StrandedReleasedNoResume StrandedMove = "releasedNoResume"
	StrandedRetry            StrandedMove = "retry"
	StrandedWorkflowStart    StrandedMove = "needsWorkflowStart"
)

// StrandedMoves is every move, in the order the boot's log line and `legion state` list them.
func StrandedMoves() []StrandedMove {
	return []StrandedMove{StrandedResume, StrandedSuspendedWorkers, StrandedReleasedNoResume, StrandedRetry, StrandedWorkflowStart}
}

// Move is the move that brings c back, given who suspended it (Suspenders.Of, "" for a claim
// nobody suspended or whose suspender the caller cannot read): the one statement of it that the
// boot's log line and `legion state` both group by:
//
//   - StrandedReleasedNoResume, a claim whose idle pod the daemon released and whose wake never
//     brought it back (workflow.Stranded's ten-minute rule): the pod and its disk are gone, so
//     the move is the operator's reading of why the replacement pod never took a turn, not a
//     resume of the claim — a released claim resumes on its next delivery, and the wake that
//     should have resumed it has already been taken.
//   - StrandedResume, a suspended architect: the operator's resume (`legion claims resume`), which
//     a catch-up follows.
//   - StrandedSuspendedWorkers, a suspended phase worker: the move its claim's suspendedBy calls
//     for (the operator claim view): the boot's start once it is marked the daemon's when it was
//     suspended before 0038, the operator's resume when an operator suspended it and it kept its
//     task or its phase start waits, otherwise the operator's delivery of its phase's resume task.
//   - StrandedRetry, a failed architect: the operator's retry (`legion claims retry`), which
//     relaunches its session with fresh budgets, or a new one once supervise's
//     Machine.forgetSession has dropped it, and a catch-up follows.
//   - StrandedWorkflowStart, a failed phase worker: the retry of its held phase — its architect's
//     retry_or_escalate, or the operator's retry (`legion claims retry`, which applies the same
//     retry) — since a failed claim ignores resume and deliver.
//   - StrandedWorkflowStart, a retired claim, whatever its role: its machine ignores resume and
//     deliver, and the operator's retry (`legion claims retry`) reaches its agent as it reaches a
//     failed one (supervise's askedRetry), but the move named is a workflow start. A start of
//     its phase sends it the retry the daemon's own start executor makes of a retired claim, so
//     the move is the act that queues such a start: the architect's retry_or_escalate of a held
//     phase, a transition into the phase, or the tree's close and re-admission for an architect,
//     whose tree's admission is the only workflow start of it.
//
// The retired case is read before every other, because a claim released and then retired keeps
// `suspendedBy: released` on its row and SuspendersOfOperatorClaims copies that value whatever the
// state: read as released, it would name a pod coming back from a wake, and nothing is coming
// back. For the same reason the released case asks for the suspended state itself rather than for
// anything that has not failed.
func (c StrandedClaim) Move(suspendedBy string) StrandedMove {
	state := supervise.ClaimState(c.State)
	switch {
	case state == supervise.StateRetired:
		return StrandedWorkflowStart
	case state == supervise.StateSuspended && suspendedBy == string(supervise.SuspendedByReleased):
		return StrandedReleasedNoResume
	case state == supervise.StateFailed && c.Role == claim.RoleArchitect:
		return StrandedRetry
	case state == supervise.StateFailed:
		return StrandedWorkflowStart
	case c.Role == claim.RoleArchitect:
		return StrandedResume
	default:
		return StrandedSuspendedWorkers
	}
}

// StrandedClaimsOf is stranded as the state shows it, claim for claim.
func StrandedClaimsOf(stranded []supervise.Claim) []StrandedClaim {
	claims := make([]StrandedClaim, len(stranded))
	for i, c := range stranded {
		claims[i] = StrandedClaim{Issue: c.Issue, Role: c.Role, State: string(c.State)}
	}
	return claims
}

// StrandedByMove is each stranded claim named `<issue> <role>`, grouped by its Move under
// suspended, each group in stranded's order; every move has a group, empty when no claim takes
// it.
func StrandedByMove(stranded []StrandedClaim, suspended Suspenders) map[StrandedMove][]string {
	grouped := make(map[StrandedMove][]string, len(StrandedMoves()))
	for _, move := range StrandedMoves() {
		grouped[move] = []string{}
	}
	for _, c := range stranded {
		move := c.Move(suspended.Of(c))
		grouped[move] = append(grouped[move], strandedKey(c.Issue, c.Role))
	}
	return grouped
}

// WakeWaiting is one wake the daemon's pacing holds until its turn, as the state names it
// (State.WakesWaiting): the claim it will wake, that claim's issue and role, what kind of wake it
// is, and the pacing's estimate, at the read, of the moment it lets the wake out, as its queues
// stand. A waiting wake holds a place in a queue and no moment of its own. A change to the queues
// or to the pace can move that moment earlier or later, so two reads can name two moments: for
// example, a wake ahead of it in its own queue that leaves moves it earlier, and a wake that joins
// and is let out ahead of it moves it later. The kinds are the three lanes the daemon paces,
// declared once where the machines take their places (supervise.WakeKind) and each named on the
// wire as the line that wake writes names it (supervise's wakeRan, the outbox's):
//
//   - `launch`, a role process the daemon is about to start, held by the claim's machine;
//   - `plugin-refresh`, the relaunch of a process whose plugin speaks an earlier contract than
//     this daemon's, held by the claim's machine too;
//   - `catch-up`, the notice a start writes to an architect already running in place of a launch,
//     which waits on its own outbox row rather than in a machine.
//
// A launch the daemon holds out of the pacing because its claim's launches failed
// launch_failure_limit times within the hour (supervise.WakeLaunchHeld) is no wake of these: it
// holds no place and takes no turn, so the state lists none (PacedWakes), and its claim's view
// names it, due at the moment the hold ends (WakeView).
//
// The project controller's own claim is exempt from the pacing and never waits, so it never
// appears. A wake over a claim whose process still runs appears like any other: it is a wake the
// queue holds, whatever the claim does meanwhile.
type WakeWaiting struct {
	Claim claim.Token        `json:"claim"`
	Issue string             `json:"issue"`
	Role  claim.Role         `json:"role"`
	Kind  supervise.WakeKind `json:"kind"`
	DueAt time.Time          `json:"dueAt"`
}

// WakesWaitingOf is every wake a claim waits on, from both of the places one can wait, in claim
// order: held are the wakes the daemon's machines hold in memory, each as its machine last
// published it (supervise.Machine.WaitingWake) — the launches and the refresh relaunches the
// pacing holds, and the launches held out of it for their claims' failed launches — and queued
// are the wakes that wait on a durable row, which the caller composes from the store — today the
// paced catch-ups (daemon's pacedCatchUps). The two are merged here rather than at either source
// so that one read of the state is one ordered list, whichever lane is holding a wave back: an
// operator or a controller asking whether a wave is still running must not have to know which
// lane each wake of it is in. Each claim's view names its own claim's wake from this list
// (ClaimWakes), and the state's `wakesWaiting` is the part of it the pacing holds (PacedWakes).
//
// The machines are read as the operator's claim listing and the capability report read theirs: a
// reader of every claim never waits on the decision in flight, and reading the wake from the
// published view rather than from a claim's stored state leaves what every other reader of that
// state makes of it untouched. Outside a wave nothing waits, so nothing is allocated while both
// sides are empty; the state's own marshalling is what keeps the empty list an array on the wire
// (State.MarshalJSON). The sort is stable, so two wakes of one claim — a row and a machine's, or
// two rows — keep the order their sources gave them.
func WakesWaitingOf(held []supervise.WaitingWake, queued []WakeWaiting) []WakeWaiting {
	var wakes []WakeWaiting
	for _, w := range held {
		wakes = append(wakes, WakeWaiting{Claim: w.Claim, Issue: w.Issue, Role: w.Role, Kind: w.Kind, DueAt: w.At})
	}
	wakes = append(wakes, queued...)
	slices.SortStableFunc(wakes, func(a, b WakeWaiting) int { return cmp.Compare(a.Claim, b.Claim) })
	return wakes
}

// PacedWakes is wakes less every launch the daemon holds out of the pacing for its claim's failed
// launches (supervise.WakeLaunchHeld): the state's `wakesWaiting`, every wake the pacing holds
// until its turn. A held launch takes no turn and waits for a moment of its own, the hold's end, so
// a role that fails at every start would keep the list from ever emptying, and an empty list is
// what says a wave has gone out; its claim's view names it instead (ClaimWakes). wakes is answered
// as it stands where it holds no held launch, which is every moment outside a hold, so nothing is
// allocated then.
func PacedWakes(wakes []WakeWaiting) []WakeWaiting {
	heldOut := func(w WakeWaiting) bool { return w.Kind == supervise.WakeLaunchHeld }
	if !slices.ContainsFunc(wakes, heldOut) {
		return wakes
	}
	return slices.DeleteFunc(slices.Clone(wakes), heldOut)
}

// ObservedState is the observed view of the state route, the body of
// `GET /legion/v1/state?view=observed` (stateSeqContract's entry): what Dispatch reads of a daemon
// and nothing more. Daemon, Settings and Admission are the full state's own blocks, read in the
// same kind of repeatable-read snapshot: the same DaemonInfo, stateSeq, stateId and stateRun
// included, the same settings, and the same admission block, unfiltered and in the same order, but
// for one key: `slots`, the slots reading (Admission.Slots), which only the full state serves,
// since it is for `legion state` alone and reading it costs the holders' claims and the stranded
// judgement. Issues lists every issue the full state lists, and each carries only the members
// Dispatch observes (ObservedIssue). The route serves it at the caller's contract (shaping.go's
// observedFor).
type ObservedState struct {
	Daemon    DaemonInfo               `json:"daemon"`
	Settings  Settings                 `json:"settings"`
	Admission Admission                `json:"admission"`
	Issues    map[string]ObservedIssue `json:"issues"`
}

// MarshalJSON keeps `issues` an object on the wire for a state that lists no issue.
func (s ObservedState) MarshalJSON() ([]byte, error) {
	type wire ObservedState
	out := wire(s)
	if out.Issues == nil {
		out.Issues = map[string]ObservedIssue{}
	}
	return json.Marshal(out)
}

// ObservedIssue is one issue of the observed view: the members of the full view's issue (Issue) that
// Dispatch observes, each spelled and valued as the full view spells and values it. Tree, Slot,
// WaitingOn, StepRole and Architect are absent where the full view leaves them absent, and Workers
// is absent where the full view's `workers` is empty. The full view's other members are not
// served.
type ObservedIssue struct {
	Key       string                        `json:"key"`
	Phase     phase.Phase                   `json:"phase"`
	StepRole  string                        `json:"stepRole,omitempty"`
	Tree      string                        `json:"tree,omitempty"`
	Slot      *ObservedSlot                 `json:"slot,omitempty"`
	WaitingOn *WaitingOnView                `json:"waitingOn,omitempty"`
	Architect *ObservedClaim                `json:"architect,omitempty"`
	Workers   map[claim.Role]ObservedWorker `json:"workers,omitempty"`
}

// ObservedSlot is the admission slot of an issue as the observed view shows it: its index (the full
// view's SlotView.Index) and nothing else.
type ObservedSlot struct {
	Index int `json:"index"`
}

// ObservedClaim is a claim as the observed view shows it: the state of the full view's claim
// (ClaimView.State) and nothing else.
type ObservedClaim struct {
	State string `json:"state"`
}

// ObservedWorker is one entry of an observed issue's `workers`: the claim of the full view's entry
// (PhaseView.Claim), as the observed view shows a claim.
type ObservedWorker struct {
	Claim ObservedClaim `json:"claim"`
}

// observedOf is state's observed view, issue for issue: each member Dispatch observes, as the full
// view serves it, and the full view's daemon block, settings and admission block, the last but for
// its slots reading (Admission.Slots), which only the full view serves. It is the one reading of
// which members of the full view the observed view carries: the route serves the observed view
// through it (shaping.go's observedFor), and the observed view's golden is written through it
// (TestObservedStateGolden).
func observedOf(state State) ObservedState {
	admission := state.Admission
	admission.Slots = nil
	observed := ObservedState{Daemon: state.Daemon, Settings: state.Settings, Admission: admission,
		Issues: make(map[string]ObservedIssue, len(state.Issues))}
	for key, issue := range state.Issues {
		view := ObservedIssue{Key: issue.Key, Phase: issue.Phase, StepRole: issue.StepRole, Tree: issue.Tree, WaitingOn: issue.WaitingOn}
		if issue.Slot != nil {
			view.Slot = &ObservedSlot{Index: issue.Slot.Index}
		}
		if issue.Architect != nil {
			view.Architect = &ObservedClaim{State: issue.Architect.State}
		}
		if len(issue.Workers) > 0 {
			view.Workers = make(map[claim.Role]ObservedWorker, len(issue.Workers))
			for role, worker := range issue.Workers {
				view.Workers[role] = ObservedWorker{Claim: ObservedClaim{State: worker.Claim.State}}
			}
		}
		observed.Issues[key] = view
	}
	return observed
}

// WakeView is the wake one claim waits on, as that claim's view names it (ClaimView.Wake): what
// kind of wake it is and when it runs. For a wake the pacing holds that is the pacing's estimate,
// at the read, of the moment it lets the wake out (WakeWaiting says how that moment moves), and
// the claim, its issue and its role are the view's own, so the entry here is the rest of the
// state's own `wakesWaiting` row (WakeWaiting) and reports the same wake. For a launch held out of
// the pacing for the claim's failed launches, kind `launch-held`, it is the moment the hold ends,
// and no row of `wakesWaiting` names it (PacedWakes). A claim view that carries this and whose
// state is `queued` or `suspended` is a process the daemon has still to start, which is the
// reading a reader of `updateState` alone cannot reach.
type WakeView struct {
	Kind  supervise.WakeKind `json:"kind"`
	DueAt time.Time          `json:"dueAt"`
}

// ClaimWakes is the wake each claim's view carries, by claim, read from the one list of every wake
// a claim waits on (WakesWaitingOf): both lanes of the pacing, so a claim view answers the same
// wake its row under `wakesWaiting` answers, whichever lane holds it, and a launch held out of the
// pacing, which no row names (PacedWakes).
//
// One claim can hold two wakes — a machine's and a row's, or two rows — and the first of them in
// that list is the one its view carries. WakesWaitingOf sorts by claim and leaves the order of
// one claim's wakes as its sources gave it, so the machine's wake comes before a row's. Nothing
// is allocated where no wake waits, which is every moment outside a wave.
func ClaimWakes(wakes []WakeWaiting) map[claim.Token]WakeView {
	if len(wakes) == 0 {
		return nil
	}
	views := make(map[claim.Token]WakeView, len(wakes))
	for _, wake := range wakes {
		if _, held := views[wake.Claim]; held {
			continue
		}
		views[wake.Claim] = WakeView{Kind: wake.Kind, DueAt: wake.DueAt}
	}
	return views
}

// StateSource maps the daemon's durable and live facts through the transaction the state route
// owns. It does not commit it: the route can refuse one failed projection without publishing a
// partial snapshot. State answers the project's claims beside the state, the ones it read through
// that transaction to build the claim views, so the route decides what the caller's plugin reads
// (shaping.go's stateFor) from the claims of the snapshot it serves, rather than reading the
// table a second time at another moment.
//
// ObservedState answers, through the same transaction, the part of the state that the observed
// view reads (observedOf), and reads only what that part needs (internal/projection's Observe says
// what it reads and what it leaves empty). The route serves the observed view of that State
// (shaping.go's observedFor). It answers the project's claims beside it for the same reason as
// State, so the view is cut to the caller's contract from the claims of the snapshot it serves.
type StateSource interface {
	State(ctx context.Context, tx pgx.Tx) (State, []supervise.Claim, error)
	ObservedState(ctx context.Context, tx pgx.Tx) (State, []supervise.Claim, error)
}
