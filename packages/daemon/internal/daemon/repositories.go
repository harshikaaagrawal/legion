package daemon

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/bootprobe"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/dispatch"
	"github.com/sjawhar/legion/daemon/internal/ghbranch"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/runtime/sandbox"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// repositories is what the daemon knows of the repositories its project works in: GitHub's answers
// for each name it was read under (repositoryEntry), Dispatch's answer of its webhook App on it,
// and the repositories the project's live records name (live). An issue's repository is Dispatch's
// resolution of that issue (intake.DispatchIssue.ResolvedRepo), and a project works in each
// repository both role Apps are installed on, so nothing here decides which repository an issue
// names: it holds what GitHub answered for the names the daemon has prepared — an admission's
// (prepareRead), the refresher's at its start and while an answer is bad (prepareLive, readPairs),
// a launch's (issueLaunchRepository) and a correction's (correctionReads) — which the admission of
// the next issue on a name (lookup), the rename rule (serving, servesRepository) and legion state
// (view) read. Readers take the read lock and writers the write lock, and nothing that holds
// either calls out.
type repositories struct {
	project string
	// renames is the deployment's repository equivalence (`repository_renames`,
	// config.Config.RepositoryRenames): a configured pair's two names are one repository wherever
	// a name is looked up (lookup), so an issue Dispatch resolves to the repository as it was is
	// recorded on the one it moved to, and the rename rule (serving) maps a recorded name to the
	// one GitHub holds it under now. The zero value answers as a comparison without case does,
	// while the deployment configures none.
	renames ghrepo.Renames

	mu sync.RWMutex
	// entries is GitHub's answers for each name a preparation read, by its lowercased
	// <owner>/<name> (repositoryEntry): one entry per repository, whose reads happen once however
	// many issues name it, since an issue on a name an entry records is recorded from that entry
	// (lookup) and reads GitHub no further.
	//
	// An entry is never dropped, and the reason is the spec's own rule rather than any cost a
	// sweep would carry: the facts that record an issue are kept once the issue is recorded, and a
	// refusal decides no later preparation (dispatch://INFRA-2543/spec, "Reading a fact at the
	// moment of acting on it"). An entry's recorded read is the first of those two, the name and
	// the default branch the issues on it are recorded with; the answers beside it are what legion
	// state and the rename rule read, and a name a role App is not installed on is read again at
	// every preparation of an issue on it, since only a recorded read decides an admission.
	//
	// What that costs is one case, and it is written here rather than left to a reader to find:
	// after a role App is uninstalled from a repository an entry records issues on, an issue on
	// that repository is still admitted — until the process starts again and builds the entries
	// from the preparations that follow it — and GitHub then refuses its roles' requests on that
	// repository, though a public repository may still be read. A stale entry decides admission
	// alone and never what a token reaches. Every build of a role's gh bundle reads again the
	// owners its App is installed on and fails closed on a read that fails
	// (internal/appauth/credential.go, "The owners the App is installed on are read at every
	// bundle (source's InstalledOwners, through installedLayout) … failing closed is this rule's
	// whole point"); the bundle's directories are built from that answer and from the rename rule
	// (servesRepository). So the cost is that admission, and what the roles meet next depends on
	// what was uninstalled. The entry's read is per repository (appauth's GET
	// /repos/{owner}/{repo}/installation) and a role's mint is per owner (Manager.Token), so an
	// App taken off ONE repository of a selected-repositories installation still mints for that
	// owner, the bundle builds, and GitHub refuses the roles' requests on that repository. An App
	// taken off the WHOLE account leaves that owner's cached lease in use until its expiry is no
	// more than appauth's refreshWindow away (Manager.lease), and the default directory cannot be
	// left out, so the bundles built in that time succeed and hold a token GitHub would no longer
	// mint; the first build that mints that owner for real fails, naming that owner and GitHub's
	// answer for it (mintBundle returns the named failure of the default owner rather than leaving
	// it out). runtime.ErrNoGitHubOwner is neither case: it is the App installed nowhere at all,
	// which an issue that has a repository never reaches, since bundleDirs always holds a directory
	// for that repository's own owner. No token reaches a repository because of any of it.
	entries map[string]*repositoryEntry
	// live is each repository a live issue record of the project names, by its lowercased
	// <owner>/<name>, as the record keeps GitHub's spelling of it (record.Issue.GitHubRepo): what
	// the refresher reads again while its answer is bad (badLive) and what a read of the live
	// records compares with the set before it (uncheckedLive). It is read from the records where
	// the repository caches' set is, at the boot and at every read of the live records
	// (workflowRuntime.refreshCacheRepositories), and added to at each recording (hearRecorded).
	// legion state does not read it: the state lists the repositories of its own read of the
	// records (view), so its list and its issues come from one snapshot. It is not kept in the
	// entries: a restart empties them while the records still name the repositories their trees
	// work in, and an entry holds a read for the repository of an issue Legion never records.
	live map[string]ghrepo.Repository
}

// repositoryEntry is what GitHub, and Dispatch of its webhook App, last answered for one name.
// Each answer is kept in the entry of the name it was read under: a read under a configured
// pair's `to` fills the `to`'s entry and never the `from`'s, so whether the rename rule serves
// the `from` is read from what GitHub answered for the `from` itself (servesRepository).
//
// appInstallations is each role App's installation on the name, from the last read of it GitHub
// answered: a later read that does not answer keeps them, so one failed read never turns a served
// name into an unserved one. readError is why GitHub's last read under the name did not answer
// for it — a refusal such as a 404 of the read of its name, or a read that did not answer at all
// — and "" once a preparation's every read answered. webhookApp is why Dispatch's webhook App is
// not known to be installed on the name (checkWebhookApp), "" when Dispatch answered that it is or
// was never asked, which webhookChecked tells apart.
//
// recorded is GitHub's spelling and default branch of the repository an issue that resolves to
// this name is recorded on, the zero value until a preparation found both role Apps installed and
// GitHub named the repository (recordRepository): the name's own read, GitHub's own name for it
// where GitHub renamed it (a 301 the read follows), or a configured pair's other name where both
// Apps answered not installed on this one and installed on that one (prepareRead).
type repositoryEntry struct {
	appInstallations
	readError      string
	webhookApp     string
	webhookChecked bool
	recorded       ghbranch.Repository
}

// appInstallation is GitHub's answer of one role App's installation on one name: answered once a
// read of it answered, and installed what that read answered.
type appInstallation struct{ answered, installed bool }

// appInstallations is each role App's installation on one name, the one shape of GitHub's answer
// there: what one preparation's reads of the name answered (readInstallations), and what an entry
// keeps of the last answer of each (repositoryEntry, keepRead).
type appInstallations struct{ implement, review appInstallation }

// of is role's answer in a.
func (a *appInstallations) of(role appauth.AppRole) *appInstallation {
	if role == appauth.Review {
		return &a.review
	}
	return &a.implement
}

// answered is whether GitHub answered both role Apps' installation reads of the name.
func (a appInstallations) answered() bool { return a.implement.answered && a.review.answered }

// served is whether GitHub answered that both role Apps are installed on the name.
func (a appInstallations) served() bool {
	return a.answered() && a.implement.installed && a.review.installed
}

// missing is each role App GitHub answered is not installed on the name, in appauth.Roles order.
func (a appInstallations) missing() []appauth.AppRole {
	var missing []appauth.AppRole
	for _, role := range appauth.Roles {
		if answer := *a.of(role); answer.answered && !answer.installed {
			missing = append(missing, role)
		}
	}
	return missing
}

func newRepositories(project string, renames ghrepo.Renames) *repositories {
	return &repositories{project: project, renames: renames, entries: map[string]*repositoryEntry{}, live: map[string]ghrepo.Repository{}}
}

// entry is key's entry, a lowercased <owner>/<name>, made empty where none is held. Its caller
// holds the write lock.
func (r *repositories) entry(key string) *repositoryEntry {
	key = strings.ToLower(key)
	held := r.entries[key]
	if held == nil {
		held = &repositoryEntry{}
		r.entries[key] = held
	}
	return held
}

// entryOf is a copy of the entry repo's name holds, compared without case, and the zero entry
// where none is held: what GitHub last answered for one name, as the rename pass reads it of a
// configured pair's two names (renameTransfer).
func (r *repositories) entryOf(repo string) repositoryEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if held := r.entries[strings.ToLower(repo)]; held != nil {
		return *held
	}
	return repositoryEntry{}
}

// serving is the repository GitHub holds a recorded one under now (ghrepo.Renames.Serving): the
// other name of its configured pair exactly when the recorded name is that pair's `from`, the
// pair's `to` is served and its `from` is not (servesLocked); every other recorded name, the
// pair's `to` among them, is answered unchanged. It is the one rule every GitHub call the daemon
// makes for a recorded tree reads — the owner its App token is minted for and, where the call is
// a REST write or a GraphQL query, the repository it addresses — since a record keeps the name it
// was written under until this release's one-time rename pass writes the pair's `to` over it
// (renamePass), while GitHub, after a transfer, holds the repository under the other name, on the
// other owner's installation.
//
// What the rule asks the entries is whether each of the pair's two names is served, one map
// lookup apiece, and never whether any repository of their owners is; ghrepo.Renames.Serving is
// where why that is the question stands.
//
// A nil repository state — a test that builds an outbox or a workflow without one — serves every
// recorded repository under its own name, as a deployment that configures no rename does.
func (r *repositories) serving(recorded ghrepo.Repository) ghrepo.Repository {
	if r == nil {
		return recorded
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.renames.Serving(recorded, r.servesLocked)
}

// same is whether a and b name one repository: the same name, compared without case as GitHub
// compares names, or the two names of a configured rename (ghrepo.Renames.Same). A nil repository
// state compares without case alone.
func (r *repositories) same(a, b string) bool {
	if r == nil {
		return strings.EqualFold(a, b)
	}
	return r.renames.Same(a, b)
}

// left is whether an issue whose record names now has left the repository from, read through the
// deployment's renames (ghrepo.Renames.Left): both names there, and not one repository by same. A
// nil repository state compares without case alone, as same does.
func (r *repositories) left(from, now string) bool {
	if r == nil {
		return ghrepo.Renames{}.Left(from, now)
	}
	return r.renames.Left(from, now)
}

// servesRepository is the rename rule's one question of a repository — is repo served — as every
// site of the rule asks it: serving, and the gh bundles' owner aliases and pairs
// (appauth.GitHubCredential, ControllerCredential, GitHubDirs, which the daemon hands this method
// as their `served`). It answers from repo's own entry under the read lock, with no I/O
// (servesLocked). A nil repository state serves nothing.
func (r *repositories) servesRepository(repo ghrepo.Repository) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.servesLocked(repo)
}

// servesLocked is servesRepository for a caller that holds the read lock: whether GitHub answered
// that both role Apps are installed on repo, read from repo's own entry, one map lookup by its
// lowercased <owner>/<name>, however many times a pair asks. Until GitHub has answered both reads
// of a name a configured pair holds, the pair's `to` is served and its `from` is not, which is the
// claim the operator configured: a read that failed at boot must not send every tree on the old
// name to the old owner's installation (api/handoff_rename_test.go records the outage of
// 2026-11-06). Once GitHub has answered, a later read that does not answer keeps the last answer
// (keepRead). A name no pair holds is served exactly once GitHub answered both Apps installed,
// which the rule never asks of it.
func (r *repositories) servesLocked(repo ghrepo.Repository) bool {
	if held := r.entries[strings.ToLower(repo.String())]; held != nil && held.answered() {
		return held.served()
	}
	if _, moved := r.renames.MovedTo(repo); moved {
		return false
	}
	_, paired := r.renames.Partner(repo.String())
	return paired
}

// lookup is the repository an issue that resolves to resolved, in any spelling, is recorded on —
// GitHub's spelling and its default branch, as the preparation that found both role Apps installed
// read them (recordRepository) — and whether the entries hold one. It reads the entries alone,
// under the name resolved carries and then the other name of the configured pair that names it
// (ghrepo.Under), so an issue resolved to the repository as it was is recorded on the one GitHub
// holds now, under one name: Resolution.Repo and Resolution.GitHubRepo agree, as a record demands
// (record.Store.PutIssue). A name no preparation has recorded a read for answers false: the
// preparation of an issue admission would record on it reads GitHub (prepareRead), or, in the
// boot's listing, leaves it for the recovery to read (leaveForRecovery), and the issue is
// recorded or refused on what GitHub says then.
func (r *repositories) lookup(resolved string) (ghbranch.Repository, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	// Each read is a map lookup under the lock already held, so it fails for no reason and its
	// error is always nil; ghrepo.Under holds the order the two names are read in.
	read, _ := ghrepo.Under(r.renames, resolved, func(name string) (ghbranch.Repository, error) {
		if held := r.entries[strings.ToLower(name)]; held != nil {
			return held.recorded, nil
		}
		return ghbranch.Repository{}, nil
	})
	return read, read != (ghbranch.Repository{})
}

// recordRepository keeps read, GitHub's spelling of a repository both role Apps answered installed
// on and its default branch, as what an issue that resolves to asked is recorded on, so that one
// repository is read once however many issues name it. The preparation that read it calls this
// before the issue's fact is applied, and the apply reads it back through lookup, which performs
// no I/O (workflowRuntime.ResolveRepository).
//
// asked is the name the issue resolves to and asks for again at its apply and at every later
// preparation. Where GitHub answered under another name — the 301 of a repository GitHub renamed,
// which the read follows, or a configured pair's other name, which both Apps answered installed
// on where neither is on asked (prepareRead) — the read is kept under that name too, so either
// name finds it: one repository's one read, reached by either name.
func (r *repositories) recordRepository(asked string, read ghbranch.Repository) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entry(read.Name.String()).recorded = read
	if !strings.EqualFold(asked, read.Name.String()) {
		r.entry(asked).recorded = read
	}
}

// keepRead keeps what one preparation read under name in name's entry, in one write (prepareName):
// each role App's answer in apps where its read answered, the last answer kept where it did not,
// and why the preparation's reads did not answer for the name (readError, "" once every read it
// made answered). It reports whether what the entry says of the Apps or of the read changed, so a
// bad answer is logged once and not at every read again.
func (r *repositories) keepRead(name ghrepo.Repository, apps appInstallations, readError string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	held := r.entry(name.String())
	before := *held
	for _, role := range appauth.Roles {
		if answer := *apps.of(role); answer.answered {
			*held.of(role) = answer
		}
	}
	held.readError = readError
	return held.appInstallations != before.appInstallations || held.readError != before.readError
}

// keepWebhookAnswer keeps gap, Dispatch's answer of its webhook App check (checkWebhookApp) for
// repo, in place of the answer last kept for it: "", Dispatch answering that its App is
// installed, keeps none.
func (r *repositories) keepWebhookAnswer(repo ghrepo.Repository, gap string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	held := r.entry(repo.String())
	held.webhookApp, held.webhookChecked = gap, true
}

// servedEntryLocked is the name the rename rule serves repo under (ghrepo.Renames.Serving) and that
// name's entry, nil where none is held, for a caller that holds the read lock.
func (r *repositories) servedEntryLocked(repo ghrepo.Repository) (ghrepo.Repository, *repositoryEntry) {
	served := r.renames.Serving(repo, r.servesLocked)
	return served, r.entries[strings.ToLower(served.String())]
}

// setLive replaces the repositories the project's live issue records name (live) with repos, by
// their lowercased <owner>/<name>, as a read of the records found them. The set owns repos from
// here on.
func (r *repositories) setLive(repos map[string]ghrepo.Repository) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live = repos
}

// addLive adds repo to the repositories the project's live issue records name (live), for a
// record that first names it between two reads of the records. One the set already holds keeps
// the spelling it has.
func (r *repositories) addLive(repo ghrepo.Repository) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := strings.ToLower(repo.String())
	if _, held := r.live[key]; !held {
		r.live[key] = repo
	}
}

// liveNames is the repositories the project's live records name (live), as the set holds them now,
// by their lowercased <owner>/<name>.
func (r *repositories) liveNames() map[string]ghrepo.Repository {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.live)
}

// isLive is whether a live record of the project names repo, compared without case (live).
func (r *repositories) isLive(repo ghrepo.Repository) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, held := r.live[strings.ToLower(repo.String())]
	return held
}

// badLive is each repository a live record names whose answer is bad, as the refresher reads it
// again (rereadBadAnswers), and why, one line each, sorted: GitHub has not answered both role
// Apps' installation reads of the name it is served under, a read of it did not answer for it
// (readError), a role App is not installed on it, or Dispatch's webhook App is not known to be
// installed on it. Each is read from the entry of the name the rename rule serves the repository
// under, which is the name its reads are made under (prepareLive). reread is each repository whose
// answer from GitHub is bad, for the refresher to prepare again; recheck is the served name of
// each whose one bad answer is its webhook App gap, for the refresher to ask Dispatch alone again,
// since GitHub's answers there are good.
func (r *repositories) badLive() (reread, recheck []ghrepo.Repository, reasons []string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, key := range slices.Sorted(maps.Keys(r.live)) {
		repo := r.live[key]
		served, held := r.servedEntryLocked(repo)
		var why string
		switch {
		case held == nil || !held.answered():
			why = "GitHub has not answered both role Apps' installation reads of " + served.String()
		case held.readError != "":
			why = held.readError
		case len(held.missing()) != 0:
			why = appauth.NotInstalledOn(held.missing(), served.String())
		case held.webhookApp != "":
			recheck = append(recheck, served)
			reasons = append(reasons, repo.String()+": "+held.webhookApp)
			continue
		default:
			continue
		}
		reread = append(reread, repo)
		reasons = append(reasons, repo.String()+": "+why)
	}
	return reread, recheck, reasons
}

// unansweredPairs is each name of a configured pair whose role Apps' installation reads GitHub has
// not answered both of yet, which the rename rule answers by default until it has
// (servesLocked), and why, one line each.
func (r *repositories) unansweredPairs() ([]ghrepo.Repository, []string) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var names []ghrepo.Repository
	var reasons []string
	for _, pair := range r.renames.Pairs() {
		for _, name := range []ghrepo.Repository{pair.From, pair.To} {
			if held := r.entries[strings.ToLower(name.String())]; held != nil && held.answered() {
				continue
			}
			names = append(names, name)
			reasons = append(reasons, name.String()+": a configured rename's name GitHub has not answered both role Apps' installation reads of")
		}
	}
	return names, reasons
}

// uncheckedLive is the name each repository live names now, and before (lowercased <owner>/<name>)
// did not, is served under, where Dispatch was never asked of its webhook App on that name: the
// repositories a read of the live records added that no preparation checked (refreshLive).
func (r *repositories) uncheckedLive(before map[string]ghrepo.Repository) []ghrepo.Repository {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var unchecked []ghrepo.Repository
	for key, repo := range r.live {
		if _, held := before[key]; held {
			continue
		}
		if served, held := r.servedEntryLocked(repo); held == nil || !held.webhookChecked {
			unchecked = append(unchecked, served)
		}
	}
	return unchecked
}

// view is the state's repositories block (api.RepositoriesView) over live, the repositories the
// live records of the state's own read name by their lowercased <owner>/<name>
// (repositoriesOf, source.State): one entry for each, sorted by that key, under the name the
// records keep it under; the name the rename rule serves it under, where that is the other name
// of its configured pair; from the served name's own entry, each role App's installation once
// GitHub answered both reads and readError; and its repository cache from caches, matched
// whatever the case, where the Kubernetes runtime has made one. Each of those whose served name's
// entry holds a webhookApp is the block's withoutWebhookApp, under the name the records keep it
// under with that as its reason, in the same order: the one place the block reports Dispatch's
// webhook App. The rest of caches, each cache of a repository no live record names, kept until
// its retention ends (workflowRuntime.cacheRepositories), is the block's caches. It reads the
// entries alone and performs no I/O.
func (r *repositories) view(live map[string]ghrepo.Repository, caches []sandbox.CacheStatus) api.RepositoriesView {
	byRepo := make(map[string]sandbox.CacheStatus, len(caches))
	for _, cache := range caches {
		byRepo[strings.ToLower(cache.Repo.String())] = cache
	}
	view := api.RepositoriesView{Live: make([]api.LiveRepositoryView, 0, len(live))}
	r.mu.RLock()
	for _, key := range slices.Sorted(maps.Keys(live)) {
		repo := live[key]
		entry := api.LiveRepositoryView{Repo: repo.String()}
		served, held := r.servedEntryLocked(repo)
		if served != repo {
			entry.ServedAs = served.String()
		}
		if held != nil {
			if held.answered() {
				entry.Apps = &api.AppInstallationsView{Implement: held.implement.installed, Review: held.review.installed}
			}
			entry.ReadError = held.readError
			if held.webhookApp != "" {
				view.WithoutWebhookApp = append(view.WithoutWebhookApp, api.WebhookAppGapView{Repo: entry.Repo, Reason: held.webhookApp})
			}
		}
		if cache, held := byRepo[key]; held {
			entry.Cache = new(cacheView(cache))
			delete(byRepo, key)
		}
		view.Live = append(view.Live, entry)
	}
	r.mu.RUnlock()
	for _, cache := range caches {
		if _, unnamed := byRepo[strings.ToLower(cache.Repo.String())]; unnamed {
			view.Caches = append(view.Caches, cacheView(cache))
		}
	}
	return view
}

// cacheView is a repository cache as the state shows it.
func cacheView(cache sandbox.CacheStatus) api.CacheView {
	view := api.CacheView{
		Repo: cache.Repo.String(), Sandbox: cache.Sandbox, State: cache.State, Reason: cache.Reason, Ready: cache.Ready,
		Address: cache.Address, HealthError: cache.HealthError, RetainedUntil: cache.RetainedUntil,
	}
	if health := cache.Health; health != nil {
		view.Head, view.LastFetchAt, view.Bytes = health.Head, health.LastFetchAt, health.Bytes
	}
	return view
}

// checkWebhookApp is why Dispatch's GitHub App, the one GitHub sends repo's webhook events through
// to Envoy, is not known to be installed on repo, "" when Dispatch answers that it is: not
// installed, the check failed, or a Dispatch older than the check answers its route 404.
func checkWebhookApp(ctx context.Context, client dispatch.Client, repo ghrepo.Repository) string {
	installed, err := client.WebhookAppInstalled(ctx, repo.String())
	switch {
	case dispatch.Missing(err):
		return "this Dispatch does not answer the webhook App check"
	case err != nil:
		// legion state serves the gap's reason, so Dispatch's error is kept as any far side's
		// error text is.
		return "the webhook App check failed: " + storetext.FarSideError(err.Error())
	case !installed:
		return fmt.Sprintf("Dispatch's GitHub App is not installed on %s: GitHub sends Legion none of its events, nothing redelivers them, and no periodic pass makes up for them, so its issues stand still until the App is installed", repo)
	}
	return ""
}

// checkWebhookAppOn asks Dispatch whether its webhook App is installed on repo (checkWebhookApp),
// bounded by reads().attempt, and keeps the answer for repo (repositories.keepWebhookAnswer). A
// check ctx's end cut short answered for the stop, not for Dispatch, so it keeps nothing.
func (w *workflowRuntime) checkWebhookAppOn(ctx context.Context, repo ghrepo.Repository) {
	check, cancel := context.WithTimeout(ctx, w.reads().attempt)
	gap := checkWebhookApp(check, w.dispatch, repo)
	cancel()
	if ctx.Err() == nil {
		w.repositories.keepWebhookAnswer(repo, gap)
	}
}

// repositoryReadBounds are the bounds of the runtime's reads of GitHub and Dispatch for a
// repository, and of the refresher's waits (refreshRepositories): the runtime's readBounds, the
// production ones (productionRepositoryReads) where it has none. A test gives the runtime it opens
// its own (withReads), so a test that shortens them shortens them for that runtime alone.
type repositoryReadBounds struct {
	// attempt bounds one read of GitHub or Dispatch a preparation or the rename pass makes: as long
	// as any one GitHub call the boot waits for (appCallBounds.attempt), so a GitHub that answers
	// slowly is still answered for, while a read GitHub has not answered by then is a read that did
	// not answer, and a repository GitHub hangs on is read again later rather than holding up the
	// rest. It bounds each installation read (readInstallations), each webhook App check
	// (checkWebhookAppOn), each read of a repository's name and default branch (readName) that a
	// preparation makes (prepareName, whichever caller prepares: the refresher, a launch, an
	// admission or a correction) or the rename pass makes of a configured pair's `to`
	// (renameTransfer), an admission's read again of the default branch of a repository an entry
	// records issues on (prepareUnrecorded), and each read of a record's repository for its backfill
	// (backfillRead). Nothing bounds the refresher's preparation as a whole: it prepares
	// repositoryReads repositories at once, so its preparation of n repositories, four reads each,
	// takes at most ceil(n / repositoryReads) × 4 of these. The follow pass bounds all its reads
	// together (callBounds().attempt, followListing), which is why it reads each repository once
	// (readCorrection).
	attempt time.Duration
	// retry is how long the refresher waits before it runs one of its jobs again of its own while
	// that job's cause stands (refreshRepositories, retrying): Initial doubling to Max, without
	// limit (Attempts is unused), back to Initial once the cause is gone.
	retry bootprobe.Retry
	// holdBound is how long a recovery's release waits stay untold while its listing is held for
	// the Dispatch consumer (recoverRepositories).
	holdBound time.Duration
}

// productionRepositoryReads are the bounds a daemon's runtime reads on: an attempt as long as any
// one GitHub call the boot waits for (productionAppCalls' attempt); a retry of 30 s doubling to 10
// min; and a hold bound of the hold watchdog's warning interval (defaultHoldWarnEvery), by which a
// hold that has not released is a fault worth naming.
func productionRepositoryReads() repositoryReadBounds {
	return repositoryReadBounds{
		attempt:   productionAppCalls().attempt,
		retry:     bootprobe.Retry{Initial: 30 * time.Second, Max: 10 * time.Minute},
		holdBound: defaultHoldWarnEvery,
	}
}

// reads are the bounds this runtime was given (readBounds), the production ones where it was
// given none.
func (w *workflowRuntime) reads() repositoryReadBounds {
	if w.readBounds != nil {
		return *w.readBounds
	}
	return productionRepositoryReads()
}

// repositoryReads is how many repositories the refresher prepares at once.
const repositoryReads = 8

// readInstallations reads both role Apps' installations on name (appauth.Installations.InstalledOn,
// per repository, since an owner's installation may cover only some of its repositories), one after
// the other, each bounded by reads().attempt, and reads on past a read that fails: apps holds
// each read that answered, and unread is why the reads did not answer for name, naming the first
// role App whose read failed, "" when every one answered.
//
// A name a configured pair holds is read under that name alone, following no redirect
// (InstalledUnder): GitHub redirects the name a transfer moved a repository away from to where the
// repository is now, and a name GitHub redirects is no repository of its own (ghrepo.Renames), so
// what the rename rule reads of a pair's `from` is GitHub's answer for the `from` itself, not
// installed once the transfer has happened (servesLocked). Every other name is read as GitHub
// answers for the repository wherever it is now, a redirect followed, as a repository GitHub
// renamed with no pair configured is (InstalledOn).
func (w *workflowRuntime) readInstallations(ctx context.Context, name ghrepo.Repository) (apps appInstallations, unread string) {
	installed := w.installs.InstalledOn
	if _, paired := w.repositories.renames.Partner(name.String()); paired {
		installed = w.installs.InstalledUnder
	}
	for _, role := range appauth.Roles {
		read, cancel := context.WithTimeout(ctx, w.reads().attempt)
		answered, err := installed(read, role, name)
		cancel()
		switch {
		case err == nil:
			*apps.of(role) = appInstallation{answered: true, installed: answered}
		case unread == "":
			// The reason is served by legion state (repositories.live's readError) and fails a
			// launch that prepares the name, so GitHub's error is kept as any far side's error
			// text is.
			unread = fmt.Sprintf("the %s App's installation on %s could not be read: %s", role, name, storetext.FarSideError(err.Error()))
		}
	}
	return apps, unread
}

// nameAnswer is what one preparation's reads under one name answered (prepareName): under, the name
// they were made under; missing, each role App GitHub answered is not installed on it, where both
// installation reads answered; read, GitHub's name and default branch of the repository read, where
// that read answered or a record's branch was served in its place; limited, the read GitHub's rate
// limit refused with no branch served in its place, nil for any other answer; and readError, why
// the reads did not answer for the name, "" where every read made answered. changed is whether the
// name's entry changed (keepRead), so a bad answer is logged once and not at every read again.
type nameAnswer struct {
	under     ghrepo.Repository
	missing   []appauth.AppRole
	read      ghbranch.Repository
	limited   *limitedRead
	readError string
	changed   bool
}

// refusal is why the name cannot be worked now, "" where it can: each role App GitHub answered is
// not installed on it, naming the Apps and the name, and otherwise the first read that did not
// answer, naming the read.
func (a nameAnswer) refusal() string {
	if len(a.missing) != 0 {
		return appauth.NotInstalledOn(a.missing, a.under.String())
	}
	return a.readError
}

// prepareName is the one step every preparation of a name runs — the refresher's and a launch's
// (prepareLive), an admission's (prepareRead), a correction's (correctionReads) and a configured
// pair's own (readPairs) — so what legion state and the rename rule read of a name is written by
// one sequence. Every read is made under under, and every answer is kept in under's entry:
//
//  1. both role Apps' installations on under (readInstallations);
//  2. once both reads answered, installed or not, the name and default branch of named as GitHub
//     has them (readName: defaultBranches.Named, which reads the repository GitHub holds named
//     under and keeps its read, and its TTL, under named itself), bounded by reads().attempt.
//     With fresh set, the read is GitHub's answer at this call (defaultBranches.Fresh), never one
//     Named keeps. A read GitHub's rate limit refused is served on the default branch a record of
//     the project holds for named, where branches is set and a record holds one (holdLimited);
//     one not so served is a read that did not answer, and is answered as limited for the
//     caller's own rule;
//  3. once both role Apps answered installed and GitHub named the repository, Dispatch's webhook
//     App on under (checkWebhookAppOn), spelled as GitHub spells it where GitHub named it under
//     that name, which is the spelling the record keeps and legion state shows;
//  4. one write of the entry (keepRead): each installation read that answered, the last answer
//     kept where one did not, and why the reads did not answer for under — the first installation
//     read that failed, and otherwise the read of named.
//
// A configured pair's own read names no repository (named is the zero value) and reads the
// installations alone. Answers ctx's end cut short are the stop's: none is kept, and ctx's error
// is returned.
func (w *workflowRuntime) prepareName(ctx context.Context, under, named ghrepo.Repository, branches recordBranches, fresh bool) (nameAnswer, error) {
	apps, unread := w.readInstallations(ctx, under)
	answer := nameAnswer{under: under, readError: unread}
	if unread == "" {
		answer.missing = apps.missing()
	}
	if unread == "" && named != (ghrepo.Repository{}) {
		read, readError, err := w.readName(ctx, named, fresh)
		if limit, wait, limited := defaultBranchLimit(err); limited {
			refused := limitedRead{repo: named, answer: limit, err: err, wait: wait, until: w.defaultBranches.now().Add(wait)}
			answer.limited = &refused
			if branches != nil {
				if held, ok, holdErr := w.holdLimited(refused, branches); holdErr == nil && ok {
					read, readError, answer.limited = held, "", nil
				}
			}
		}
		if readError != "" {
			answer.readError = readError
		} else {
			answer.read = read
			if len(answer.missing) == 0 {
				checked := under
				if strings.EqualFold(read.Name.String(), under.String()) {
					checked = read.Name
				}
				w.checkWebhookAppOn(ctx, checked)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nameAnswer{}, err
	}
	answer.changed = w.repositories.keepRead(under, apps, answer.readError)
	return answer, nil
}

// readName is GitHub's name and default branch of repo (defaultBranches.Named, or, with fresh
// set, defaultBranches.Fresh, which answers from no read it keeps), one read bounded by
// reads().attempt, as a preparation (prepareName) and the rename pass (renameTransfer) read
// it: the read where it answered, and otherwise why it did not, in the words legion state and the
// rename pass's line name it with, beside the read's own error for the caller's rule of a rate
// limit (defaultBranchLimit). The reason legion state serves (repositories.live's readError) holds
// err's text as the daemon keeps any far side's error text (storetext.FarSideError).
func (w *workflowRuntime) readName(ctx context.Context, repo ghrepo.Repository, fresh bool) (read ghbranch.Repository, unread string, err error) {
	attempt, cancel := context.WithTimeout(ctx, w.reads().attempt)
	defer cancel()
	if fresh {
		read, err = w.defaultBranches.Fresh(attempt, repo)
	} else {
		read, err = w.defaultBranches.Named(attempt, repo)
	}
	if err != nil {
		unread = fmt.Sprintf("the name and default branch of %s could not be read: %s", repo, storetext.FarSideError(err.Error()))
	}
	return read, unread, err
}

// prepareLive is the preparation of repo, a repository a record names or a launch works: the one
// preparation step (prepareName) — both role Apps' installations, the name and default branch, and
// Dispatch's webhook App — made under the name the rename rule serves repo under (serving) and
// kept in that name's entry. The read of the name and default branch is of repo itself, so
// defaultBranches keeps it under the name the record keeps, and a read of it GitHub's rate limit
// refused is served on the default branch a record of the project holds for repo, where one does
// (holdLimited, from branches, the records read once for the pass or the launch that prepares).
// Each read is bounded by reads().attempt, so a read GitHub or Dispatch never answers holds up
// neither the refresher nor a launch.
//
// It answers GitHub's read of repo, and why repo cannot be worked now (nameAnswer.refusal): a role
// App GitHub answered is not installed on the served name, naming the App and the name, and
// otherwise the first read that did not answer, naming the read. A bad answer wakes the
// refresher's second job, changes no record, and is logged once at WARN, when it is new
// (keepRead), saying whether a live record names repo: only such a repository is in legion state
// and is read again by the refresher (badLive), while one only finished records name, which the
// refresher's first job prepares too (prepareAtStart), is shown and read again only once a live
// record names it. Where both Apps are installed and GitHub named the repository, the read is
// what an issue resolving to repo is recorded on (recordRepository), so an admission on it reads
// GitHub no further. Either answer of the installation reads that GitHub gave begins the
// repository's recovery where an admission's preparation left it unread (readAnswered).
func (w *workflowRuntime) prepareLive(ctx context.Context, repo ghrepo.Repository, branches recordBranches) (ghbranch.Repository, error) {
	served := w.repositories.serving(repo)
	answer, err := w.prepareName(ctx, served, repo, branches, false)
	if err != nil {
		return ghbranch.Repository{}, err
	}
	if refusal := answer.refusal(); refusal != "" {
		if answer.changed {
			attrs := []any{"repo", repo.String(), "servedAs", served.String(), "reason", refusal}
			if w.repositories.isLive(repo) {
				attrs = append(attrs, "live", true, "retryIn", w.reads().retry.Initial.String())
			} else {
				attrs = append(attrs, "live", false)
			}
			w.log.Warn("workflow: GitHub's answer for a repository leaves it unworkable for now; no record changes, and legion state shows it and the refresher reads it again while a live record names it", attrs...)
		}
		wake(w.rereadWake)
		if len(answer.missing) != 0 {
			w.readAnswered(repo)
		}
		return ghbranch.Repository{}, errors.New(refusal)
	}
	w.repositories.recordRepository(repo.String(), answer.read)
	w.readAnswered(repo)
	return answer.read, nil
}

// readPairs reads both names of each configured pair (readPairNames), or, with onlyUnanswered set,
// only the names GitHub has not answered both role Apps' installation reads of yet
// (unansweredPairs).
func (w *workflowRuntime) readPairs(ctx context.Context, onlyUnanswered bool) {
	var names []ghrepo.Repository
	if onlyUnanswered {
		names, _ = w.repositories.unansweredPairs()
	} else {
		for _, pair := range w.repositories.renames.Pairs() {
			names = append(names, pair.From, pair.To)
		}
	}
	w.readPairNames(ctx, names)
}

// readPairNames reads both role Apps' installations on each of names, names a configured pair
// holds, repositoryReads at a time, each under its own name, following no redirect
// (readInstallations), and never through serving, with no read of its name and no webhook App
// check (prepareName, naming no repository), and keeps each answer in that name's own entry: what
// GitHub answers there is what the rename rule reads (servesLocked), and until it answers, the
// rule serves each pair's `to` and not its `from`. The refresher reads the pairs so (readPairs),
// and so does the rename pass for a pair's name the repository state holds no answer for yet
// (renameTransfer).
func (w *workflowRuntime) readPairNames(ctx context.Context, names []ghrepo.Repository) {
	eachRepository(names, func(name ghrepo.Repository) {
		answer, err := w.prepareName(ctx, name, ghrepo.Repository{}, nil, false)
		if err == nil && answer.changed && answer.readError != "" {
			w.log.Warn("workflow: GitHub did not answer the installation reads of a configured rename's name, so the rename rule serves the pair as configured until it does",
				"repo", name.String(), "reason", answer.readError, "retryIn", w.reads().retry.Initial.String())
		}
	})
}

// eachRepository runs read for each of repos, repositoryReads at a time, and returns once every one
// has.
func eachRepository(repos []ghrepo.Repository, read func(ghrepo.Repository)) {
	var group errgroup.Group
	group.SetLimit(repositoryReads)
	for _, repo := range repos {
		group.Go(func() error {
			read(repo)
			return nil
		})
	}
	_ = group.Wait() // each read keeps its own answer, so none fails the group
}

// prepareAtStart is the refresher's first job, the boot's preparation of the repositories its
// records name, which runs once the API serves rather than inside the boot, whose reads of GitHub
// would otherwise bound how long it takes and refuse it on a repository GitHub does not answer for.
// It reads both role Apps' installations on both names of each configured pair, each under its own
// name (readPairs), and then prepares each distinct repository a record of the project names
// (prepareLive), repositoryReads at a time, with the records' default branches read once for the
// pass where GitHub's rate limit asks for them (onceRecordedBranches); a record with no GitHub
// spelling of its repository is passed by. A 404, or a role App that is not installed, is kept in
// the entry and logged once; a read that does not answer is kept as such. Either is shown in
// legion state, and read again by the refresher's next job (rereadBadAnswers), where a live record
// names the repository, and not for a repository only finished records name; no record changes.
// Until it has answered, the state shows each repository with no Apps, and the rename rule serves
// each pair as configured (servesLocked).
func (w *workflowRuntime) prepareAtStart(ctx context.Context) {
	w.readPairs(ctx, false)
	repos, err := w.recordedRepositories(ctx)
	if err != nil {
		w.log.Warn("workflow: the repositories the records name were not read, so the refresher prepares the live records' repositories as it reads them again",
			"error", err)
		return
	}
	branches := w.onceRecordedBranches(ctx)
	eachRepository(repos, func(repo ghrepo.Repository) { _, _ = w.prepareLive(ctx, repo, branches) })
	if ctx.Err() == nil {
		w.log.Info("legion workflow prepared the repositories its records name", "repositories", repositoryNames(repos))
	}
}

// recordedRepositories is each distinct repository a record of the project names, as the record
// keeps GitHub's spelling of it (record.Issue.GitHubRepo, repositoriesOf), sorted, read in one
// read-only transaction bounded by the App-call attempt bound (callBounds); a record that keeps no GitHub spelling is passed
// by, and one whose spelling is no <owner>/<name> refuses the read, as it refuses the boot
// (heardAtBoot).
func (w *workflowRuntime) recordedRepositories(ctx context.Context) ([]ghrepo.Repository, error) {
	read, cancel := context.WithTimeout(ctx, w.callBounds().attempt)
	defer cancel()
	var issues []record.Issue
	if err := store.TransactWith(read, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issues, err = w.records.Issues(ctx, tx)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read the repositories the project's records name: %w", err)
	}
	named, err := repositoriesOf(issues)
	if err != nil {
		return nil, err
	}
	return sortedRepositories(named), nil
}

// rereadBadAnswers is the refresher's second job, run on reads().retry while any of its causes
// stands (badAnswers): it reads again both role Apps' installations on each configured pair's name
// GitHub has not answered both reads of yet, under its own name (readPairs); prepares again each
// repository a live record names whose answer from GitHub is bad (badLive, prepareLive, with the
// records' default branches read once for the pass where GitHub's rate limit asks for them), since
// nothing else tells the daemon that an App was installed or a repository came back after the
// boot, and legion state and the rename rule read these answers; asks Dispatch alone again of its
// webhook App on each whose one bad answer is that App's gap (checkWebhookAppOn), since only
// Dispatch's answer there can change; and tries again the backfill of each record still without
// its repository columns (backfillLater).
func (w *workflowRuntime) rereadBadAnswers(ctx context.Context) {
	w.readPairs(ctx, true)
	reread, recheck, _ := w.repositories.badLive()
	branches := w.onceRecordedBranches(ctx)
	eachRepository(reread, func(repo ghrepo.Repository) { _, _ = w.prepareLive(ctx, repo, branches) })
	eachRepository(recheck, func(served ghrepo.Repository) { w.checkWebhookAppOn(ctx, served) })
	if w.backfillPending.Load() {
		w.backfillLater(ctx)
	}
}

// badAnswers is why the refresher's second job reads GitHub again (rereadBadAnswers), one line each:
// each live repository whose answer is bad (badLive), each pair's name GitHub has not answered
// (unansweredPairs), and a record still without its repository columns (backfillPending).
func (w *workflowRuntime) badAnswers() []string {
	_, _, reasons := w.repositories.badLive()
	_, pairs := w.repositories.unansweredPairs()
	reasons = append(reasons, pairs...)
	if w.backfillPending.Load() {
		reasons = append(reasons, "a record without its repository columns, whose backfill is tried again")
	}
	return reasons
}

// wake asks the refresher for one run of the job ch wakes, holding one request at most: a request
// made while one waits is covered by the same run, since each job reads whole what it acts on. A
// nil channel, a runtime a test built without its refresher, wakes nothing.
func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// wakeLive asks the refresher for one read of the live records (refreshLive), the project records'
// wake at the commit of each write that can change them (projectRecords.live).
func (w *workflowRuntime) wakeLive() { wake(w.liveWake) }

// retrying is one of the refresher's jobs on the refresher's retry (repositoryReadBounds.retry),
// which every call is given: wait is the wait it runs again after, and due when it next runs of its
// own, zero while its cause does not stand. A zero retrying is a job whose cause has not stood yet.
type retrying struct {
	wait time.Duration
	due  time.Time
}

// stand arms r from now on retry while its cause stands, once, and sets it back to the first wait
// once the cause is gone.
func (r *retrying) stand(standing bool, now time.Time, retry bootprobe.Retry) {
	switch {
	case !standing:
		r.wait, r.due = retry.Initial, time.Time{}
	case r.due.IsZero():
		if r.wait == 0 {
			r.wait = retry.Initial
		}
		r.due = now.Add(r.wait)
	}
}

// ran moves r's wait on retry, its job having run of its own: the next run is armed from then.
func (r *retrying) ran(retry bootprobe.Retry) {
	r.wait, r.due = min(2*r.wait, retry.Max), time.Time{}
}

// isDue is whether at, a job's due time, has come by now; a zero at never does.
func isDue(at, now time.Time) bool { return !at.IsZero() && !at.After(now) }

// refreshRepositories is the refresher: one goroutine that runs eight jobs until ctx ends, each
// started by its own cause, and none of them a read of a repository mapping, which Dispatch
// keeps for no daemon any longer.
//
//  1. The boot's preparation of the repositories the records name (prepareAtStart), once, as it
//     starts.
//  2. Bad answers read again (rereadBadAnswers), on reads().retry while any stands
//     (badAnswers): a live repository with no answer, a role App that is not installed, a read
//     that did not answer or a webhook App gap, which alone has only Dispatch asked again; a
//     configured pair's name GitHub has not answered; a record still without its repository
//     columns. A preparation outside the refresher that leaves a bad answer wakes it
//     (rereadWake), so its clock is taken at once.
//  3. The unread repositories recovered (recoverRepositories), at once when leaveUnread,
//     leaveForRecovery or readAnswered wakes it (recoverWake, markUnread), and on reads().retry
//     while any repository is unread or to recover (unreadReasons, recoveringReasons). While a held
//     recovery has release waits to tell, the wait is cut to the time left to reads().holdBound,
//     or to none once that time is up, until a run begins past the bound; recoveryHoldLeft's doc
//     has the rule. Such a cut wait does not move the backoff on.
//  4. The heard set published again (republishHeard), at once when a record's own consumer update
//     was refused (hearRecorded, heardWake), and on reads().retry while it fails (heardPending).
//  5. A held default branch read again (rereadHeldBranches), at the end of each rate limit a
//     default branch was held through (heldThroughLimit, heldWake).
//  6. The live records read again (refreshLive), at the commit of each write that can change them
//     (projectRecords, liveWake), and on reads().retry while that read fails.
//  7. The recorded issues' follow of Dispatch's resolution (followRecorded), at once when a
//     request wakes it (followWake; requestFollowOf says which requests do), and on
//     reads().retry while one is owed (followReasons).
//  8. The retry after the boot of each recorded issue a listing left out of admission on a read of
//     the write of its listed status that failed on Dispatch's side (retryListedWritesOnce), on
//     reads().retry while any is owed (owesListedWrites). Only the boot's listing, before the
//     refresher starts, and the job's own passes change what is owed, so no wake asks for it.
//
// Each job's clock is its own (retrying), so a wake of one never moves another's wait. The jobs
// share the goroutine, so one waits while another runs: a recovery woken during the first job's
// preparation runs once it is done, at most ceil(n / repositoryReads) × 4 × reads().attempt
// later for n repositories.
func (w *workflowRuntime) refreshRepositories(ctx context.Context) {
	after := w.recheckAfter
	if after == nil {
		after = time.After
	}
	w.prepareAtStart(ctx)
	retry := w.reads().retry
	var reread, recovery, heard, live, follow, listedWrites retrying
	liveFailed := false
	for {
		now := time.Now()
		bad := w.badAnswers()
		reread.stand(len(bad) != 0, now, retry)
		unread := append(w.recoveringReasons(), w.unreadReasons()...)
		recovery.stand(len(unread) != 0, now, retry)
		heard.stand(w.heardPending.Load(), now, retry)
		live.stand(liveFailed, now, retry)
		owed := w.followReasons()
		follow.stand(len(owed) != 0, now, retry)
		listedWrites.stand(w.owesListedWrites(), now, retry)
		recoverAt, cut := recovery.due, false
		if left, due := w.recoveryHoldLeft(); due && !recoverAt.IsZero() && now.Add(left).Before(recoverAt) {
			recoverAt, cut = now.Add(left), true
		}
		heldAt := w.heldDue()
		var next time.Time
		for _, at := range []time.Time{reread.due, recoverAt, heard.due, live.due, heldAt, follow.due, listedWrites.due} {
			if !at.IsZero() && (next.IsZero() || at.Before(next)) {
				next = at
			}
		}
		var timer <-chan time.Time
		if !next.IsZero() {
			timer = after(max(0, next.Sub(now)))
		}
		select {
		case <-ctx.Done():
			return
		case <-w.rereadWake:
			// A bad answer was kept outside the refresher: the next turn arms job 2's clock.
		case <-w.heldWake:
			// A default branch was held through a rate limit: the next turn arms job 5's clock.
		case <-w.recoverWake:
			w.recoverRepositories(ctx)
		case <-w.heardWake:
			_ = w.republishHeard(ctx)
		case <-w.liveWake:
			liveFailed = w.refreshLive(ctx) != nil
		case <-w.followWake:
			w.followRecorded(ctx)
		case <-timer:
			now := time.Now()
			if isDue(reread.due, now) {
				w.log.Info("workflow: reading GitHub again for the repositories whose last answer was bad",
					"waiting", bad, "waited", reread.wait.String())
				w.rereadBadAnswers(ctx)
				reread.ran(retry)
			}
			if isDue(recoverAt, now) {
				w.log.Info("workflow: recovering again the issues of the repositories GitHub did not answer for",
					"waiting", unread, "waited", recovery.wait.String())
				w.recoverRepositories(ctx)
				if cut {
					recovery.due = time.Time{}
				} else {
					recovery.ran(retry)
				}
			}
			if isDue(heard.due, now) {
				_ = w.republishHeard(ctx)
				heard.ran(retry)
			}
			if isDue(live.due, now) {
				liveFailed = w.refreshLive(ctx) != nil
				live.ran(retry)
			}
			if isDue(heldAt, now) {
				w.rereadHeldBranches(ctx, now)
			}
			if isDue(follow.due, now) {
				w.log.Info("workflow: following again Dispatch's resolution of the recorded issues a follow is still owed for",
					"waiting", owed, "waited", follow.wait.String())
				w.followRecorded(ctx)
				follow.ran(retry)
			}
			if isDue(listedWrites.due, now) {
				w.retryListedWritesOnce(ctx)
				listedWrites.ran(retry)
			}
		}
	}
}

// republishHeard is the refresher's fourth job: it publishes the whole heard set again after
// JetStream refused an update a repository the daemon works asked for (heardPending, hearOrPend).
// The set is every repository the records name (heardRepositories), read in a read-only
// transaction of its own, with every repository the held set names and every one whose own update
// was refused (heardMissed), so a publication adds and never takes away: the records are never
// deleted, and a launch's repository is heard as a record's is (workLaunched). It tells GitHub
// intake of the set under no transaction of the pool (updateSubscription): the update is a stream
// call, and a missing durable consumer has it create one, which reads the same pool for the
// stream's stored position, so a transaction waiting on it asks the pool for a second connection
// while holding one, and every connection of the pool sat idle in a transaction of that shape once
// the stream answered slowly (INFRA-3169). It holds heardMu for both steps, the lock every write of
// the held set takes (hearRepository), so a recording whose repository the snapshot missed adds it
// after this publication and is never narrowed away by it. It clears heardPending once the
// publication applies, and a failure is logged and left pending, for the refresher to run it again
// on reads().retry.
func (w *workflowRuntime) republishHeard(ctx context.Context) error {
	w.heardMu.Lock()
	defer w.heardMu.Unlock()
	publish, cancel := context.WithTimeout(ctx, w.callBounds().attempt)
	defer cancel()
	var recorded []ghrepo.Repository
	err := store.TransactWith(publish, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		recorded, err = w.heardRepositories(ctx, tx)
		return err
	})
	var heard []ghrepo.Repository
	if err == nil {
		named := map[string]ghrepo.Repository{}
		if held := w.heard.Load(); held != nil {
			for _, repo := range *held {
				named[strings.ToLower(repo.String())] = repo
			}
		}
		for _, repo := range slices.Concat(w.heardMissed, recorded) {
			named[strings.ToLower(repo.String())] = repo
		}
		heard = sortedRepositories(named)
		err = w.updateSubscription(publish, heard)
	}
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("workflow: the repositories GitHub intake hears were not published again; publishing them again",
				"retryIn", w.reads().retry.Initial.String(), "error", err)
		}
		return err
	}
	w.heard.Store(&heard)
	w.heardMissed = nil
	w.heardPending.Store(false)
	w.log.Info("legion workflow published again the repositories GitHub intake hears", "heard", repositoryNames(heard))
	return nil
}

// heldDue is when the first default branch held through a rate limit is to be read again
// (heldReads), zero while none is held.
func (w *workflowRuntime) heldDue() time.Time {
	w.heldMu.Lock()
	defer w.heldMu.Unlock()
	var due time.Time
	for _, read := range w.heldReads {
		if due.IsZero() || read.until.Before(due) {
			due = read.until
		}
	}
	return due
}

// rereadHeldBranches is the refresher's fifth job: each default branch held through a rate limit
// whose limit has ended by now (heldThroughLimit) is read again (defaultBranches.Named, bounded by
// the App-call attempt bound, callBounds), and one GitHub's limit refuses again is held again, which names it once more
// (Named, onHold).
func (w *workflowRuntime) rereadHeldBranches(ctx context.Context, now time.Time) {
	w.heldMu.Lock()
	var due []limitedRead
	for key, read := range w.heldReads {
		if !read.until.After(now) {
			due = append(due, read)
			delete(w.heldReads, key)
		}
	}
	w.heldMu.Unlock()
	for _, read := range due {
		attempt, cancel := context.WithTimeout(ctx, w.callBounds().attempt)
		_, err := w.defaultBranches.Named(attempt, read.repo)
		cancel()
		if err != nil && ctx.Err() == nil {
			w.log.Warn("workflow: the read of a default branch held through GitHub's rate limit failed after the limit, so the next read of it asks GitHub again",
				"repo", read.repo.String(), "error", err)
		}
	}
}

// refreshLive is the refresher's sixth job, the live records read again: the cache set and the
// repositories the live records name (refreshCacheRepositories), read in one transaction under the
// lock every fact applies under (intake.SerializeFacts), so a record committed meanwhile is either
// in the read or names its repository after it (hearRecorded), and then Dispatch's webhook App
// checked on each repository the read added that no preparation checked (uncheckedLive), each
// check bounded by reads().attempt and repositoryReads of them at once. Each write that can
// change the live records asks for it at its commit (projectRecords), one read covering every
// request made before it starts; a read that fails is logged and run again on reads().retry.
func (w *workflowRuntime) refreshLive(ctx context.Context) error {
	before := w.repositories.liveNames()
	read, cancel := context.WithTimeout(ctx, w.callBounds().attempt)
	err := serializedTx(read, w.pool, "serialize the read of the live records with admission", func(ctx context.Context, tx pgx.Tx) error {
		return w.refreshCacheRepositories(ctx, tx)
	})
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			w.log.Warn("workflow: the live records were not read again for the repository caches; reading them again",
				"retryIn", w.reads().retry.Initial.String(), "error", err)
		}
		return err
	}
	eachRepository(w.repositories.uncheckedLive(before), func(repo ghrepo.Repository) { w.checkWebhookAppOn(ctx, repo) })
	return nil
}

// recoveryHoldLeft is the time left to reads().holdBound for a recovery whose listing is held with
// release waits to tell, zero once the bound has passed, and whether a run is due at that time: one
// is, until a run of the recovery has begun with the bound passed (recoveryBoundChecked). The waits
// are those of the repositories to recover and of the repositories left unread alike: a pass that
// would let one of the latter go puts it back while the listing is held (recoverRepositories), and
// its waits are told at the bound as the former's are, so the refresher's wait is cut to the bound
// for both.
//
// A bound that passed while another job of the refresher ran (a read of the live records, say) is
// still due: the refresher's wait was cut to it before that job began, and the loop that comes
// back from the job finds no time left, so the run is due at once. Once a run has begun past the
// bound, whatever it then meets (a listing that fails, a notice that fails, GitHub failing again),
// the next run waits the backoff, so a fault past the bound never turns the refresher into a busy
// loop. A run that begins just before the bound and fails after it is followed by one more run
// at once, which begins past the bound.
func (w *workflowRuntime) recoveryHoldLeft() (time.Duration, bool) {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	if w.recoveryHeldSince.IsZero() || w.recoveryBoundChecked {
		return 0, false
	}
	waits := false
	for repo := range w.recovering {
		waits = waits || len(w.releaseWaits[repo]) != 0
	}
	for repo := range w.unread {
		waits = waits || len(w.releaseWaits[repo]) != 0
	}
	if !waits {
		return 0, false
	}
	return max(0, w.reads().holdBound-time.Since(w.recoveryHeldSince)), true
}

// recoveringReasons is every repository still to recover, as the refresher logs what it waits on.
func (w *workflowRuntime) recoveringReasons() []string {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	reasons := make([]string, 0, len(w.recovering))
	for repo := range w.recovering {
		reasons = append(reasons, repo+": its issues are to be recovered from Dispatch's listing")
	}
	slices.Sort(reasons)
	return reasons
}

// recoverRepositories recovers the repositories readAnswered named, each one a preparation GitHub
// answered for after an earlier one's reads went unanswered: one read of Dispatch's project
// listing, applied as the
// boot's reconcile applies it (reconcileListing), scoped to the issues the workflow does not record
// that resolve to one of them, whose parent chain in the listing reaches one that does (a child on
// a served repository under a parent that was unread), or whose apply said nothing while one of
// them was unread (noteUnread: an issue that took its repository from a parent, or from the
// project's default, changed meanwhile). Those are what an event applied while the repository was
// unread left: it said nothing and recorded nothing. A recorded issue is left out: its own events
// carried it, and a snapshot with no actor applied mid-run could overwrite a session's write. Each
// issue then ends where its event would have ended had the repository been served: a labelled
// root admitted or queued, a child of a live tree recorded under it (parents first), and a
// person's issue left as it is. A listing the consumer may still be behind is held as the boot's
// is (admission's pending), and released by pollHoldRelease. Then the architects are told, once,
// of every child a release_children left unrecorded on one of them that is still unrecorded: each
// child's architect is the one that owns its parent when the record holds that parent in the tree,
// else the tree's (tellReleaseWaits). While the listing stays held, that telling waits, but for
// reads().holdBound at most: a hold that outlasts it (the consumer stuck below the stream's last
// position, an event that fails at every delivery, say) is told the waits still unrecorded then,
// once, and the full recovery still runs when the hold releases. The clock starts when a run first
// finds the listing held with waits to tell, and runs on across holds released and made again,
// so a hold that flaps is told at the bound all the same; it stops when the recovery commits. The
// repositories are let go once
// both commit; a failed one stays to recover, tried again on the refresher's backoff. A restart
// loses the set, and the boot's reconcile is that recovery; what a release left waiting is told to
// no one then.
//
// Every repository whose reads GitHub has not answered (leaveUnread), or that
// the boot's listing left unread without reading GitHub (leaveForRecovery), is listed with them,
// at every pass while it is unread: its issues' applies said nothing and recorded nothing, and
// the one thing that reads GitHub for such a repository is the preparation of an issue admission
// would record on it, which this listing makes. Being listed is not being recovered. A repository
// is recovered by a pass only once GitHub has answered for it (recovering, which readAnswered moves
// it to, and not left unread again) and nothing fell silent for it while the pass ran
// (settleRecovery): a pass whose own re-preparation GitHub failed again tells the architect
// nothing, keeps its release waits and lists it again on the refresher's backoff, never in a
// loop. The architect's notice says GitHub answered for the repository again, or that GitHub's
// answer for another name answers for it (deferUnreadIssues), so a pass that ran while neither was
// so must not send it, nor drop the waits that it would tell.
//
// The silenced issues of every listed repository are taken out of the set for the pass and put
// back only by a pass that does not finish (putBackSilenced). Each of them is in the listing's
// scope, so the pass either applies it, which ends it or notes it again (noteUnread), or defers
// it. A deferred issue is not applied in this pass: it is an unrecorded issue admission would
// record whose repository was still unread as the pass took its set, so the listing that shows it
// was read before GitHub answered for that repository. The pass reads GitHub for it and notes it
// silent again, for the next pass, whose listing is read after the answer (deferUnreadIssues). So
// what the set holds for a repository once the listing is applied is each issue the pass deferred
// itself and what fell silent for it since the pass began: an issue GitHub failed for before
// another issue's preparation got GitHub's answer in the same pass, or an event that fell silent
// meanwhile. Each is in the next pass's scope, which an answer's request runs at once
// (readAnswered), and the refresher's backoff runs otherwise.
//
// An issue of the scope whose summary admission found older than an issue fact of it the daemon
// applied while the pass read GitHub records nothing (admit's Reconcile answers its key): that
// fact decided the issue as the daemon stood when it applied, and a child's event applied while
// its parent had no record leaves nothing behind it but this listing. So each such key is put in
// the set, for the repository that brought it into the scope, before the pass settles: the
// repository is not quiet, so it is neither counted recovered nor let go, and the next pass, on
// the refresher's backoff, lists the issue again and decides it from a listing read after that
// fact.
func (w *workflowRuntime) recoverRepositories(ctx context.Context) {
	w.recoveringMu.Lock()
	// A run that begins with the hold's bound passed is the run the bound was due for: the next
	// one waits the backoff, whatever this one meets (recoveryHoldLeft).
	if !w.recoveryHeldSince.IsZero() && time.Since(w.recoveryHeldSince) >= w.reads().holdBound {
		w.recoveryBoundChecked = true
	}
	repos := make(map[string]bool, len(w.recovering)+len(w.unread))
	maps.Copy(repos, w.recovering)
	// unread is each repository GitHub has not answered for as the pass takes its set: the pass
	// lists Dispatch before any answer for it, so the resolution its listing shows may be one
	// Dispatch no longer gives once GitHub answers (deferUnreadIssues).
	unread := make(map[string]bool, len(w.unread))
	for repo := range w.unread {
		repos[repo] = true
		unread[repo] = true
	}
	taken := make(map[string]map[string]bool, len(repos))
	// silenced is every issue taken from the set, by key, with the repository it was taken for.
	silenced := map[string]string{}
	waits := make(map[string]map[string]releaseWait, len(repos))
	// marks is each listed repository's last mark as the pass takes its set (unreadMarks, zero
	// for none), which settleRecovery compares to let a repository go only where no preparation
	// left it unread while the pass ran.
	marks := make(map[string]uint64, len(repos))
	for repo := range repos {
		if keys := w.silenced[repo]; len(keys) != 0 {
			taken[repo] = keys
			for key := range keys {
				silenced[key] = repo
			}
			delete(w.silenced, repo)
		}
		if held := w.releaseWaits[repo]; len(held) != 0 {
			waits[repo] = maps.Clone(held)
		}
		marks[repo] = w.unreadMarks[repo]
	}
	w.recoveringMu.Unlock()
	if len(repos) == 0 {
		return
	}
	names := slices.Sorted(maps.Keys(repos))
	attempt, cancel := context.WithTimeout(ctx, w.callBounds().attempt)
	defer cancel()
	issues, err := w.dispatch.ListIssues(attempt, w.dispatchProject, nil)
	// deferred is each issue of the listing that the pass reads GitHub for and does not record:
	// unrecorded, in scope, one admission would record (intake.DispatchIssue.AdmissionBound), and
	// resolved to a repository still unread as the pass took its set. An issue admission would not
	// record reads GitHub for nothing (prepareUnrecorded), so it is reconciled as before: noted
	// silent, it would keep its repository listed for ever, since nothing would ever record it.
	var deferred []dispatch.IssueSummary
	// scopedOn is the repository that brought each issue of the scope into it (recoveredOn).
	scopedOn := map[string]string{}
	var refused []string
	if err == nil {
		scope := recoveredOn(repos, silenced, issues)
		refused, _, err = w.reconcileListing(attempt, issues, func(records map[string]*record.Issue, summary dispatch.IssueSummary) bool {
			repo, in := scope(records, summary)
			if !in {
				return false
			}
			scopedOn[summary.Key] = repo
			if records[summary.Key] == nil && intake.ListedIssue(summary).AdmissionBound() && unread[strings.ToLower(summary.ResolvedRepo)] {
				deferred = append(deferred, summary)
				return false
			}
			return true
		}, false)
	}
	if err != nil {
		w.putBackSilenced(taken)
		w.log.Warn("workflow: the issues of the repositories to recover were not recovered from Dispatch's listing; recovering them again",
			"repositories", names, "error", err)
		return
	}
	if len(refused) != 0 {
		kept := make(map[string]map[string]bool, len(refused))
		for _, key := range refused {
			repo := scopedOn[key]
			if kept[repo] == nil {
				kept[repo] = map[string]bool{}
			}
			kept[repo][key] = true
		}
		w.putBackSilenced(kept)
		w.log.Info("workflow: the recovery's listing was older than an issue fact the daemon applied for these issues, so they stay in the scope of its next pass",
			"issues", refused)
	}
	w.deferUnreadIssues(ctx, attempt, deferred)
	answered, told, dropped := w.settleRecovery(names, waits, marks)
	held := w.admission != nil && w.admission.Held()
	// heldBack is whether this pass put repositories it would let go back for the hold, which
	// keeps the hold's clock running for them: a pass that otherwise commits must not reset it.
	heldBack := false
	if waiting := waitingLetGo(dropped); len(waiting) != 0 {
		// The listing waits on the consumer (admission's pending), so a child it records is not
		// recorded yet: telling an architect now that nothing will ever record one would be
		// false of a child this very listing is about to record. Those repositories are left
		// unread with their waits, and a later pass lets them go once the hold has released, or
		// tells them once the hold has lasted reads().holdBound, on the clock the waits of the
		// repositories to recover are told on: a hold that never releases would otherwise keep
		// them untold, and listed again on the backoff, for the life of the daemon.
		if held && !w.heldPastBound() {
			w.putBackLetGo(waiting)
			heldBack = true
			w.log.Info("workflow: the recovery's listing waits on the Dispatch consumer, so the repositories it would stop reading GitHub for are read again until it is released",
				"repositories", letGoNames(waiting))
		} else if err := w.tellLetGoWaits(attempt, waiting, issues); err != nil {
			w.putBackLetGo(waiting)
			w.putBackSilenced(taken)
			w.log.Warn("workflow: the architects of the children left on repositories the daemon stops reading GitHub for were not told, so the repositories stay unread and a later pass tells them",
				"repositories", letGoNames(waiting), "error", err)
			return
		}
	}
	if len(told) != 0 && held {
		// The listing waits on the consumer (admission's pending), so a child it records is not
		// recorded yet: the waits are told once it is released, or once the hold has lasted
		// reads().holdBound, whichever comes first. The recovery itself runs again until the
		// hold releases, so its silenced issues stay in its scope.
		w.putBackSilenced(taken)
		if !w.heldPastBound() {
			w.log.Info("workflow: the recovery's listing waits on the Dispatch consumer; its release waits are told once it is released", "repositories", answered)
			return
		}
		if err := w.tellReleaseWaits(attempt, answered, told); err != nil {
			w.log.Warn("workflow: the release waits of a recovery held past its bound were not told; telling them again", "repositories", answered, "error", err)
			return
		}
		w.log.Warn("workflow: the recovery's listing has waited on the Dispatch consumer past its bound, so its release waits still unrecorded are told now",
			"repositories", answered, "bound", w.reads().holdBound.String())
		w.recoveringMu.Lock()
		for _, repo := range answered {
			for key := range waits[repo] {
				delete(w.releaseWaits[repo], key)
			}
		}
		w.recoveringMu.Unlock()
		return
	}
	if err := w.tellReleaseWaits(attempt, answered, told); err != nil {
		w.putBackSilenced(taken)
		w.log.Warn("workflow: the release waits of the repositories GitHub answered for again, or that GitHub's answer for another name answers for, were not told; recovering them again",
			"repositories", answered, "error", err)
		return
	}
	w.recoveringMu.Lock()
	if !heldBack {
		w.recoveryHeldSince, w.recoveryBoundChecked = time.Time{}, false
	}
	for _, repo := range answered {
		delete(w.recovering, repo)
		for key := range waits[repo] {
			delete(w.releaseWaits[repo], key)
		}
	}
	w.recoveringMu.Unlock()
	if len(answered) != 0 {
		w.log.Info("workflow: recovered the issues of the repositories GitHub answered for again, or that GitHub's answer for another name answers for", "repositories", answered)
	}
}

// deferUnreadIssues reads GitHub for the repository each of issues resolves to and records none of
// them: each is an unrecorded issue of a recovery's listing whose repository GitHub had not
// answered for when the pass took its set (recoverRepositories), so the listing was read before any
// answer, and the resolution it shows is Dispatch's from before GitHub answered. The preparation
// is still this pass's, since it is what reads GitHub for such a repository (prepareRead): an
// answer moves the repository to the repositories to recover and wakes the next pass
// (readAnswered), and a failure leaves it unread for the refresher's backoff (leaveUnread). Each
// issue is noted silent for the repository its listing showed (noteUnread), so it stays in the
// scope of the pass after this one (recoveredOn), whose listing is read after the answer and takes
// the issue wherever Dispatch resolves it then; and since something fell silent for the
// repository, this pass does not count it recovered (settleRecovery).
//
// A repository an entry already answers for (lookup) — a configured pair's `from` the boot's
// listing left unread while its `to` is recorded on, or a name another read recorded GitHub's
// answer under — is one the preparation reads GitHub for no further (prepareUnrecorded), so no
// read of it would ever drop its marker: the issue would be deferred again at every pass, and
// never recorded, for the life of the daemon. The entry is GitHub's answer for it, so the marker
// is dropped here as an answer drops it (readAnswered), which moves the repository to the
// repositories to recover and wakes the next pass; that pass finds it no longer unread and
// records the issue through the entry. Where the preparation's own answer dropped the marker
// already, readAnswered does nothing.
//
// The preparations read under attempt, the pass's own bound (callBounds), which covered its
// listing and its reconcile too; ctx is the refresher's. Once attempt has ended, no issue is
// prepared any longer, since every later read would fail at once on the ended context, but every
// issue still takes the steps made in memory, the entry's drop and the note: a repository a pass
// lists stays held only because each issue deferred on it is noted silent (settleRecovery), so an
// issue passed by without its note would let a repository with that todo issue on it go. The
// issues the deadline left, with their repositories, are logged in one Warn for the pass, so a
// slow pass shows without a line per issue. Nothing is logged once ctx has ended, which is the
// daemon stopping.
func (w *workflowRuntime) deferUnreadIssues(ctx, attempt context.Context, issues []dispatch.IssueSummary) {
	var left []string
	leftOn := map[string]bool{}
	for _, summary := range issues {
		err := attempt.Err()
		if err == nil {
			_, err = w.prepareUnrecorded(attempt, intake.ListedIssue(summary), false)
		}
		var limited *intake.RetryLater
		switch {
		case err == nil:
			// The preparation returned no error, so nothing is logged for this issue.
		case attempt.Err() != nil:
			// The pass's deadline ended before this read or cut it short, and the one Warn below
			// names it.
			left, leftOn[strings.ToLower(summary.ResolvedRepo)] = append(left, summary.Key), true
		case errors.As(err, &limited):
			w.log.Warn("workflow: GitHub answered the recovery's read for the repository an unrecorded issue names with its rate limit; the next pass reads it again",
				"issue", summary.Key, "repo", summary.ResolvedRepo, "wait", limited.After.String(), "error", err)
		default:
			w.log.Warn("workflow: the recovery did not read GitHub for the repository an unrecorded issue names; the next pass reads it again",
				"issue", summary.Key, "repo", summary.ResolvedRepo, "error", err)
		}
		if _, recorded := w.repositories.lookup(summary.ResolvedRepo); recorded {
			// A name Parse refuses holds no marker to drop: prepareRead refuses it rather than
			// leaving it unread.
			if repo, err := ghrepo.Parse("the repository Dispatch resolves "+summary.Key+" to", summary.ResolvedRepo); err == nil {
				w.readAnswered(repo)
			}
		}
		w.noteUnread(summary.Key, summary.ResolvedRepo)
	}
	if len(left) != 0 && ctx.Err() == nil {
		w.log.Warn("workflow: the recovery's deadline ended before it read GitHub for the repositories these unrecorded issues name; the next pass reads them again",
			"issues", left, "repositories", slices.Sorted(maps.Keys(leftOn)), "deadline", w.callBounds().attempt.String())
	}
}

// heldPastBound is whether a recovery's listing, found held now with release waits to tell, has
// been held for reads().holdBound: the clock starts at the first pass that finds it so
// (recoveryHeldSince) and runs on across holds released and made again, so a hold that flaps is
// told at the bound all the same. The waits of the repositories to recover and of the repositories
// a pass would let go run on this one clock (recoveryHoldLeft).
func (w *workflowRuntime) heldPastBound() bool {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	if w.recoveryHeldSince.IsZero() {
		w.recoveryHeldSince = time.Now()
	}
	return time.Since(w.recoveryHeldSince) >= w.reads().holdBound
}

// settleRecovery is, of names, the repositories a pass whose listing has applied recovered, with
// the release waits to tell for them (of waits, each repository's as the pass began): each
// GitHub answered for (recovering) that is not left unread again and that nothing fell silent
// for since the pass took its silenced issues (recoverRepositories). A repository still unread
// is never one of them, whatever the pass did: its re-preparation's failure was swallowed
// (prepareRead), so the listing succeeded while GitHub answered nothing.
//
// It also lets go of each repository left unread with nothing fallen silent for it and no new
// mark: one no preparation will read GitHub for again. Every unrecorded issue admission would
// record on a repository unread as the pass took its set is in the listing's scope (recoveredOn)
// and deferred, and the deferral notes it silent for the repository (deferUnreadIssues), so a
// repository left with nothing silent holds no such issue in the listing, its only one having
// left todo, or having lost its label and its parent, before a read answered. Nothing but an
// answer drops a marker otherwise (readAnswered), so the refresher would list the whole project on
// its backoff, up to every 10 min, for ever. An issue that comes back to todo on it is prepared
// afresh and leaves it unread again if GitHub still does not answer.
//
// What a release left to that repository's recovery is taken out with its marker, in this one
// step, and returned for its architects to be told (letGo, tellLetGoWaits): the two belong
// together, since once the marker is gone no pass lists the repository again, so a wait left
// behind is one no recovery would ever read and no architect would ever hear of, while its
// release_children answered that the child was released. A telling that fails puts both back
// (putBackLetGo), so the next pass finds the repository as this one did.
//
// Neither is settled while a preparation marked the repository during the pass: its mark is not
// the one the pass took (marks, unreadMarks). A marker already present is no evidence that nothing
// happened, since leaveUnread writes nothing new over one, and the pass's own window is where it
// matters: an issue a person moves to todo after the listing was read is prepared, finds GitHub
// failing and the marker held, and its apply then waits on the fact lock the pass's reconcile
// holds, so it notes its silence only after this settles. Let go then, the repository is listed by
// no later pass, and the note is one nothing reads again: the issue stands unrecorded, which is
// the defect readAnswered's recovery exists to end. Kept, it is listed again on the backoff, with
// that issue in its scope. An answer GitHub gave during the pass marks the repository too
// (readAnswered), so a repository is counted recovered only by a pass that began after it.
func (w *workflowRuntime) settleRecovery(names []string, waits map[string]map[string]releaseWait, marks map[string]uint64) (answered []string, told map[string]releaseWait, dropped []letGo) {
	told = map[string]releaseWait{}
	w.recoveringMu.Lock()
	for _, repo := range names {
		reason, unread := w.unread[repo]
		quiet := len(w.silenced[repo]) == 0 && w.unreadMarks[repo] == marks[repo]
		switch {
		case unread:
			if !quiet {
				continue
			}
			dropped = append(dropped, letGo{repo: repo, reason: reason, waits: w.releaseWaits[repo]})
			delete(w.unread, repo)
			delete(w.releaseWaits, repo)
			delete(w.unreadMarks, repo)
		case w.recovering[repo] && quiet:
			answered = append(answered, repo)
			maps.Copy(told, waits[repo])
			delete(w.unreadMarks, repo)
		}
	}
	w.recoveringMu.Unlock()
	if len(dropped) != 0 {
		w.log.Info("workflow: no issue is left for a preparation to read GitHub for on these repositories GitHub did not answer for, so the daemon stops reading them again",
			"repositories", letGoNames(dropped))
	}
	return answered, told, dropped
}

// letGo is a repository a pass stopped waiting for GitHub to answer for (settleRecovery), with
// everything that left the daemon's memory with its marker: the reason it was left unread, and
// the children a release_children left to its recovery, by key.
type letGo struct {
	repo   string
	reason string
	waits  map[string]releaseWait
}

// waitingLetGo is each of dropped a release left a child to: the repositories whose letting go
// an architect is owed a word about. A repository no release waits on is let go whatever the
// pass found, since there is nobody to tell.
func waitingLetGo(dropped []letGo) []letGo {
	var waiting []letGo
	for _, gone := range dropped {
		if len(gone.waits) != 0 {
			waiting = append(waiting, gone)
		}
	}
	return waiting
}

// letGoNames is the repository of each of dropped, as the refresher logs them.
func letGoNames(dropped []letGo) []string {
	names := make([]string, 0, len(dropped))
	for _, gone := range dropped {
		names = append(names, gone.repo)
	}
	return names
}

// putBackLetGo leaves each repository of dropped unread again, with the children a release left
// to its recovery, when the telling that goes with letting it go did not reach the architects
// (tellLetGoWaits): the marker and those waits leave together or not at all, so a pass that
// could not tell them leaves the next one exactly what it found. A marker a preparation wrote
// since the pass let the repository go is kept as it stands, with the mark it carries.
func (w *workflowRuntime) putBackLetGo(dropped []letGo) {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	for _, gone := range dropped {
		if w.unread == nil {
			w.unread = map[string]string{}
		}
		if _, marked := w.unread[gone.repo]; !marked {
			w.unread[gone.repo] = gone.reason
		}
		if len(gone.waits) == 0 {
			continue
		}
		if w.releaseWaits == nil {
			w.releaseWaits = map[string]map[string]releaseWait{}
		}
		if w.releaseWaits[gone.repo] == nil {
			w.releaseWaits[gone.repo] = map[string]releaseWait{}
		}
		maps.Copy(w.releaseWaits[gone.repo], gone.waits)
	}
}

// putBackSilenced returns to the silenced set the issues a pass took out of it
// (recoverRepositories) when the pass does not finish, or that it did not finish because its
// listing was older than an issue fact of theirs the daemon applied, beside any noted since.
func (w *workflowRuntime) putBackSilenced(taken map[string]map[string]bool) {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	for repo, keys := range taken {
		if w.silenced == nil {
			w.silenced = map[string]map[string]bool{}
		}
		if w.silenced[repo] == nil {
			w.silenced[repo] = map[string]bool{}
		}
		maps.Copy(w.silenced[repo], keys)
	}
}

// releaseWait is a child release_children left unrecorded while a repository was unread
// (awaitRecovery): the tree it was released in, and its Dispatch parent.
type releaseWait struct {
	tree, parent string
}

// noteUnread is the workflow's Config.NoteUnread: key's apply said nothing because resolved was
// unread. It is called inside the apply's transaction, so it is noted before any recovery can
// take resolved's issues, under the fact lock, and so before that recovery's scope is
// read. A rolled-back apply leaves a note that only takes an unrecorded issue into the scope.
//
// deferUnreadIssues calls it too, for an issue of a recovery's listing that no apply ran on, after
// that pass's reconcile committed and outside the fact lock. That is safe because the refresher
// runs one recovery pass at a time, so the next pass takes the set only after this one returns,
// with the note in it.
func (w *workflowRuntime) noteUnread(key, resolved string) {
	repo := strings.ToLower(resolved)
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	if w.silenced == nil {
		w.silenced = map[string]map[string]bool{}
	}
	if w.silenced[repo] == nil {
		w.silenced[repo] = map[string]bool{}
	}
	w.silenced[repo][key] = true
}

// leaveUnread records that GitHub did not answer the reads a preparation made for repo
// (prepareRead): the issue's apply says nothing and records nothing, and the refresher lists the
// repository's issues again on reads().retry's backoff (refreshRepositories, whose third job
// runs while unreadReasons names any), each listing's preparation reading GitHub again, and
// recovers the issues it left from Dispatch's listing (recoverRepositories) once a read answers.
//
// The recovery is woken only when nothing reads the repository again already: it was not left
// unread before, and it is not among the repositories to recover (recovering), which the
// refresher recovers of its own on the same backoff. The marker is dropped by an answer
// (readAnswered), which wakes a recovery of its own, or by a recovery that finds nothing left on
// the repository for a preparation to read GitHub for (settleRecovery). So a GitHub that keeps
// failing is read again on the backoff alone, and one that fails and answers by turns runs at
// most one recovery between two of the backoff's own: the recovery's own re-preparation finds the
// marker still here, or the repository still to recover, and asks for nothing, which is what
// keeps the two out of a loop.
//
// It says so once: when the repository was not left unread before, or was left so by the boot's
// listing, which asked GitHub nothing (unreadAtBoot), since this is then the first read of it
// GitHub failed.
func (w *workflowRuntime) leaveUnread(repo ghrepo.Repository, reason string) {
	if previous, held := w.markUnread(repo, reason); held && previous != unreadAtBoot {
		return
	}
	w.log.Warn("workflow: GitHub did not answer for the repository an issue names, so the issue is left and the repository read again",
		"repo", repo.String(), "reason", reason)
}

// leaveForRecovery leaves repo, a repository no entry records issues on that a todo issue of the
// boot's listing resolves to, unread without a read of GitHub (prepareListed says why). It writes the
// marker leaveUnread writes, under the same rules, so it is one kind of unread repository and not
// a second: the refresher's recovery (recoverRepositories) lists the issues on it and its own
// preparation reads GitHub, as for a repository whose reads went unanswered, and lets it go only
// where settleRecovery would let that one go. The issue's apply at the boot says nothing, records
// nothing and is noted for that recovery (noteUnread). No release wait is held on the repository
// at the boot, since a restart loses them all, so a recovery that lets it go — its issue having
// left todo before GitHub answered — tells an architect only of a child released after the boot,
// and what its notice says is true of that child: no todo issue labelled for Legion or under a
// parent of its own project names the repository any longer.
func (w *workflowRuntime) leaveForRecovery(repo ghrepo.Repository) {
	if _, held := w.markUnread(repo, unreadAtBoot); held {
		return
	}
	w.log.Info("workflow: the boot's listing reads GitHub for no repository, so the issues on this one are left for the recovery after the boot to read it",
		"repo", repo.String())
}

// unreadAtBoot is why the boot's listing leaves a repository unread (leaveForRecovery).
const unreadAtBoot = "GitHub has not been read for it yet: the boot's listing reads GitHub for no repository, and the recovery after the boot reads it"

// markUnread leaves repo unread with reason, and wakes the refresher's recovery, which reads it
// again (recoverRepositories), unless something reads it again already: it was left unread
// before, or it is among the repositories to recover (recovering), which the refresher recovers
// again of its own. It answers the reason the repository was left unread with before, and
// whether it was.
//
// Every call marks the repository afresh (unreadMarks), the marker held before or not: a marker
// already present says nothing about whether a preparation failed since a pass took its set, and
// leaveUnread's callers return at once when it was, so the mark is the one trace the pass can
// compare (settleRecovery).
func (w *workflowRuntime) markUnread(repo ghrepo.Repository, reason string) (previous string, held bool) {
	key := strings.ToLower(repo.String())
	w.recoveringMu.Lock()
	previous, held = w.unread[key]
	recovering := w.recovering[key]
	if w.unread == nil {
		w.unread = map[string]string{}
	}
	w.unread[key] = reason
	w.markLocked(key)
	w.recoveringMu.Unlock()
	if !held && !recovering {
		wake(w.recoverWake)
	}
	return previous, held
}

// markLocked gives repo a mark no repository has held before (unreadMarked), so a mark that
// changed is told from one that did not by equality alone, however often a repository is marked,
// let go and marked again. Its caller holds recoveringMu.
func (w *workflowRuntime) markLocked(repo string) {
	if w.unreadMarks == nil {
		w.unreadMarks = map[string]uint64{}
	}
	w.unreadMarked++
	w.unreadMarks[repo] = w.unreadMarked
}

// readAnswered drops repo from the repositories left unread: GitHub answered the preparation's
// reads, whether the answer recorded the issue or refused it, so nothing waits on a read of it
// any longer. deferUnreadIssues calls it with no read, for a repository an entry already answers
// for (lookup): that entry is GitHub's answer, and no read of the repository would ever come to
// drop the marker. A repository that was left unread is moved to the repositories to recover
// (recovering), and the refresher's recovery is woken to recover it (recoverRepositories). The
// issues the earlier preparations left said nothing and recorded nothing,
// and the preparation that got the answer may be another issue's event: dropping the marker
// alone took the repository out of every recovery, and those issues stood unadmitted until the
// next boot.
func (w *workflowRuntime) readAnswered(repo ghrepo.Repository) {
	key := strings.ToLower(repo.String())
	w.recoveringMu.Lock()
	_, waiting := w.unread[key]
	if waiting {
		delete(w.unread, key)
		if w.recovering == nil {
			w.recovering = map[string]bool{}
		}
		w.recovering[key] = true
		// A pass already running took its set before this answer, so it may have listed the
		// repository before the issues the answer frees were in its scope: the mark keeps it from
		// counting the repository recovered, and the wake below runs the pass that does.
		w.markLocked(key)
	}
	w.recoveringMu.Unlock()
	if waiting {
		wake(w.recoverWake)
	}
}

// unreadReasons is every repository whose reads GitHub has not answered, as the refresher logs
// what it waits on: while any is, it recovers again of its own, its listing's preparations
// reading GitHub again, and so recovers the issues each left.
func (w *workflowRuntime) unreadReasons() []string {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	reasons := make([]string, 0, len(w.unread))
	for repo, reason := range w.unread {
		reasons = append(reasons, repo+": "+reason)
	}
	slices.Sort(reasons)
	return reasons
}

// awaitRecovery is api.Options.AwaitRecovery: child, released in tree under parent, is left
// unrecorded while repo is unread, and the recovery of repo tells an architect if it is still
// unrecorded then (tellReleaseWaits). It answers whether it held the wait, which is whether repo is
// unread now: no entry records issues on it (lookup), and GitHub's reads for it went unanswered
// (the marker). A repository a pass has stopped waiting on since release_children read it unread
// (settleRecovery) is no longer, and a wait held on it would be read by no recovery and told to no
// architect, so it is refused and the route falls back to the child-release retry.
//
// Both readings, the entry's and the marker, are made under recoveringMu, the lock a pass takes
// its set and its waits under (recoverRepositories) and settleRecovery drops the marker under, so
// the answer and the filing are one step against them. With the reads made outside the lock, a
// call descheduled between the two read the repository unread, then filed the wait after the pass
// had taken its set, or after it had committed: no pass held the repository to recover any
// longer, so the child was told to no architect and recorded by nothing until the next boot.
// Nesting the repository state's lock (repositories.mu) inside this one is sound: nothing holding
// the state's lock ever takes recoveringMu, since the state calls out to nothing.
func (w *workflowRuntime) awaitRecovery(repo, tree, child, parent string) bool {
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	if _, recorded := w.repositories.lookup(repo); recorded {
		return false
	}
	repo = strings.ToLower(repo)
	if _, unread := w.unread[repo]; !unread {
		return false
	}
	if w.releaseWaits == nil {
		w.releaseWaits = map[string]map[string]releaseWait{}
	}
	if w.releaseWaits[repo] == nil {
		w.releaseWaits[repo] = map[string]releaseWait{}
	}
	w.releaseWaits[repo][child] = releaseWait{tree: tree, parent: parent}
	return true
}

// tellReleaseWaits tells the architects of the children of waits the recovery of repos left
// unrecorded what to release again, each child with whether its parent is recorded now: one
// child-release-stalled notice for each issue a child's notice is queued on, which is its parent
// when the record holds that parent in the child's tree, and else the tree root. The owner walk
// takes a notice on the parent to the architect that owns the parent, which is the architect that
// releases the parent's children; a parent the record does not hold, or holds in another tree, has
// no architect of this tree, so the child is the tree's architect's to release.
func (w *workflowRuntime) tellReleaseWaits(ctx context.Context, repos []string, waits map[string]releaseWait) error {
	why := fmt.Sprintf("GitHub answered for %s again, or GitHub's answer for another name answers for it, and the daemon recovered its issues from Dispatch's listing, but these children a release_children released while it was unread are still not recorded",
		strings.Join(repos, ", "))
	return w.tellWaitingArchitects(ctx, why, waits,
		func(child string, wait releaseWait, parentRecorded bool) string {
			if !parentRecorded {
				return fmt.Sprintf("%s (%s)", child, releaseParentFirst(child, wait))
			}
			return fmt.Sprintf("%s (its parent %s is recorded now: release %s again)", child, wait.parent, child)
		})
}

// tellLetGoWaits tells the architects, in the same notices tellReleaseWaits writes, which children a
// release_children left to the recovery of the repositories a pass has just let go
// (settleRecovery), so that no recovery will ever record them. The notice opens with why the
// repositories were let go, since that is what decides what is true of them: no todo issue
// labelled for Legion or under a parent of its own project names any of them now, the only issues
// whose preparation reads GitHub for such a repository. Its notices are written in one transaction.
//
// Each child is named with the status listing, Dispatch's own project listing of this pass, gives
// it, since that status is why nothing records it: a child a person moved out of todo is recorded
// again only once it is todo again. A child whose parent the workflow does not record is named
// with that parent instead, as tellReleaseWaits names it: a release_children files a child under
// its parent's unread repository when the parent is what waits (enterOnUnreadRepository), and the
// child, todo all along, is recorded only under a recorded parent, so the step is the parent's
// release first. A child no wait is left for is told nothing, and so is a repository whose waits
// are empty.
//
// It is the pair of tellReleaseWaits and not a second telling of its kind: the two share one
// body, which decides which children are still unrecorded, reads each one's parent and writes one
// notice per issue a child's notice is queued on, and differ in the reason's opening and in the line each child is named on
// alone. The architect hears child-release-stalled either way, so no reader of the notices learns
// a new kind.
func (w *workflowRuntime) tellLetGoWaits(ctx context.Context, dropped []letGo, listing []dispatch.IssueSummary) error {
	var repos []string
	waits := map[string]releaseWait{}
	for _, gone := range dropped {
		if len(gone.waits) == 0 {
			continue
		}
		repos = append(repos, gone.repo)
		maps.Copy(waits, gone.waits)
	}
	if len(waits) == 0 {
		return nil
	}
	listed := make(map[string]string, len(listing))
	for _, summary := range listing {
		listed[summary.Key] = summary.Status
	}
	why := fmt.Sprintf("the daemon no longer waits for GitHub to answer for %s, because no todo issue labelled for Legion or under a parent of its own project names it now; these children a release_children released while it was unread were never recorded",
		strings.Join(repos, ", "))
	return w.tellWaitingArchitects(ctx, why, waits, func(child string, wait releaseWait, parentRecorded bool) string {
		status := listed[child]
		if status == "" {
			status = "no longer listed"
		}
		if !parentRecorded {
			return fmt.Sprintf("%s (%s in Dispatch now, and %s)", child, status, releaseParentFirst(child, wait))
		}
		return fmt.Sprintf("%s (%s in Dispatch now: release it again once it is todo)", child, status)
	})
}

// releaseParentFirst is the step for a child whose parent the workflow does not record, which
// tellReleaseWaits and tellLetGoWaits both name it with: the daemon records a child only under a
// recorded parent.
func releaseParentFirst(child string, wait releaseWait) string {
	return fmt.Sprintf("its parent %s is not recorded: release %s first, then %s", wait.parent, wait.parent, child)
}

// tellWaitingArchitects is the body tellReleaseWaits and tellLetGoWaits share: one
// child-release-stalled notice for each issue a child's notice is queued on, naming every child of
// waits the workflow still does not record, as why opens the notice and line names each child,
// with whether the workflow records that child's parent, read here once for both callers.
// A child's notice is queued on its parent when the record holds that parent in the child's tree,
// and else on the tree root, so the owner walk takes it to the architect that releases the
// parent's children, or to the tree's architect where no architect of the tree owns the parent
// (tellReleaseWaits). A child recorded since is told nothing; its record's own notices carry it. Every notice is written in one transaction, so a
// failure tells no architect anything and the caller's put-back leaves nothing half told, and
// nothing is written where every child is recorded.
func (w *workflowRuntime) tellWaitingArchitects(ctx context.Context, why string, waits map[string]releaseWait,
	line func(child string, wait releaseWait, parentRecorded bool) string) error {
	type notice struct{ issue, reason string }
	var notices []notice
	byIssue := map[string][]string{}
	for _, child := range slices.Sorted(maps.Keys(waits)) {
		wait := waits[child]
		recorded, err := w.recordOf(ctx, child)
		if err != nil {
			return err
		}
		if recorded != nil {
			continue
		}
		parent, err := w.recordOf(ctx, wait.parent)
		if err != nil {
			return err
		}
		on := wait.tree
		if parent != nil && parent.Tree == wait.tree {
			on = parent.Key
		}
		byIssue[on] = append(byIssue[on], line(child, wait, parent != nil))
	}
	for _, issue := range slices.Sorted(maps.Keys(byIssue)) {
		notices = append(notices, notice{issue: issue, reason: why + ": " + strings.Join(byIssue[issue], "; ")})
	}
	if len(notices) == 0 {
		return nil
	}
	now := time.Now().UTC()
	if err := store.Transact(ctx, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		for _, told := range notices {
			row, err := record.NewOutboxRow(told.issue, record.Notice{Kind: "child-release-stalled", Role: claim.RoleArchitect, Reason: told.reason}, now)
			if err != nil {
				return err
			}
			if err := w.records.Enqueue(ctx, tx, row); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("tell the architects of the children the recovery left unrecorded: %w", err)
	}
	return nil
}

// recoveredOn is recoverRepositories' scope over listing: an issue records does not hold whose
// repository repos names (lowercased), one of whose ancestors in listing resolves to one, or one
// silenced names, which maps each such key to the repository it was silenced for. It answers too
// the repository of repos that brings the issue in: its own, its ancestor's, or the one silenced
// names for it or for that ancestor.
func recoveredOn(repos map[string]bool, silenced map[string]string, listing []dispatch.IssueSummary) func(records map[string]*record.Issue, summary dispatch.IssueSummary) (string, bool) {
	byKey := make(map[string]dispatch.IssueSummary, len(listing))
	for _, summary := range listing {
		byKey[summary.Key] = summary
	}
	// on is the repository that brings key, resolving to resolved, into the scope, if any.
	on := func(key, resolved string) (string, bool) {
		if repo, noted := silenced[key]; noted {
			return repo, true
		}
		repo := strings.ToLower(resolved)
		return repo, repos[repo]
	}
	return func(records map[string]*record.Issue, summary dispatch.IssueSummary) (string, bool) {
		if records[summary.Key] != nil {
			return "", false
		}
		if repo, in := on(summary.Key, summary.ResolvedRepo); in {
			return repo, true
		}
		seen := map[string]bool{summary.Key: true}
		for parent := intake.ParentKey(summary.Parent); parent != "" && !seen[parent]; {
			above, listed := byKey[parent]
			if !listed {
				return "", false
			}
			if repo, in := on(parent, above.ResolvedRepo); in {
				return repo, true
			}
			seen[parent] = true
			parent = intake.ParentKey(above.Parent)
		}
		return "", false
	}
}

// repositoryUnread is whether the daemon is waiting on a read of resolved before it can record an
// issue on it: release_children's answer for a child whose apply recorded nothing
// (api.Options.RepositoryUnread), which that route reads as a recovery that is coming.
//
// One an entry records issues on is never unread: GitHub answered for both its installations and
// its name, and an issue on it is recorded from that answer. Any other is unread only while a
// preparation's reads went unanswered, or the boot's listing left it for the recovery to read,
// which is the marker leaveUnread and leaveForRecovery write and readAnswered drops, and which the
// refresher is reading GitHub for. A refused one is not, because nothing is reading GitHub for it
// and no recovery will record the child. So a child left by a refusal is answered as one the
// recovery will not record, and its architect is told to act rather than to wait.
func (w *workflowRuntime) repositoryUnread(resolved string) bool {
	if _, recorded := w.repositories.lookup(resolved); recorded {
		return false
	}
	w.recoveringMu.Lock()
	defer w.recoveringMu.Unlock()
	_, waiting := w.unread[strings.ToLower(resolved)]
	return waiting
}

// heardAtBoot is what GitHub intake hears when the boot opens it: every repository a record of
// the project names and each configured rename's partner of them (heardRepositories). It keeps
// that set and the repository caches' own (refreshCacheRepositories), so a record written after
// it widens both without reading the records again (hearRecorded).
func (w *workflowRuntime) heardAtBoot(ctx context.Context) ([]ghrepo.Repository, error) {
	var heard []ghrepo.Repository
	err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if heard, err = w.heardRepositories(ctx, tx); err != nil {
			return err
		}
		return w.refreshCacheRepositories(ctx, tx)
	})
	if err != nil {
		return nil, err
	}
	w.heardMu.Lock()
	defer w.heardMu.Unlock()
	w.heard.Store(&heard)
	return heard, nil
}

// hearRecorded has GitHub intake hear the repository an issue has just been recorded on, the
// runtime keep a repository cache of it, and legion state report it, from the moment a record
// first names it, with no restart. The workflow calls it inside the transaction that writes the
// record (workflow.Config.HearRepository), and the consumer's filters change once that
// transaction has committed and never before (store.OnCommit), so an admission rolled back
// subscribes to nothing. That is what keeps the stream call out of the transaction and out of the
// fact serializer as well (INFRA-3169): a commit hook runs after the commit returned the
// connection to the pool and released the advisory lock the serializer holds for the
// transaction's life (intake.ApplyFact, intake.SerializeFacts), so the call waits on JetStream
// holding neither. A write outside any commit scope — a test applying a record of its own —
// changes nothing here; the boot's own set covers it (heardAtBoot).
//
// A consumer update JetStream refuses leaves the record as it is, marks the heard set pending
// (heardPending) and wakes the refresher's fourth job, which publishes the set whole
// (republishHeard): nothing inside the transaction can fail on it, so no JetStream trouble rolls
// an admission back.
func (w *workflowRuntime) hearRecorded(ctx context.Context, recorded string) {
	if recorded == "" || !store.CommitScoped(ctx) {
		return
	}
	repo, err := ghrepo.Parse("GitHub's spelling of the repository an issue was recorded on", recorded)
	if err != nil {
		w.log.Warn("workflow: a record names a repository GitHub intake cannot hear", "repo", recorded, "error", err)
		return
	}
	store.OnCommit(ctx, func() {
		w.repositories.addLive(repo)
		w.cacheRepository(repo)
		w.hearOrPend(ctx, repo)
	})
}

// hearOrPend has GitHub intake hear repo (hearRepository), and where JetStream refuses the update,
// keeps repo for the next publication of the whole set (heardMissed), marks the set pending
// (heardPending) and wakes the refresher's fourth job, which publishes it (republishHeard).
func (w *workflowRuntime) hearOrPend(ctx context.Context, repo ghrepo.Repository) {
	if err := w.hearRepository(ctx, repo); err != nil {
		w.heardMu.Lock()
		w.heardMissed = append(w.heardMissed, repo)
		w.heardMu.Unlock()
		w.heardPending.Store(true)
		wake(w.heardWake)
		w.log.Warn("workflow: GitHub intake was not told of a repository the daemon works, so the refresher publishes the whole heard set again",
			"repo", repo.String(), "error", err)
	}
}

// hearRepository adds repo to what GitHub intake hears, through the one route the runtime
// reaches that call by (updateSubscription). A repository the held set already names (heard)
// costs one atomic load of the set and a comparison of owner and name, without case, against each
// repository in it: no lock, no allocation and no call. So the ordinary recording, on a
// repository another record already named, waits on nothing and asks JetStream nothing; a
// recording runs on the Dispatch consumer's goroutine or in release_children's handler, so a lock
// taken first would have intake stand still behind every publication of the set.
//
// Answering from the held set without the lock is sound because that set is what intake was last
// told and it only grows: every write of it holds heardMu — the boot's (heardAtBoot), the whole
// set published again (republishHeard, which adds the records' repositories to the set it holds
// and drops none) and an addition here — and stores the set only once intake has taken it. Adding
// a repository takes heardMu, so an addition and a publication never overwrite one another's set:
// the held set is read again under the lock, since a publication that ran while this call waited
// may hold the repository by then, and a publication whose read of the records missed a record
// committed meanwhile is followed by that record's own call here, which finds its repository
// missing and adds it.
func (w *workflowRuntime) hearRepository(ctx context.Context, repo ghrepo.Repository) error {
	if heardNames(w.heard.Load(), repo) {
		return nil
	}
	w.heardMu.Lock()
	defer w.heardMu.Unlock()
	held := w.heard.Load()
	if heardNames(held, repo) {
		return nil
	}
	var current []ghrepo.Repository
	if held != nil {
		current = *held
	}
	heard := append(slices.Clip(current), repo)
	slices.SortFunc(heard, func(a, b ghrepo.Repository) int {
		return strings.Compare(strings.ToLower(a.String()), strings.ToLower(b.String()))
	})
	update, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.callBounds().attempt)
	defer cancel()
	if err := w.updateSubscription(update, heard); err != nil {
		return err
	}
	w.heard.Store(&heard)
	w.log.Info("legion workflow hears a repository it works", "repo", repo.String(), "heard", repositoryNames(heard))
	return nil
}

// updateSubscription has GitHub intake hear repositories: the one route the runtime reaches
// intake's SetRepositories by — the whole set published again (republishHeard) and a repository
// added (hearRepository) both publish through it — so no caller escapes the stand-in a test puts in
// its place (setRepositories, which the boot leaves nil because the daemon's own answer is the
// consumers it opened). It is called under no transaction of the pool: the call reaches JetStream
// and, for a durable consumer that is missing, the pool itself (INFRA-3169).
func (w *workflowRuntime) updateSubscription(ctx context.Context, repositories []ghrepo.Repository) error {
	if w.setRepositories != nil {
		return w.setRepositories(ctx, repositories)
	}
	return w.consumers.SetRepositories(ctx, repositories)
}

// heardNames is whether held, a set the daemon publishes to its readers — the one GitHub intake
// was given (heard), or the cache set (cacheRepos) — names repo, compared without case as GitHub
// compares names. A nil set, before the boot has published one, names nothing.
func heardNames(held *[]ghrepo.Repository, repo ghrepo.Repository) bool {
	if held == nil {
		return false
	}
	return slices.ContainsFunc(*held, func(name ghrepo.Repository) bool {
		return strings.EqualFold(name.Owner(), repo.Owner()) && strings.EqualFold(name.Name(), repo.Name())
	})
}

// cacheRepositories is the repositories the runtime keeps a repository cache of, read at every
// orphan sweep and handed to it as a function that performs no I/O
// (sandbox.Options.CacheRepositories): the repositories of the project's live issue records, which
// is where the work is, and each repository a launch worked since the last read of them
// (workLaunched). A repository gets its cache — one volume and one pod — from the moment a record
// names it, and loses it after its retention once no live record names it. Before the first read
// of the records it is none.
func (w *workflowRuntime) cacheRepositories() []ghrepo.Repository {
	if cached := w.cacheRepos.Load(); cached != nil {
		return *cached
	}
	return nil
}

// refreshCacheRepositories reads the cache set again: the repository of every live issue record of
// the project (record.Store.LiveIssues), as tx reads them. It runs at the boot (heardAtBoot) and at
// every read of the live records (refreshLive), so a repository whose last issue is done leaves
// the set at the next read and its cache retires after its retention; a repository a record first
// names joins it at the recording itself (hearRecorded), and one a launch works at the launch
// (workLaunched), until the next read.
//
// The same read gives the repository state the repositories the live records name
// (repositories.setLive), which the refresher reads again while their answers are bad (badLive).
// legion state reads the live records itself, in the state's own snapshot (source.State), and
// names their repositories by the same rule (repositoriesOf), so a daemon that boots over
// a live tree reports its repository from the records alone, before any event of it.
func (w *workflowRuntime) refreshCacheRepositories(ctx context.Context, tx pgx.Tx) error {
	issues, err := w.records.LiveIssues(ctx, tx, w.dispatchProject)
	if err != nil {
		return fmt.Errorf("read the repositories the project's live records name for the repository caches: %w", err)
	}
	live, err := repositoriesOf(issues)
	if err != nil {
		return err
	}
	w.cacheReposMu.Lock()
	w.storeCacheRepositories(live)
	w.cacheReposMu.Unlock()
	w.repositories.setLive(live)
	return nil
}

// repositoriesOf is the repository each of issues, any slice of records, names, once each by its
// lowercased <owner>/<name>, as the record keeps GitHub's spelling of it (record.Issue.GitHubRepo),
// the first record's spelling where several name one; a record that keeps none names nothing, and
// one whose spelling is no <owner>/<name> refuses the read, naming the issue. It is the one reading
// of the repositories records name: the live records' for the cache set and the repository state's
// live set (refreshCacheRepositories) and for legion state's repositories block (source.State),
// and every record's for what GitHub intake hears (heardRepositories) and for the refresher's
// preparation at its start (recordedRepositories).
func repositoriesOf(issues []record.Issue) (map[string]ghrepo.Repository, error) {
	live := map[string]ghrepo.Repository{}
	for _, issue := range issues {
		if issue.GitHubRepo == "" {
			continue
		}
		if _, held := live[strings.ToLower(issue.GitHubRepo)]; held {
			continue
		}
		repo, err := ghrepo.Parse("GitHub's spelling of the repository of "+issue.Key, issue.GitHubRepo)
		if err != nil {
			return nil, err
		}
		live[strings.ToLower(repo.String())] = repo
	}
	return live, nil
}

// cacheRepository adds repo to the cache set, for a record that first names it or a launch that
// works it: the sweep makes its cache at its next pass, with no restart. A repository the set
// already names costs one atomic load of the set and a comparison against each repository in it
// (heardNames), with no lock and no allocation, since every answer for an issue the workflow does
// not record adds its repository (unrecordedRepository), a tmux pane's credential refresh at each
// tick among them. Two records committed at once run their commit hooks on two goroutines, so the
// read and the write of an addition are one step (cacheReposMu) and neither loses the other's
// repository.
func (w *workflowRuntime) cacheRepository(repo ghrepo.Repository) {
	if heardNames(w.cacheRepos.Load(), repo) {
		return
	}
	w.cacheReposMu.Lock()
	defer w.cacheReposMu.Unlock()
	cached := map[string]ghrepo.Repository{}
	for _, held := range w.cacheRepositories() {
		cached[strings.ToLower(held.String())] = held
	}
	if _, held := cached[strings.ToLower(repo.String())]; held {
		return
	}
	cached[strings.ToLower(repo.String())] = repo
	w.storeCacheRepositories(cached)
}

// storeCacheRepositories publishes cached as the cache set, sorted by name, for the sweep to read
// without a lock of its own. Its caller holds cacheReposMu.
func (w *workflowRuntime) storeCacheRepositories(cached map[string]ghrepo.Repository) {
	repos := sortedRepositories(cached)
	w.cacheRepos.Store(&repos)
}

// sortedRepositories is the repositories of named, a map by each one's lowercased <owner>/<name>,
// sorted by that key.
func sortedRepositories(named map[string]ghrepo.Repository) []ghrepo.Repository {
	repos := make([]ghrepo.Repository, 0, len(named))
	for _, key := range slices.Sorted(maps.Keys(named)) {
		repos = append(repos, named[key])
	}
	return repos
}

// heardRepositories is what GitHub intake hears: every repository a record of the project names,
// as tx reads the records, and every configured rename's partner of those
// (`repository_renames`), once each, sorted. A record is heard whatever its tree's state, since a
// root that lingers or closed comes back, by re-admission, a hand-over or an orphan's carry, on
// the repository it keeps, with no refresh between; a fact from a repository an issue is recorded
// on reaches only that issue (workflow's issueForBranch and ownPullRequest). A record that keeps
// no GitHub spelling of its repository, which its backfill has not filled yet (backfillLater), is
// passed by, so it stops nothing. A rename's partner is heard in both directions, so the
// consumer's FilterSubjects carry both subjects over a transfer: the events arrive under the name
// GitHub now has while the records keep the name they were written under, and neither side may
// be deaf. Each is spelled as GitHub spells it, which Envoy's subjects carry and NATS matches
// case-sensitively, whatever spelling a record keeps for its workspace (a backfilled record keeps
// its clone's): a record's repository as it keeps GitHub's spelling (record.Issue.GitHubRepo), and
// a partner, for a name no record names, as the pair configures it, so a restart subscribes with
// no read of GitHub.
func (w *workflowRuntime) heardRepositories(ctx context.Context, tx pgx.Tx) ([]ghrepo.Repository, error) {
	issues, err := w.records.Issues(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("read the repositories the project's records name: %w", err)
	}
	heard, err := repositoriesOf(issues)
	if err != nil {
		return nil, err
	}
	// One pass over the configured pairs, not over everything heard: a deployment configures no
	// pair at all nearly always, and this runs at every boot and consumer re-open. A partner is
	// added only when nothing heard already names it, so the spelling GitHub itself gave — a
	// record's — always wins over the pair's, which NATS would otherwise match against no
	// published subject at all; the pair's spelling is used only for a name nothing else names.
	// Both sides are read before either is added, so neither addition is seen by the other's test.
	for _, pair := range w.repositories.renames.Pairs() {
		from, to := strings.ToLower(pair.From.String()), strings.ToLower(pair.To.String())
		_, heardFrom := heard[from]
		_, heardTo := heard[to]
		if heardFrom && !heardTo {
			heard[to] = pair.To
		}
		if heardTo && !heardFrom {
			heard[from] = pair.From
		}
	}
	return sortedRepositories(heard), nil
}

// issueLaunchRepository is what one read of issue key's record tells a launch of its claims
// (specs.repository): the repository it works, that repository's recorded default branch, and
// what a correction of its repository left on the record (launchRepository). One read answers
// all three because they are three columns of one row, and a launch names them together: a
// correction that commits between two reads would be read beside the repository the issue has
// just left, and the launch would be told it left the repository it works (addressingFragment).
// A pod provisions its workspace from the repository and its default branch, so a launch on
// none would be refused.
//
// A recorded issue whose repository the cache set does not hold — a production check's look on
// a done issue, whose repository no live record names any longer, or an issue a correction just
// moved — has that repository prepared first, as the refresher prepares each record's at its
// start (prepareLive), and the repository joins the cache set and the heard set (workLaunched); a
// read there that fails or refuses is kept in its entry and logged, and refuses nothing, since the
// record decides the repository. The next read of the live records replaces the cache set, so a
// repository no live record names is stamped at the next sweep and retires after its retention,
// unless a later launch names it again. An issue the workflow does not record, an operator's
// claim, works the repository Dispatch resolves it to (unrecordedRepository) and carries no
// correction, as an issue no correction has reached carries none: neither has a repository the
// issue left (record.Issue.RepoCorrection).
//
// A record that holds a correction has its pull request read too, in the same transaction: the
// correction moved the issue's record alone, so a pull request opened before it keeps the
// repository it was opened on (record.PullRequest.Repo), and one still open there is work on a
// repository the issue no longer hears from (LeftPullRequest). The read is made for a corrected
// record alone, which is a few issues of a project: every other launch makes the one read it
// always made.
//
// The identity a launch commits as is not minted for this repository's own owner: identity maps
// it through serving first, so a tree recorded before a transfer is authored by the App on the
// installation that holds the repository now.
func (w *workflowRuntime) issueLaunchRepository(ctx context.Context, key string) (launchRepository, error) {
	return w.repositoryOf(ctx, key, true)
}

// issueRepository is the repository issue key works and its default branch, the narrow half of
// issueLaunchRepository with no launch's preparation and no correction: what a working copy's
// adoption mints its commit identity for (adoptIdentity) and what a tmux pane's credential
// refresh reads (claimRepository). Each wants the repository and its branch alone, and neither
// is a launch, so neither prepares a repository or reads a pull request.
func (w *workflowRuntime) issueRepository(ctx context.Context, key string) (ghrepo.Repository, string, error) {
	read, err := w.repositoryOf(ctx, key, false)
	if err != nil {
		return ghrepo.Repository{}, "", err
	}
	return read.Repo, read.DefaultBranch, nil
}

// repositoryOf is issueRepository, and issueLaunchRepository with launch set.
func (w *workflowRuntime) repositoryOf(ctx context.Context, key string, launch bool) (launchRepository, error) {
	issue, pull, err := w.recordWithPullRequest(ctx, key, launch)
	if err != nil {
		return launchRepository{}, err
	}
	if issue == nil {
		repo, branch, err := w.unrecordedRepository(ctx, key)
		return launchRepository{Repo: repo, DefaultBranch: branch}, err
	}
	repo, err := issue.Repository()
	if err != nil {
		return launchRepository{}, err
	}
	read := launchRepository{Repo: repo, DefaultBranch: issue.DefaultBranch}
	if !launch {
		return read, nil
	}
	if !heardNames(w.cacheRepos.Load(), repo) {
		if _, err := w.prepareLive(ctx, repo, w.onceRecordedBranches(ctx)); err != nil && ctx.Err() == nil {
			w.log.Warn("workflow: a launch's preparation of its record's repository did not answer, so the launch works the record's repository on what the record holds",
				"issue", key, "repo", repo.String(), "reason", err)
		}
		w.workLaunched(ctx, repo)
	}
	if issue.RepoCorrection != nil {
		read.Corrected = &RepositoryCorrection{RepositoryCorrection: *issue.RepoCorrection}
		if pull != nil && pull.State == record.PullRequestOpen && !w.repositories.same(pull.Repo, issue.Repo) {
			read.Corrected.PullRequest = &LeftPullRequest{Repo: pull.Repo, Number: pull.Number}
		}
	}
	return read, nil
}

// recordWithPullRequest is key's issue record and, where withPull is set and that record holds a
// correction of its repository, the pull request the record holds for the issue, both nil when
// the workflow does not record the issue and the pull request nil when no row holds one. The two
// are read in one transaction, which is what the launch read asks for (issueLaunchRepository): a
// correction committing between two reads would name a pull request of the repository the launch
// works. A record no correction has reached reads no pull request at all: nothing of it is
// rendered, and the launch costs the one read it always cost.
func (w *workflowRuntime) recordWithPullRequest(ctx context.Context, key string, withPull bool) (*record.Issue, *record.PullRequest, error) {
	var issue *record.Issue
	var pull *record.PullRequest
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if issue, err = w.records.Issue(ctx, tx, key); err != nil || issue == nil {
			return err
		}
		if !withPull || issue.RepoCorrection == nil {
			return nil
		}
		pull, err = w.records.PullRequest(ctx, tx, key)
		return err
	}); err != nil {
		return nil, nil, fmt.Errorf("read the record of %s: %w", key, err)
	}
	return issue, pull, nil
}

// unrecordedRepository is the repository an issue the workflow does not record works, and its
// default branch as GitHub names it: the repository Dispatch resolves the issue to
// (dispatch.Issue.ResolvedRepo: the issue's own, else its nearest ancestor's, else the project's
// default), read from Dispatch at the first launch of a claim on the issue while it holds no
// workspace, and prepared as the refresher prepares a record's repository (prepareLive): both role
// Apps' installations under the name the rename rule serves it under, its name and default branch,
// and Dispatch's webhook App. The answer is kept by issue key (keptRepository) for as long as the
// issue holds its workspace, so every claim of the issue works one repository: its later
// launches, its working copy's adoption and a tmux pane's credential refresh, which runs at every
// refresh tick. The repository joins the cache set and the heard set (workLaunched) at every
// answer, the kept one's too: a read of the live records replaces the cache set (refreshLive), and
// no record of the issue names the repository there, so without it a later launch of the issue
// would leave its repository's cache to be stamped and retired while the issue's pod works in it.
//
// Each refusal fails that one launch, naming its cause, and the daemon stays up: Dispatch not
// answering, an issue that resolves to no repository, a role App that is not installed on the
// repository, and a read of GitHub that did not answer.
func (w *workflowRuntime) unrecordedRepository(ctx context.Context, key string) (ghrepo.Repository, string, error) {
	if kept, held := w.keptRepository(key); held {
		w.workLaunched(ctx, kept.Name)
		return kept.Name, kept.DefaultBranch, nil
	}
	issue, err := w.dispatch.IssueRow(ctx, key)
	if err != nil {
		return ghrepo.Repository{}, "", fmt.Errorf("read the repository of %s from Dispatch: %w", key, err)
	}
	if issue.ResolvedRepo == "" {
		return ghrepo.Repository{}, "", fmt.Errorf("%s names no repository: set the repository of %s, or the default repository of project %s, in Dispatch", key, key, cmp.Or(issue.Project, w.dispatchProject))
	}
	repo, err := ghrepo.Parse("the repository Dispatch resolves "+key+" to", issue.ResolvedRepo)
	if err != nil {
		return ghrepo.Repository{}, "", err
	}
	read, err := w.prepareLive(ctx, repo, w.onceRecordedBranches(ctx))
	if err != nil {
		return ghrepo.Repository{}, "", fmt.Errorf("prepare %s, the repository Dispatch resolves %s to: %w", repo, key, err)
	}
	w.workLaunched(ctx, read.Name)
	w.launchedMu.Lock()
	defer w.launchedMu.Unlock()
	if w.launched == nil {
		w.launched = map[string]ghbranch.Repository{}
	}
	w.launched[strings.ToLower(key)] = read
	return read.Name, read.DefaultBranch, nil
}

// keptRepository is the repository kept for key, an issue the workflow does not record, at its
// first launch (unrecordedRepository), while the issue still holds its workspace (workspaceHeld:
// under Kubernetes its Sandbox, under tmux its workspace directory); one whose workspace is gone
// is dropped, so the next launch reads Dispatch again. A restart keeps nothing, and the end of the
// issue's pod drops it too (dropLaunchedRepository).
func (w *workflowRuntime) keptRepository(key string) (ghbranch.Repository, bool) {
	w.launchedMu.Lock()
	defer w.launchedMu.Unlock()
	kept, held := w.launched[strings.ToLower(key)]
	if !held {
		return ghbranch.Repository{}, false
	}
	if w.workspaceHeld != nil && w.workspaceHeld(key, kept.Name) {
		return kept, true
	}
	delete(w.launched, strings.ToLower(key))
	return ghbranch.Repository{}, false
}

// dropLaunchedRepository drops the repository kept for issue (keptRepository): what the end of
// the issue's pod calls (podEndsOn). Each of the three hooks of that end (outbox.podEnded) runs
// for an issue the workflow records, which works its record's repository (repositoryOf), so the
// drop clears only a repository kept before the issue was recorded.
func (w *workflowRuntime) dropLaunchedRepository(issue string) {
	w.launchedMu.Lock()
	defer w.launchedMu.Unlock()
	delete(w.launched, strings.ToLower(issue))
}

// workLaunched has the runtime keep a repository cache of repo and GitHub intake hear it, for a
// launch that works it (issueLaunchRepository, unrecordedRepository), until the next read of the
// live records replaces the cache set (refreshLive).
func (w *workflowRuntime) workLaunched(ctx context.Context, repo ghrepo.Repository) {
	w.cacheRepository(repo)
	w.hearOrPend(ctx, repo)
}

// recordOf is key's issue record, nil when the workflow does not record it.
func (w *workflowRuntime) recordOf(ctx context.Context, key string) (*record.Issue, error) {
	var issue *record.Issue
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issue, err = w.records.Issue(ctx, tx, key)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read the record of %s: %w", key, err)
	}
	return issue, nil
}

// prepareRepository readies a Dispatch issue event before it is applied (intake's
// ConsumerSpec.PrepareRepository), and is the event to apply. A recorded issue's event asks
// Dispatch nothing about its repository: a retained event that names no repository
// (ResolvedRepoMissing) takes the record's. It asks GitHub nothing either, unless the event names
// another repository, which the record follows Dispatch onto and whose reads the correction is
// written from (prepareRecorded). For an issue not yet recorded, a retained event's repository is
// read from Dispatch's row of the issue (dispatch.Client.IssueRow), a read that fails leaving the
// event to be retried; then, for an event in todo that admission would record (handed to Legion,
// or under a parent of its own project), what the workflow reads in memory when it records the
// issue (ResolveRepository) is readied: a repository an entry records issues on has its default
// branch read again once the read Legion holds is older than its TTL, and any other is read from
// GitHub now (prepareRead), so a repository just made, or an App just installed, is taken at this
// preparation. An unrecorded issue's event in any other status asks GitHub nothing.
//
// An unrecorded issue has no sequence to fence a stale event with, and its admission event may come
// after the issue's newer events: redelivered after its preparation or apply failed or its
// acknowledgement window ran out, or put off by Dispatch's outbox, which publishes the events behind
// a failed publish first. So an admission event of an unrecorded issue is prepared as Dispatch's
// row of the issue now shows it, at the sequence Dispatch has run to (intake.ObservedIssue),
// not as the event says: a person who withdrew the issue meanwhile is not overruled, and an issue
// whose repository changed with no event of its own (an ancestor's, or the project's default) is
// admitted on the one it resolves to now. That view applies only while the issue stays unrecorded
// (intake.DispatchIssue.Observed): once release_children records it first, the event applies as
// it was delivered, and once the issue is recorded, a stale event below its sequence is fenced as
// any is.
//
// Every labelled todo of an issue unrecorded or recorded as a root, under a Dispatch parent recorded
// or not, also reads that parent's chain from Dispatch (withAncestry), which keeps the issue out
// of admission's line while any live root is on it. An event of an issue the workflow does not
// record, or a fresh event of a recorded issue whose Dispatch parent is not its record's, reads
// again the chain of every queued root whose recorded chain holds the issue: that issue may be the
// ancestor a person just moved.
//
// An unrecorded root in triage that carries the label also has its Dispatch event log read, from
// its start, for who set the label (labelSetter, intake.DispatchIssue.LabelSetter): a person's
// label queues the root through the outbox, a session's wakes the controller as today, and the
// event that reaches the daemon says the label is there, not who put it there. It is one paged
// read per such event, outside the fact lock as the rest of the preparation reads. A failed read
// fails the preparation, so the event is delivered again; a log that does not decode fails it at
// every delivery, so the intake gives the event up at its bound. A recorded root a person moved
// back to triage is never queued again, so its log is not read.
func (w *workflowRuntime) prepareRepository(ctx context.Context, issue intake.DispatchIssue) (intake.DispatchIssue, error) {
	return w.prepareIssue(ctx, issue, true)
}

// prepareObserved readies release_children's todo child, already observed as Dispatch's row of
// the issue shows it now (intake.ObservedIssue), as prepareRepository readies an event's, but
// reads no other root's chain again: the view is no re-parent.
func (w *workflowRuntime) prepareObserved(ctx context.Context, issue intake.DispatchIssue) (intake.DispatchIssue, error) {
	return w.prepareIssue(ctx, issue, false)
}

// prepareIssue is prepareRepository, preparing an admission event from Dispatch's current view, and
// reading other roots' chains again, only when observe is set: release_children's child is that
// view already.
func (w *workflowRuntime) prepareIssue(ctx context.Context, issue intake.DispatchIssue, observe bool) (intake.DispatchIssue, error) {
	recorded, err := w.recordOf(ctx, issue.Key)
	if err != nil {
		return issue, err
	}
	if recorded != nil {
		prepared, owesFollow := w.prepareRecorded(ctx, issue, recorded, false, nil)
		if owesFollow {
			w.requestFollowOf(issue.Key)
		}
		return w.withAncestry(ctx, prepared, recorded, observe)
	}
	if !issue.AdmissionBound() {
		if issue.LabelledTriageRoot() {
			if issue.LabelSetter, err = w.labelSetter(ctx, issue.Key); err != nil {
				return issue, err
			}
		}
		prepared, err := w.prepareUnrecorded(ctx, issue, false)
		if err != nil {
			return prepared, err
		}
		return w.withAncestry(ctx, prepared, nil, observe)
	}
	delivered := issue.Seq
	if observe {
		now, err := w.dispatch.IssueRow(ctx, issue.Key)
		if err != nil {
			return issue, fmt.Errorf("read %s from Dispatch before applying its admission event %d: %w", issue.Key, delivered, err)
		}
		event := issue
		issue = intake.ObservedIssue(now)
		issue.Seq, issue.Delivered = max(delivered, issue.Seq), &event
	}
	prepared, err := w.prepareUnrecorded(ctx, issue, false)
	if err != nil {
		return prepared, err
	}
	return w.withAncestry(ctx, prepared, nil, observe)
}

// labelSetter is the kind of the Dispatch actor that added the label to key, by
// intake.LabelSetter's rule. It reads the issue's whole Dispatch event log from sequence 0, in one
// paged read, outside the fact lock. A read that fails is an error that wraps the client's error,
// which can be a *dispatch.EventLogError, for a page of the log the client cannot read, or a
// Dispatch refusal (*dispatch.Error). A log that does not decode is an error that wraps a
// *dispatch.EventLogError too. Each error names the key. No error comes with a setter, since a
// caller must not apply a setter nobody read: a setter of "" would keep today's triage wake for a
// label a person set.
func (w *workflowRuntime) labelSetter(ctx context.Context, key string) (string, error) {
	events, err := w.dispatch.EventsAfter(ctx, key, 0)
	if err != nil {
		return "", fmt.Errorf("read the event log of %s from Dispatch for who set its label: %w", key, err)
	}
	setter, err := intake.LabelSetter(events)
	if err != nil {
		return "", fmt.Errorf("read who set the label of %s from its event log: %w", key, err)
	}
	return setter, nil
}

// prepareArtifact readies a Dispatch review event before it is applied (intake's
// ConsumerSpec.PrepareArtifact), and is the event to apply. The workflow performs no I/O, and
// decides from Dispatch's view of the issue the review is on whether a person's approval of a
// parked labelled root's primary document queues that root (intake.DispatchArtifact.Issue), so for
// an approval a person made that is not Dispatch's carry of an earlier one (CarriedApproval) the
// view is read from Dispatch, one read per such event, a read that fails leaving the event to be
// retried. Every other review or version event — a session's or Dispatch's own review, a changes
// request, a carried approval, a version — asks Dispatch nothing and is applied as decoded, with no
// view, which queues nothing.
//
// The view is the issue's row in the listing of its project's parked labelled issues
// (dispatch.Client.ParkedLabelled), the issues among which such an approval can queue a root, and
// no view where the listing holds no row of the issue: an issue that is not parked or carries no
// label, which the approval cannot queue. The row holds each field the decision reads (status,
// parent, label and primary document) and none of the issue's documents, asks or children, so the
// read does not grow with one issue's history, as a read of the issue's detail, which carries each
// version of each document, does.
//
// The view is the issue as it is now, so it cannot say whether the status changed after the
// approval. For an approval that needs the issue's whole Dispatch event log
// (intake.DispatchArtifact.NeedsEventLog: one that can queue its root by that view and carries a
// sequence to place it by), a second read takes that log, and the first change of the issue's
// status after the approval is set on the fact (StatusChangedSeq, by
// intake.DispatchArtifact.WithStatusChange), so the workflow refuses an approval after which the
// person parked the root again, however late it is applied or replayed. That read is one paged
// read of the issue's whole log, the same read labelSetter makes for an unrecorded issue's
// admission event, made under the same AckWait bound the intake puts on the whole preparation, the
// listing's read included. A failed read, or a log the daemon cannot decode, fails the preparation
// with an error naming the key, so the event is delivered again, as a failed listing read is.
func (w *workflowRuntime) prepareArtifact(ctx context.Context, fact intake.DispatchArtifact) (intake.DispatchArtifact, error) {
	if !fact.PersonApproval() {
		return fact, nil
	}
	project, _, _ := strings.Cut(fact.Key, "-")
	parked, err := w.dispatch.ParkedLabelled(ctx, project)
	if err != nil {
		return fact, fmt.Errorf("read the parked labelled issues of %s from Dispatch before applying a person's approval of document %s of %s: %w",
			project, fact.ArtifactID, fact.Key, err)
	}
	if listed := slices.IndexFunc(parked, func(issue dispatch.IssueSummary) bool { return issue.Key == fact.Key }); listed >= 0 {
		issue := parked[listed].Issue()
		fact.Issue = &issue
	}
	if !fact.NeedsEventLog() {
		return fact, nil
	}
	events, err := w.dispatch.EventsAfter(ctx, fact.Key, 0)
	if err != nil {
		return fact, fmt.Errorf("read the event log of %s from Dispatch for a change of its status after the approval at %d: %w", fact.Key, fact.Mark.Seq, err)
	}
	if fact, err = fact.WithStatusChange(events); err != nil {
		return fact, fmt.Errorf("read a change of the status of %s after the approval at %d from its event log: %w", fact.Key, fact.Mark.Seq, err)
	}
	return fact, nil
}

// prepareListed readies an issue of a listing — the boot's (reconcile, boot set), a recovery's
// (recoverRepositories) or the retry's after the boot (retryListedWritesOnce) — as prepareRepository
// readies an event's, from the listing the daemon has just read: a recorded issue, whatever its
// status, as a recorded issue's event is (prepareRecorded), keeping the repository the listing
// resolves it to, and an unrecorded todo's repository as an unrecorded issue's event's is
// (prepareUnrecorded), with no read of Dispatch's view. Its Dispatch chain is read up walk, the one
// cache over the listing (listingAncestry), and no other root's is read again: the listing holds
// every queued root's own todo.
//
// The boot's listing reads GitHub for no repository. The reconcile has one deadline
// (admissionReconcileBound), and per-repository installation reads would spend that budget
// before the admission transaction finishes. The listing leaves the repository unread
// (leaveForRecovery), and the refresher reads it outside the boot deadline and takes the
// issue from its own listing (recoverRepositories).
// A recorded issue the listing resolves to another repository waits for the follow the
// boot requests (prepareRecorded), since the recovery takes no recorded issue. The retry after the
// boot takes the recorded issues the boot's listing left out, whose preparation reads GitHub as an
// event's does, and owes each a follow whose correction's reads GitHub did not answer, as an
// event's preparation does (requestFollowOf).
func (w *workflowRuntime) prepareListed(ctx context.Context, records map[string]*record.Issue, walk ancestry, issue intake.DispatchIssue, boot bool) (intake.DispatchIssue, error) {
	recorded := records[issue.Key]
	if recorded != nil {
		var owesFollow bool
		if issue, owesFollow = w.prepareRecorded(ctx, issue, recorded, boot, nil); owesFollow {
			w.requestFollowOf(issue.Key)
		}
	} else {
		prepared, err := w.prepareUnrecorded(ctx, issue, boot)
		if err != nil {
			return prepared, err
		}
		issue = prepared
	}
	if !issue.QueuesUnderParent(recorded) {
		return issue, nil
	}
	chain, err := w.chainOf(ctx, walk, issue.Key, issue.Parent)
	issue.Ancestry = chain
	return issue, err
}

// prepareRecorded readies an event of an issue recorded as recorded, an event's or a listing's
// (the boot's, or the follow's after it: followListing): one that names no repository
// (ResolvedRepoMissing) takes the record's. reads keeps one pass's reads of the repositories its
// issues move onto (followReads): a follow pass's, which every issue of that pass shares, or nil
// for an event's or a listing's preparation, which reads for its one issue and keeps nothing.
// It answers whether the issue is owed a follow (owesFollow): its correction's reads were made
// and GitHub did not answer them (correctionRead.unanswered). The caller asks for that follow
// (requestFollowOf), or, in a follow pass, leaves the issue owed.
//
// A resolution that moves the record onto another repository (correctionMoves) is the repository
// the record follows (workflow.Engine.ApplyRepositoryChange), which resolves it inside the fact's
// own transaction, which performs no I/O, so whatever that resolution needs from GitHub is read
// here (readCorrection), as an admission's preparation reads an issue it would record
// (prepareRead): both role Apps' installations on the repository and its own name and default
// branch, read now, and always, whatever the repository state keeps (correctionReads). A
// correction writes a repository Dispatch moved the issue onto, often long after any read the
// daemon kept of it, so a kept read would move the record onto a repository an App was
// uninstalled from since, or at a default branch renamed since. Both installed, the read travels
// on the fact (intake.DispatchIssue.RepositoryRead), and the record follows onto GitHub's name and
// default branch from it and from nothing else; a role App not installed, a repository GitHub
// does not have, or a name that is no <owner>/<name> travels on the fact as its refusal
// (intake.DispatchIssue.RepositoryRefusal), and the change waits on the record with that reason;
// a read GitHub did not answer carries neither, and the correction writes nothing and says
// nothing. The issue is owed a follow then, which reads it again until GitHub answers
// (requestFollowOf says when, followRecorded), because nothing else in the running process
// reads the change again: the event is consumed and its sequence recorded, with nothing waiting
// on the record and nothing said, so only the issue's next event or the next boot would. A
// waiting change is read again at the issue's next event or at the next boot: since
// dispatch://INFRA-4401 nothing reads a repository no record names again, so nothing else would
// apply it, whatever the repository. Any other resolution reads nothing and owes nothing.
//
// In the boot's listing (boot) GitHub is read for no repository, for the reason prepareListed
// gives, and nothing is applied there (the fact carries no read, so its correction answers
// Unread): the boot asks for the follow instead (requestFollow), which the refresher makes once
// the boot is over, outside any boot bound, and whose own preparation of the issue reads GitHub.
// The recovery after the boot takes no recorded issue (recoveredOn), so it is the follow that
// reads such an issue's change.
//
// Whatever the resolution, this sets the repository recorded holds on the fact
// (intake.DispatchIssue.PreparedAgainst), which its correction is applied against
// (workflow.Engine.ApplyRepositoryChange says why).
func (w *workflowRuntime) prepareRecorded(ctx context.Context, issue intake.DispatchIssue, recorded *record.Issue, boot bool,
	reads followReads) (prepared intake.DispatchIssue, owesFollow bool) {
	issue.PreparedAgainst = recorded.Repo
	if issue.ResolvedRepoMissing {
		issue.ResolvedRepo, issue.ResolvedRepoMissing = recorded.Repo, false
	}
	if !w.correctionMoves(issue.ResolvedRepo, recorded) {
		return issue, false
	}
	if boot {
		w.requestFollow()
		return issue, false
	}
	issue, answer := w.readCorrection(ctx, issue, reads)
	return issue, answer.unanswered()
}

// correctionMoves says whether resolved, what Dispatch resolves a recorded issue to, moves the
// issue's record, recorded, onto another repository: a resolution that names a repository, a
// record that holds one, and not the same repository. It is the one rule by which a preparation
// decides whether a recorded issue's correction is read for at all (prepareRecorded,
// prepareHandover). A resolution that names no repository moves nothing: the engine tells the
// issue so without a read. Nor does any resolution of a record that holds no repository
// (record.Issue.Unfilled): the backfill fills it, and the engine corrects none
// (workflow.Engine.ApplyRepositoryChange). The rule is repositories.left's, which compares the two
// names as the engine compares them (the engine's own sameRepository), so a configured rename's
// other name — the one the rename pass wrote over the record's, or the one Dispatch still names
// after it — and a spelling that differs in case move nothing.
func (w *workflowRuntime) correctionMoves(resolved string, recorded *record.Issue) bool {
	return w.repositories.left(recorded.Repo, resolved)
}

// followReads is what one preparation pass read of each repository its issues move onto, by the
// repository's lowercased <owner>/<name>, as the first issue's preparation read it
// (readCorrection): a follow pass's (followListing), which every issue of the pass shares. It
// lives for that pass alone, so no pass takes a read made at an earlier one. An event's or a
// listing's preparation passes none (nil), and reads for its one issue.
type followReads map[string]correctionRead

// correctionRead is what one correction's reads of the repository a recorded issue moves onto
// answered (correctionReads), as its fact carries it: GitHub's read where both role Apps are
// installed on the repository (intake.DispatchIssue.RepositoryRead), or the refusal GitHub's
// answer made and its kind (RepositoryRefusal, RepositoryRefusalKind), or neither for a read
// GitHub did not answer.
type correctionRead struct {
	read    *ghbranch.Repository
	refusal string
	kind    intake.RepositoryRefusalKind
}

// unanswered is whether GitHub answered a's reads with neither a read nor a refusal: it did not
// answer them, or something cut them short, so the correction writes nothing and its issue is
// owed a follow that reads it again. Each preparation that made the reads asks it
// (prepareRecorded, prepareHandover).
func (a correctionRead) unanswered() bool {
	return a.read == nil && a.refusal == ""
}

// readCorrection is issue, which Dispatch moves off its record's repository, carrying what its
// correction is written from (correctionReads), and that answer. The repository is read at the
// first issue of reads' pass moved onto it and every other takes that read: in a follow pass,
// every issue of the pass; in an event's or a listing's preparation, whose reads are nil and keep
// nothing, this issue alone. Reads once per issue, one after another, would use a follow pass's
// whole bound up at some fifteen issues, and every read after it would fail on the expired
// context. A name that is no <owner>/<name> (intake.RefusedName) asked GitHub nothing and its
// refusal names this issue, so it is not kept for any other issue to take.
func (w *workflowRuntime) readCorrection(ctx context.Context, issue intake.DispatchIssue, reads followReads) (intake.DispatchIssue, correctionRead) {
	key := strings.ToLower(issue.ResolvedRepo)
	answer, taken := reads[key]
	if !taken {
		answer = w.correctionReads(ctx, issue.Key, issue.ResolvedRepo)
		if reads != nil && answer.kind != intake.RefusedName {
			reads[key] = answer
		}
	}
	issue.RepositoryRead, issue.RepositoryRefusal, issue.RepositoryRefusalKind = answer.read, answer.refusal, answer.kind
	return issue, answer
}

// correctionReads makes the reads a recorded issue's correction onto resolved is written from:
// the one preparation step every preparation of a name runs (prepareName), under the name the
// issue resolves to, with the name and default branch GitHub's answer at this call
// (defaultBranches.Fresh) and never a read the repository state or defaultBranches keeps, which
// is what keeps a correction from writing a kept read. Its answers are kept in the name's entry,
// as every preparation's are, and a read both role Apps answered installed on replaces what the
// repository state records issues on (recordRepository), so the reads after it start from it.
//
// A configured pair's name both role Apps answer not installed on has the pair's other name
// prepared too, as an admission's does (prepareRead says why): the record is moved onto the name
// both Apps answer installed on. The answers:
//
//   - both Apps installed and GitHub naming the repository: the read;
//   - a role App not installed, on the name and on the other name of its pair, or a repository
//     GitHub does not have: the refusal, intake.RefusedByGitHub;
//   - a name that is no <owner>/<name>: the refusal, intake.RefusedName, which asks GitHub
//     nothing;
//   - a read GitHub did not answer, its rate limit included, or a daemon with no GitHub Apps:
//     neither, so the correction writes nothing and says nothing, and its issue is owed a follow
//     that reads it again until GitHub answers (correctionRead.unanswered, requestFollowOf). Such
//     a repository is left unread (leaveUnread), as an admission's is, unless ctx's end cut the
//     read short — a follow pass's bound, an event's acknowledgement window, the stop — which
//     answered for that end and not for GitHub, and leaves the repository as it found it. The
//     follow is owed for a read cut short all the same: it answered nothing either, and an event
//     whose acknowledgement window cut its read short is applied all the same, since that window
//     bounds the event's preparation alone.
func (w *workflowRuntime) correctionReads(ctx context.Context, key, resolved string) correctionRead {
	repo, err := ghrepo.Parse("the repository Dispatch resolves "+key+" to", resolved)
	if err != nil {
		// The refusal is posted on the issue, and the error quotes what Dispatch resolved the
		// issue to, so it is kept as a far side's text is.
		return correctionRead{refusal: storetext.FarSideError(err.Error()), kind: intake.RefusedName}
	}
	if w.installs == nil {
		return correctionRead{}
	}
	answer, err := w.prepareName(ctx, repo, repo, nil, true)
	if err != nil {
		return correctionRead{}
	}
	refusal := answer.refusal()
	if partner, paired := w.repositories.renames.Partner(repo.String()); paired && len(answer.missing) == len(appauth.Roles) {
		moved, err := w.prepareName(ctx, partner, partner, nil, true)
		if err != nil {
			return correctionRead{}
		}
		if len(moved.missing) != 0 {
			refusal += "; " + moved.refusal()
		} else {
			refusal = moved.refusal()
		}
		answer = moved
	}
	switch {
	case len(answer.missing) != 0:
		w.readAnswered(repo)
		return correctionRead{refusal: refusal, kind: intake.RefusedByGitHub}
	case refusal != "":
		if ctx.Err() == nil {
			w.leaveUnread(repo, refusal+"; Legion reads it again")
		}
		return correctionRead{}
	}
	w.repositories.recordRepository(repo.String(), answer.read)
	if answer.under != repo {
		w.repositories.recordRepository(answer.under.String(), answer.read)
	}
	w.readAnswered(repo)
	read := answer.read
	return correctionRead{read: &read}
}

// prepareHandover readies a hand-over the outbox applies (outbox.consumeHandover) as an event's
// preparation readies a recorded issue's (prepareRecorded): where the resolution the outbox read
// from Dispatch moves the record onto another repository (correctionMoves), the fact carries what
// GitHub answers for that repository now (correctionReads), which the correction admission's
// hand-over makes is written from (admit's consumeHandover). Any other resolution reads nothing,
// and so does one whose Dispatch read is older than the record (record.Issue.Outdates), which
// that correction leaves as it stands. Reads GitHub did not answer ask for a follow of the issue
// (requestFollowOf), as an event's do: the hand-over is applied whatever its correction writes,
// so nothing else would read the change again. It runs outside the fact lock, as every
// preparation does, since the fact's apply performs no I/O. The fact carries the repository the
// record holds at this preparation (intake.Handover.PreparedAgainst), as an event's does, which
// its correction is applied against (workflow.Engine.ApplyRepositoryChange says why).
func (w *workflowRuntime) prepareHandover(ctx context.Context, handover intake.Handover) (intake.Handover, error) {
	if handover.ResolvedRepo == "" {
		return handover, nil
	}
	recorded, err := w.recordOf(ctx, handover.Issue)
	if err != nil || recorded == nil {
		return handover, err
	}
	handover.PreparedAgainst = recorded.Repo
	if !w.correctionMoves(handover.ResolvedRepo, recorded) || recorded.Outdates(record.ReadSeq, handover.Seq) {
		return handover, nil
	}
	answer := w.correctionReads(ctx, handover.Issue, handover.ResolvedRepo)
	if answer.unanswered() {
		w.requestFollowOf(handover.Issue)
	}
	handover.RepositoryRead, handover.RepositoryRefusal, handover.RepositoryRefusalKind = answer.read, answer.refusal, answer.kind
	return handover, nil
}

// requestFollow asks the refresher for a follow of every recorded issue (followRecorded): each
// follows what Dispatch's listing resolves it to, through the single-issue correction every other
// pass makes. The boot's listing asks for one when it finds a recorded issue Dispatch resolves to
// another repository, which that listing reads GitHub for none of (prepareRecorded), so the
// issue's change is read once the boot is over rather than at its next event. That is also what
// covers the follow a skipped correction asks for at its commit (workflow.Config.FollowIssue,
// requestFollowOf), where the process stopped after the commit and before the ask: the record the
// skip left can disagree with Dispatch only where Dispatch now resolves the issue elsewhere, and
// the next boot's listing reads every recorded issue's resolution, following each one resolved to
// another repository and telling each one resolved to none as any pass does.
func (w *workflowRuntime) requestFollow() {
	w.followMu.Lock()
	w.followEvery = true
	w.followRequested.Add(1)
	w.followMu.Unlock()
	wake(w.followWake)
}

// requestFollowOf asks the refresher for a follow of the recorded issue key alone: an event's or
// a hand-over's preparation whose correction's reads GitHub did not answer (prepareIssue,
// prepareHandover), and the engine at the commit of a fact whose correction it did not write
// because the record moved after the fact was prepared or because the fact was prepared while the
// issue had no record, or while its record held no repository (the refresher's backfill filled it
// meanwhile, backfillLater), and so read GitHub for no correction (workflow.Config.FollowIssue).
// Each leaves a record that can hold another repository than Dispatch resolves the issue to — a
// correction that wrote nothing — so without the follow nothing in the running process would read
// the change again until the issue's next event or the next boot. The follow reads that issue
// alone, so it reads no other issue's waiting change sooner than that issue's own next event or
// the next boot would.
//
// A key no owed follow covers yet wakes the refresher, which follows it at once. A key already
// covered (followEvery set, or followOwed naming it) is counted and wakes nothing, because a pass
// that reads it is coming already: the one the ask that first owed it woke, or, once a pass has
// left it owed, the next one the follow job's clock runs on reads().retry's backoff. That
// backoff is the job's and not the key's: it runs while any follow is owed (followReasons) and
// starts again at its first wait only once none is, so a key a pass leaves owed beside others
// owed for long waits up to reads().retry.Max for its next pass, unless a newly owed key's
// wake runs one sooner. A wake at every ask would start a whole pass — a read of the records,
// Dispatch's whole listing and GitHub's reads — at each event or hand-over of an issue GitHub
// does not answer for, past that backoff.
//
// Both requests count their follow (followRequested) under followMu, the lock followRecorded
// takes the owed issues under: a pass that took a request's count without its issue would store
// that count applied and leave the issue owed to no pass.
func (w *workflowRuntime) requestFollowOf(key string) {
	w.followMu.Lock()
	owed := w.followEvery || w.followOwed[key]
	if w.followOwed == nil {
		w.followOwed = map[string]bool{}
	}
	w.followOwed[key] = true
	w.followRequested.Add(1)
	w.followMu.Unlock()
	if !owed {
		wake(w.followWake)
	}
}

// followRecorded is the refresher's seventh job: once a follow is owed (followRequested above
// followApplied), one pass over Dispatch's listing (followListing) has the recorded issues the
// owed follows are of follow what Dispatch resolves them to: every recorded issue once a boot's
// listing asked for it (followEvery), and otherwise each issue followOwed names. It takes them,
// and the count of follows asked for, in one step under followMu, so whatever is asked for after
// it is owed to the next pass. The pass reads within one bound (callBounds().attempt) whatever number
// of issues it moves, which is why it reads GitHub once per repository (readCorrection).
//
// A pass that fails is logged and owes again everything it took (oweFollows), so the refresher
// runs it again on its backoff (followReasons, reads().retry). A pass that returns issues —
// the ones its bound cut short before it prepared them, and the ones whose correction's reads
// GitHub did not answer — commits the corrections it prepared all the same and owes those issues
// again by key: the follow stays owed, and the next pass reads them beside whatever was asked
// for since, never narrowed to them, so each pass moves on from where the last stopped and a
// request made meanwhile is not lost. The issues are kept with the requests under followMu
// rather than in the refresher's loop for that reason: one set holds every issue owed, whoever
// owes it. Only a pass that leaves nothing stores the count it took as applied; once GitHub
// answers for every issue owed, a pass settles the follow, its correction applying or the change
// waiting on the record with GitHub's refusal, as any answered correction does. A row whose
// record a fact moved after the pass read the records writes nothing, and the engine asks for its
// follow at the pass's commit (followListing): that ask counts a follow above the count this
// pass took, so the count it stores settles nothing of it and the next pass reads the issue.
func (w *workflowRuntime) followRecorded(ctx context.Context) {
	w.followMu.Lock()
	follows, every, owed := w.followRequested.Load(), w.followEvery, w.followOwed
	if follows <= w.followApplied.Load() {
		w.followMu.Unlock()
		return
	}
	w.followEvery, w.followOwed = false, nil
	w.followMu.Unlock()
	only := owed
	if every {
		only = nil
	}
	left, err := w.followListing(ctx, only)
	if err != nil {
		w.oweFollows(every, owed)
		if ctx.Err() == nil {
			w.log.Warn("workflow: the recorded issues did not follow Dispatch's resolution of them; reading Dispatch's listing again",
				"error", err, "retryIn", w.reads().retry.Initial.String())
		}
		return
	}
	if len(left) > 0 {
		w.oweFollows(false, left)
		w.log.Warn("workflow: the follow of Dispatch's resolution left recorded issues unread, its bound having cut it short or GitHub "+
			"not having answered for the repository they move onto; it wrote what it read, and its next pass reads them again",
			"left", len(left), "bound", w.callBounds().attempt.String())
		return
	}
	w.followApplied.Store(follows)
}

// oweFollows owes again what a pass took and did not complete (followRecorded): every recorded
// issue (every), and each issue keys names, beside whatever was asked for since. It counts no
// follow: the pass did not store the count it took as applied, so the follow is owed already.
func (w *workflowRuntime) oweFollows(every bool, keys map[string]bool) {
	w.followMu.Lock()
	defer w.followMu.Unlock()
	w.followEvery = w.followEvery || every
	if len(keys) == 0 {
		return
	}
	if w.followOwed == nil {
		w.followOwed = make(map[string]bool, len(keys))
	}
	maps.Copy(w.followOwed, keys)
}

// followReasons is the follow still owed, as the refresher logs what it waits on: one asked for
// (requestFollow, requestFollowOf) whose pass (followRecorded) has not completed yet, or none.
// It is the follow job's cause (retrying.stand), so that job's backoff runs while any follow is
// owed and starts again at its first wait only once none is; requestFollowOf says what that
// means for when an issue is read.
func (w *workflowRuntime) followReasons() []string {
	if w.followRequested.Load() <= w.followApplied.Load() {
		return nil
	}
	return []string{"the recorded issues are to follow Dispatch's resolution of them, from its listing"}
}

// followListing is followRecorded's pass: one read of Dispatch's project listing, whose summaries
// carry each issue's resolved_repo (its own repository, else its nearest ancestor's, else the
// project's default), and, for each issue of it the workflow records, the single-issue correction
// every other pass over a recorded issue's resolution makes (workflow.Engine.ApplyRepositoryChange):
// one call per issue, an issue Dispatch resolves to the repository its record holds writing
// nothing, and one it resolves to a repository Legion cannot work waiting on the record. Each
// record is prepared as an event's is (prepareRecorded), outside the transaction, and the pass
// reads GitHub at most once per repository whatever number of issues move onto it (followReads).
//
// The reads are bounded as one (callBounds().attempt). A pass whose bound ends while it prepares stops
// at the issue it was preparing: a read the bound cut short answered for the bound, not for
// GitHub, so it is no refusal and leaves no repository unread (correctionReads), and that issue
// and every one after it are left owed (left) for the next pass to read. An issue whose
// correction's reads GitHub did not answer is left owed too (correctionRead.unanswered), while the
// pass goes on to the next: its correction would write nothing, and the next pass reads it
// again, until GitHub answers. The corrections the pass prepared, whose reads GitHub answered,
// are written all the same; the write is bounded on its own (callBounds().attempt), since the reads'
// bound has ended by then. With only set (the issues the follows owed are of, which
// followRecorded hands on), the pass prepares those issues alone; nil prepares every one.
//
// The corrections are one transaction under the lock every fact applies under, as the boot's
// reconcile is, and the records are read again inside it, in one read before the first
// correction: a record a live event has carried past the listing's sequence is left to that
// event, as the boot's listing leaves it (admit's applySummary). One read serves every issue
// because each correction writes its own issue's row alone, and what a correction reads of a
// record (its repository, the change waiting on it, its last Dispatch sequence) is written by
// facts, which apply under that same lock. Each row is applied against the record the pass read
// before it prepared the row (intake.DispatchIssue.PreparedAgainst, prepareRecorded): a row whose
// record a fact moved onto another repository between that read and this write writes nothing,
// and the engine asks for its issue's follow at the commit (workflow.Config.FollowIssue), so the
// issue stays owed for the next pass, which reads it fresh, as a row GitHub did not answer stays
// owed. The pod an issue's correction leaves on the repository it left is replaced by the
// ordinary per-issue update round, which reads the record, and each correction asks for a read
// of the live records at the commit (projectRecords' CorrectIssueRepository), which takes that
// repository out of the cache set and the live set once no other live record names it. The
// records are read first, so a project the workflow records no issue of asks Dispatch for no
// listing.
func (w *workflowRuntime) followListing(ctx context.Context, only map[string]bool) (left map[string]bool, err error) {
	reading, cancelReads := context.WithTimeout(ctx, w.callBounds().attempt)
	defer cancelReads()
	var issues []record.Issue
	if err := store.TransactWith(reading, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issues, err = w.records.Issues(ctx, tx)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read the records for the follow of Dispatch's resolution: %w", err)
	}
	if len(issues) == 0 {
		return nil, nil
	}
	listed, err := w.dispatch.ListIssues(reading, w.dispatchProject, nil)
	if err != nil {
		return nil, fmt.Errorf("list Dispatch issues for the follow of Dispatch's resolution: %w", err)
	}
	records := recordsByKey(issues)
	reads := followReads{}
	size := len(records)
	if only != nil {
		size = len(only)
	}
	follow := make([]intake.DispatchIssue, 0, size)
	cut := false
	for _, summary := range listed {
		recorded := records[summary.Key]
		if recorded == nil || only != nil && !only[summary.Key] {
			continue
		}
		if !cut {
			prepared, owesFollow := w.prepareRecorded(reading, intake.ListedIssue(summary), recorded, false, reads)
			cut = reading.Err() != nil
			if !cut && !owesFollow {
				follow = append(follow, prepared)
				continue
			}
		}
		if left == nil {
			left = map[string]bool{}
		}
		left[summary.Key] = true
	}
	if len(follow) == 0 {
		return left, nil
	}
	writing, cancelWrite := context.WithTimeout(ctx, w.callBounds().attempt)
	defer cancelWrite()
	if err := store.Transact(writing, w.pool, func(ctx context.Context, tx pgx.Tx) error {
		if err := intake.SerializeFacts(ctx, tx); err != nil {
			return fmt.Errorf("serialize the follow of Dispatch's resolution with every fact: %w", err)
		}
		current, err := w.records.Issues(ctx, tx)
		if err != nil {
			return fmt.Errorf("read the records for the follow of Dispatch's resolution: %w", err)
		}
		held := recordsByKey(current)
		for _, issue := range follow {
			stored := held[issue.Key]
			if stored == nil || stored.Outdates(record.ReadSeq, issue.Seq) {
				continue
			}
			if err := w.engine.ApplyRepositoryChange(ctx, tx, *stored, issue); err != nil {
				return fmt.Errorf("have %s follow the repository Dispatch resolves it to: %w", issue.Key, err)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return left, nil
}

// recordsByKey is issues by key, each entry pointing into issues itself.
func recordsByKey(issues []record.Issue) map[string]*record.Issue {
	records := make(map[string]*record.Issue, len(issues))
	for i := range issues {
		records[issues[i].Key] = &issues[i]
	}
	return records
}

// listingAncestry is what reconcile's boot prepares its listing from: every record, by key, read
// once in a read-only transaction, and the walk every chain is read up, holding the Dispatch parent
// of every listed issue as the listing shows it, so only an ancestor outside the listing is read
// from Dispatch.
func (w *workflowRuntime) listingAncestry(ctx context.Context, listed []dispatch.IssueSummary) (map[string]*record.Issue, ancestry, error) {
	var issues []record.Issue
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		issues, err = w.records.Issues(ctx, tx)
		return err
	}); err != nil {
		return nil, nil, fmt.Errorf("read the records for the boot listing: %w", err)
	}
	records := recordsByKey(issues)
	walk := make(ancestry, len(listed))
	for _, summary := range listed {
		walk[summary.Key] = intake.ParentKey(summary.Parent)
	}
	return records, walk, nil
}

// withAncestry is an event's issue, recorded as recorded (nil when the workflow does not record
// it), with what its preparation reads up Dispatch's parent chains, outside the fact lock as the
// rest of the preparation reads. Its Ancestry (intake.DispatchIssue.Ancestry) is read for a
// labelled todo of an issue unrecorded or recorded as a root under a parent, recorded or not
// (intake.DispatchIssue.QueuesUnderParent); any other issue's is empty: an unlabelled todo never
// queues, and a child already runs in its tree.
//
// With reread set, an event of an issue the workflow does not record, or a fresh event of a
// recorded issue whose Dispatch parent differs from its record's (a person moved it), reads again
// the Ancestry of every queued root whose recorded Ancestry holds the issue's key
// (record.Store.QueuedRootsUnder), and carries each that differs from its record's as Reread: the
// issue may be the ancestor a person moved, whose roots below it have no event of their own. A
// re-parent of any issue on a chain is an event of a key already on that chain, so no other root
// can be moved by it. A recorded issue's event at or below its record's sequence is stale and
// reads no root again, so a late event never brings back an ancestry hold its newer re-parent
// removed; a fresh one is read as the event shows it, so the moved ancestor is read as moved, and an
// unrecorded issue is read as Dispatch shows it now, as any other ancestor is. A failed read of
// Dispatch while reading one such root again leaves that root's record as it stands, and says
// so; only a failed read of the issue's own chain fails the preparation, and the event is
// delivered again. Every walk the preparation takes reads each Dispatch issue once, reads no
// record, and holds no transaction open across a read of Dispatch.
func (w *workflowRuntime) withAncestry(ctx context.Context, issue intake.DispatchIssue, recorded *record.Issue, reread bool) (intake.DispatchIssue, error) {
	walk := ancestry{}
	if issue.QueuesUnderParent(recorded) {
		chain, err := w.chainOf(ctx, walk, issue.Key, issue.Parent)
		if err != nil {
			return issue, err
		}
		issue.Ancestry = chain
	}
	// The record holds what the store kept of a parent and a chain, so Dispatch's are compared as
	// the store would keep them (storetext.Text, storetext.Strings); the walk itself reads Dispatch
	// by the keys as Dispatch gave them.
	if !reread || recorded != nil && (storetext.Text(issue.Parent) == intake.ParentKey(recorded.Parent) || recorded.Outdates(record.EventSeq, issue.Seq)) {
		return issue, nil
	}
	var roots []record.Issue
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		roots, err = w.records.QueuedRootsUnder(ctx, tx, issue.Key)
		return err
	}); err != nil {
		return issue, fmt.Errorf("read the queued roots whose chain holds %s: %w", issue.Key, err)
	}
	if len(roots) != 0 && recorded != nil {
		walk[issue.Key] = issue.Parent
	}
	for i := range roots {
		root := &roots[i]
		chain, err := w.chainOf(ctx, walk, root.Key, intake.ParentKey(root.Parent))
		if err != nil {
			w.log.Warn("workflow: a queued root's Dispatch chain was not read again, so its record keeps the one it has",
				"root", root.Key, "event", issue.Key, "ancestry", root.Ancestry, "error", err)
			continue
		}
		if slices.Equal(storetext.Strings(chain), root.Ancestry) {
			continue
		}
		if issue.Reread == nil {
			issue.Reread = map[string][]string{}
		}
		issue.Reread[root.Key] = chain
	}
	return issue, nil
}

// ancestry is what one preparation's walks up Dispatch's parent chains read, each issue once: the
// Dispatch parent ("" for none) of every issue read from Dispatch or shown to the walk.
type ancestry map[string]string

// chainOf is the keys of key's Dispatch parent chain, read up walk from parent upward, stopping at
// a repeated key, back at key, or before the first ancestor of another project than key's; nil
// when parent is "" or is of another project. It reads no record: it is the chain
// release_children's own walk reads (api's releasableChild), which ends at the same edge, so an
// ancestry hold lasts exactly while a live root on it could release the issue into its tree
// (record.Waiting).
//
// The chain ends before an ancestor of another project because that ancestor's own project's
// daemon runs its tree, and this daemon runs none of it: a key's project is the text before its
// first '-' (`<PROJECT>-<number>`), by the one rule for the project of a key (claim.KeyOfProject).
// So an issue under a parent of another project is at the top of a tree of its own, held under no
// other tree, also where a live tree of its own project stands above that parent; the other
// project's ancestor counts it as an open child (record.ChildOpen), and no read of that ancestor is
// made here.
func (w *workflowRuntime) chainOf(ctx context.Context, walk ancestry, key, parent string) ([]string, error) {
	project := claim.ProjectOfKey(key)
	var chain []string
	for ancestor := parent; ancestor != "" && ancestor != key && !slices.Contains(chain, ancestor); {
		if !claim.KeyOfProject(project, ancestor) {
			break
		}
		chain = append(chain, ancestor)
		next, ok := walk[ancestor]
		if !ok {
			shown, err := w.dispatch.IssueRow(ctx, ancestor)
			if err != nil {
				return nil, fmt.Errorf("read %s from Dispatch, an ancestor of %s: %w", ancestor, key, err)
			}
			next = intake.ParentKey(shown.Parent)
			walk[ancestor] = next
		}
		ancestor = next
	}
	return chain, nil
}

// prepareUnrecorded readies the event of an issue the workflow does not record, as
// prepareRepository says. Only an issue admission would record reads anything
// (intake.DispatchIssue.AdmissionBound):
// admission records an unrecorded issue only from a todo handed to Legion or released under a
// parent of its own project (admission's putNewRoot, the engine's recordChild), so a person's own
// todo issue, whose apply never resolves its repository, reads GitHub for nothing and leaves
// nothing unread, since nothing would ever recover it.
//
// A repository an entry records issues on (lookup) is read from GitHub no further than its
// default branch, which defaultBranches.Named reads again once the read Legion holds is older
// than its TTL, bounded by reads().attempt, so a branch renamed on GitHub is taken by the
// issues recorded after the rename; the read is kept as the entry's (recordRepository), and a read
// that fails, GitHub's rate limit and a read GitHub does not answer in time among them, leaves the
// entry's own read to record the issue on, since one failed read of a repository GitHub answered
// for is no reason to hold an issue back. Any other repository is read from GitHub here
// (prepareRead); in the boot's listing (boot) no issue reads it, and the repository is left for
// the recovery to read (prepareListed says why).
func (w *workflowRuntime) prepareUnrecorded(ctx context.Context, issue intake.DispatchIssue, boot bool) (intake.DispatchIssue, error) {
	if issue.ResolvedRepoMissing {
		shown, err := w.dispatch.IssueRow(ctx, issue.Key)
		if err != nil {
			return issue, fmt.Errorf("read the repository Dispatch resolves for %s, which its event %d predates: %w", issue.Key, issue.Seq, err)
		}
		issue.ResolvedRepo, issue.ResolvedRepoMissing = shown.ResolvedRepo, false
	}
	if !issue.AdmissionBound() || issue.ResolvedRepo == "" {
		return issue, nil
	}
	read, recorded := w.repositories.lookup(issue.ResolvedRepo)
	if !recorded {
		return w.prepareRead(ctx, issue, boot)
	}
	if boot {
		return issue, nil
	}
	attempt, cancel := context.WithTimeout(ctx, w.reads().attempt)
	refreshed, err := w.defaultBranches.Named(attempt, read.Name)
	cancel()
	if err != nil {
		if _, _, limited := defaultBranchLimit(err); !limited && ctx.Err() == nil {
			w.log.Warn("workflow: the default branch of a repository an issue is recorded on was not read again, so the issue is recorded at the branch last read",
				"issue", issue.Key, "repo", read.Name.String(), "defaultBranch", read.DefaultBranch, "error", err)
		}
		return issue, nil
	}
	w.repositories.recordRepository(issue.ResolvedRepo, refreshed)
	return issue, nil
}

// prepareRead readies the event of an issue the workflow does not record whose repository no
// entry records issues on yet: the reads admission asks for, made here because the workflow's own
// resolution performs no I/O (ResolveRepository). What decides is GitHub, read now, in the one
// preparation step every preparation runs (prepareName) under the name the issue resolves to:
// each role App's installation on it, its own name and default branch (defaultBranches.Named),
// each read bounded by reads().attempt, and, once both Apps answered installed and GitHub named
// the repository, Dispatch's webhook App on it. Every answer is kept in the entry of the name it
// was read under (keepRead, keepWebhookAnswer).
//
// It is called only for a repository no entry records issues on and only for an issue admission
// would record (prepareUnrecorded), so it reads GitHub no second time for one whose read an entry
// keeps, nor for an issue nothing records. With boot set, for the boot's listing, it reads GitHub
// for nothing and leaves the repository to the recovery (leaveForRecovery; prepareListed says
// why). Every other one is read at each preparation, which is what a refusal that decides no
// later preparation means: an operator who installs the App, or a person who corrects a
// misspelled repository, is taken at the next preparation of the issue, with no wait and no
// restart.
//
// A repository GitHub answers both role Apps are not installed on, whose name a configured pair
// holds, has the pair's other name prepared too, under its own name: a transfer takes the
// repository out of every installation of the owner it names, both Apps' alike, since an App is
// installed on an owner, while the name it moved to is covered by the ones that have it. The issue
// is recorded on the name both Apps answer installed on, and the read is kept under both names
// (recordRepository). A name that holds one of the two Apps and not the other is the operator's
// own gap rather than a transfer, so the other name is read for neither App there.
//
// The three answers. Both Apps installed and GitHub naming the repository: the read is kept and
// the issue is recorded and admitted on it. A role App that is not installed, on the name and on
// the other name of its pair, and a name that is no <owner>/<name> at all: the event carries the
// refusal to its own apply (intake.DispatchIssue.RepositoryRefusal), which says it on the issue
// and decides nothing after it; a repository GitHub does not have is refused the same way, since
// GitHub answers that no App is installed on it. A read GitHub did not answer: the repository is
// left unread (leaveUnread), so the event is applied and acknowledged, its apply says nothing and
// records nothing, and the refresher's recovery takes the issue once a later read answers. The
// one exception is the admission's own rule for a read of the name and default branch GitHub
// refuses for its rate limit, of a repository the daemon holds no read of (defaultBranches.Named
// answers every other from what it holds, and an admission serves no record's branch in its
// place): that is an intake.RetryLater after the wait GitHub asked for (defaultBranchLimit), so
// the event is delivered again once the limit has passed, not every second into it, each delivery
// reading GitHub again. The limit is kept as the name's read error until a read answers.
//
// Dispatch's webhook App check refuses nothing: the issue is recorded whatever Dispatch says, and
// a check that failed is the gap's reason. It is made, and its answer kept, under the name the
// reads were made under, in GitHub's spelling, which is the name the record keeps and legion state
// lists it under, so the repository's gap is named from its first record on — but for a repository
// GitHub renamed: there the record keeps GitHub's new name, whose entry holds no installation
// answer yet, and the refresher's second job prepares it under that name (badLive, prepareLive).
//
// GitHub may answer the read under a name other than the one asked: a repository GitHub itself
// renamed is answered with a 301 to the name it holds it under now, which the read follows,
// while both role Apps answer installed on the old name, since an installation is the owner's.
// The issue is recorded on GitHub's name and at GitHub's default branch, and the read is kept
// under the asked name too (repositories.recordRepository): the apply of this very event, and
// every later preparation of an issue on it, ask under the name the issue resolves to, which is
// the one GitHub renamed away from.
func (w *workflowRuntime) prepareRead(ctx context.Context, issue intake.DispatchIssue, boot bool) (intake.DispatchIssue, error) {
	repo, err := ghrepo.Parse("the repository Dispatch resolves "+issue.Key+" to", issue.ResolvedRepo)
	if err != nil {
		// The refusal is posted on the issue (intake.DispatchIssue.RepositoryRefusal), and the
		// error quotes what Dispatch resolved the issue to, so it is kept as a far side's text is.
		// Its kind says no App can be installed on such a name, so a person is asked to set one.
		issue.RepositoryRefusal, issue.RepositoryRefusalKind = storetext.FarSideError(err.Error()), intake.RefusedName
		return issue, nil
	}
	if boot {
		w.leaveForRecovery(repo)
		return issue, nil
	}
	answer, err := w.prepareName(ctx, repo, repo, nil, false)
	if err != nil {
		return issue, err
	}
	refusal := answer.refusal()
	if partner, paired := w.repositories.renames.Partner(repo.String()); paired && len(answer.missing) == len(appauth.Roles) {
		moved, err := w.prepareName(ctx, partner, partner, nil, false)
		if err != nil {
			return issue, err
		}
		if len(moved.missing) != 0 {
			refusal += "; " + moved.refusal()
		} else {
			refusal = moved.refusal()
		}
		answer = moved
	}
	// answer.under is now the name both role Apps answered installed on, which the issue is
	// recorded on, unless the answer refuses it.
	switch {
	case len(answer.missing) != 0:
		w.readAnswered(repo)
		issue.RepositoryRefusal, issue.RepositoryRefusalKind = refusal, intake.RefusedByGitHub
		return issue, nil
	case answer.limited != nil:
		wait := answer.limited.wait
		return issue, &intake.RetryLater{After: wait, Err: fmt.Errorf("prepare %s on %s: GitHub's rate limit, retry in %s: %w", issue.Key, answer.under, wait, answer.limited.err)}
	case refusal != "":
		w.leaveUnread(repo, refusal+"; Legion reads it again")
		return issue, nil
	}
	// The read is kept before the marker is dropped: readAnswered starts the recovery of the
	// issues the repository left, and each of those preparations is to find the read here rather
	// than read GitHub again, which could fail and leave the repository unread once more.
	w.repositories.recordRepository(repo.String(), answer.read)
	if answer.under != repo {
		w.repositories.recordRepository(answer.under.String(), answer.read)
	}
	w.readAnswered(repo)
	return issue, nil
}

// ResolveRepository answers the workflow (workflow.Repositories) from memory: the repository
// resolved names as GitHub names it, at the default branch its entry holds, or why Legion does
// not record an issue on it. It answers from the entries alone (lookup), with the read kept for
// the repository, which is the one GitHub answer made for it however many issues name it and
// which the preparation of the issue's event made, or read again once it was older than its TTL,
// just before the apply (prepareUnrecorded), so a branch renamed on GitHub is taken. A repository
// no entry records issues on is one GitHub has not answered for: the issue is left as unread
// (workflow.Resolution.Unread), and recovered once a read answers (recoverRepositories); a
// refusal GitHub answered is carried on the event itself (intake.DispatchIssue.RepositoryRefusal).
//
// A repository GitHub renamed, which the issue resolves to under the name GitHub renamed it away
// from, is answered here under that old name: the entries hold the read under it as well as under
// GitHub's own name (repositories.recordRepository), and the answer carries GitHub's name and
// default branch, which is what the record keeps. So is a configured pair's `from` whose `to`
// both role Apps answered installed on (prepareRead).
func (w *workflowRuntime) ResolveRepository(resolved string) (workflow.Resolution, error) {
	read, recorded := w.repositories.lookup(resolved)
	if !recorded {
		return workflow.Resolution{Refusal: fmt.Sprintf("GitHub has not been read for %s yet", resolved), Unread: true}, nil
	}
	return workflow.Resolution{Repo: read.Name.String(), DefaultBranch: read.DefaultBranch, GitHubRepo: read.Name.String()}, nil
}

func repositoryNames(repos []ghrepo.Repository) []string {
	names := make([]string, 0, len(repos))
	for _, repo := range repos {
		names = append(names, repo.String())
	}
	return names
}
