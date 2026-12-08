package workspace

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/rolefile"
	"golang.org/x/sys/unix"
)

// ReviewHeadEnv names the variable a pod's reviewer is told the head the daemon gives it in
// (runtime/sandbox's agentEnv), which its role-init reads (internal/launcher) and hands
// ReviewRequestFor. A role-init of an image from before it reads no such variable, and a daemon
// from before it sets none, which ReviewRequestFor reads as no head given.
const ReviewHeadEnv = "LEGION_REVIEW_HEAD"

// ReviewRequestFor is the request a pod reviewer's role-init makes or refreshes its own clone with
// (internal/launcher): dir, its LEGION_WORKSPACE, must be the ReviewLocation of issue's workspace in
// a state directory's layout, and that workspace's shared clone is what it is cloned from; head is
// the head the daemon gives the reviewer (ReviewHeadEnv), "" from a daemon that gives none. A head
// the shared clone lacks is fetched into the review clone from GitHub, at the repository the
// layout names (the issue's recorded repository, which the runtime built the layout from), with
// the reviewer's own GitHub credential helper (OriginWithHelper), the one its gh bundle answers.
// Any other dir is refused, naming it.
func ReviewRequestFor(dir, issue, defaultBranch, head string) (ReviewRequest, error) {
	shared := IssueWorkspace(dir)
	located, err := locationOf(shared)
	if err != nil || shared == dir {
		return ReviewRequest{}, fmt.Errorf("%s is no reviewer's clone of an issue's workspace in a state directory's layout", dir)
	}
	if want, err := ReviewLocation(stateDirOf(shared), located.Repo, issue); err != nil || want != dir {
		return ReviewRequest{}, fmt.Errorf("%s is not the reviewer's clone of %s", dir, issue)
	}
	return ReviewRequest{Clone: located.Clone, Dir: dir, Repo: located.Repo, Issue: issue, DefaultBranch: defaultBranch, Head: head,
		Origin: OriginWithHelper(GitHubURL(located.Repo))}, nil
}

// ReviewOrigin is where and how a review provision fetches the head under review straight into a
// review clone it has just made, where the shared clone does not hold that head (reviewHead): URL,
// the issue's recorded repository on GitHub (GitHubURL) and never a URL the shared clone's
// configuration names, and the credential that fetch reads it with, made when the fetch runs and
// removed after it. The zero ReviewOrigin names none, and its provision fetches nothing from
// origin.
type ReviewOrigin struct {
	URL        string
	credential func() (remote, error)
}

// IsZero is whether o names no way to origin.
func (o ReviewOrigin) IsZero() bool { return o.credential == nil }

// OriginWithToken is the tmux daemon's way to url: token, the repository owner's read lease,
// asked when the fetch runs, under the shared clone's store lock as FromGitHub asks it, and handed
// to git as the one-shot credential under credentialDir (newProvisioningCredential), removed once
// the fetch is done.
func OriginWithToken(url string, token func() (string, error), credentialDir string) ReviewOrigin {
	return ReviewOrigin{URL: url, credential: func() (remote, error) {
		value, err := token()
		if err != nil {
			return remote{}, err
		}
		return newProvisioningCredential(credentialDir, value)
	}}
}

// OriginWithHelper is a pod reviewer's way to url: its own GitHub credential helper
// (GitHubCredentialHelper), which answers from the reviewer's gh bundle (LEGION_GH_OWNERS_DIR,
// GH_CONFIG_DIR) the role-init's environment names, for https://github.com alone and after a reset
// of every helper configured before it.
func OriginWithHelper(url string) ReviewOrigin {
	return ReviewOrigin{URL: url, credential: func() (remote, error) {
		return remote{env: []string{
			"GIT_ASKPASS=",
			"GIT_TERMINAL_PROMPT=0",
			"GIT_CONFIG_COUNT=4",
			"GIT_CONFIG_KEY_0=credential.helper",
			"GIT_CONFIG_VALUE_0=",
			"GIT_CONFIG_KEY_1=credential.https://github.com.helper",
			"GIT_CONFIG_VALUE_1=" + GitHubCredentialHelper,
			"GIT_CONFIG_KEY_2=credential.useHttpPath",
			"GIT_CONFIG_VALUE_2=true",
			"GIT_CONFIG_KEY_3=credential.interactive",
			"GIT_CONFIG_VALUE_3=false",
		}}, nil
	}}
}

// ReviewRootOf is the directory every reviewer's clone of the state directory sits under
// (ReviewRoot), for the issue's workspace dir in that directory's layout: what a pod's role-init
// covers in every role's namespace but the reviewer's.
func ReviewRootOf(dir string) (string, error) {
	if _, err := locationOf(dir); err != nil {
		return "", err
	}
	return ReviewRoot(stateDirOf(dir)), nil
}

// ReviewRequest is where ProvisionReviewClone makes a reviewer's clone and what from. Clone is the
// shared clone the review clone takes its objects from, and its record of origin's branches; Dir
// is the review clone (ReviewLocation). Head is the commit the daemon gives the reviewer, the head
// of the issue's pull request it records: the review clone stands there or the provision is
// refused. Origin is how a head the shared clone lacks is fetched into it from its origin first;
// with the zero Origin such a head is refused. A daemon that records no head for the issue gives
// none, and the head is then Issue's branch (Bookmark) as the shared clone last saw it at origin,
// else DefaultBranch's, for an issue whose branch origin no longer holds.
// StoreLock and CheckoutSlot are Request's, for the same steps: the lock is held while the shared
// clone's refs are read, and the checkout takes a place. A pod's reviewer passes neither: its
// role-init is the one provision of its pod's review clone, and a git fetch reads a shared clone
// that another role's git writes at that moment as git reads any repository it shares. Log, when
// set, is told each stale lock a refresh removes, each review clone made again because it named
// another object store, because its head is only at origin, because it holds more commits than
// its bound, because jj could not update its stale working copy or because its exclude file could
// not be written, and each bound past which a provision fetches no tree that jj's reads of the
// review would read (reviewTreeCommits).
type ReviewRequest struct {
	Clone, Dir           string
	Repo                 ghrepo.Repository
	Issue, DefaultBranch string
	Head                 string
	Origin               ReviewOrigin
	StoreLock            sync.Locker
	CheckoutSlot         func(ctx context.Context) (release func(), err error)
	Log                  func(string)
	// jjEnv is the environment every jj of the provision runs with (reviewJJEnv), which
	// ProvisionReviewClone sets.
	jjEnv []string
}

// reviewJJEnv is what every jj of ProvisionReviewClone reads in place of the process's own home: a
// home of the provision's own, home, for every place jj reads a configuration or a state from, as
// the launcher's workspace read has (internal/launcher's launcherReadEnv), and a JJ_CONFIG naming
// the empty file reviewJJConfig there. The reviewer writes its own home, and jj keeps the clone's
// repository configuration there by the clone's id, so a signing program, a file monitor or an
// alias either names would run in the provision's jj; in this home jj finds neither.
func reviewJJEnv(home string) []string {
	return []string{
		"HOME=" + home,
		"XDG_CONFIG_HOME=" + filepath.Join(home, ".config"),
		"XDG_STATE_HOME=" + filepath.Join(home, ".local", "state"),
		"XDG_CACHE_HOME=" + filepath.Join(home, ".cache"),
		"JJ_CONFIG=" + filepath.Join(home, reviewJJConfig),
	}
}

// reviewJJConfig is the empty file in the provision's jj home that JJ_CONFIG names.
const reviewJJConfig = "jj-config.toml"

// reviewProvisionEnv is what the git of ProvisionReviewClone's init, fetches, head and checkout
// reads besides the runner's pins: no global or system configuration, the four pack settings
// (packWindowConfig), which that git reads from nowhere else, since it skips the image's
// /etc/gitconfig and its runner removes the role environment's pairs, the reviewer's own pairs
// (ReviewGitConfig: the fsmonitor off, and no hook and no automatic maintenance, which the pins
// set again), and the file transport alone, the shared clone being a local path.
var reviewProvisionEnv = append(ReviewGitEnv(slices.Concat(packWindowConfig, ReviewGitConfig())), "GIT_ALLOW_PROTOCOL=file")

// reviewInspectEnv is reviewProvisionEnv for a git that only reads what the review clone holds: it
// fetches no object it lacks from the shared clone (GIT_NO_LAZY_FETCH), so a read of a commit the
// clone does not hold answers that it does not, rather than fetching that commit's whole history
// of commits and trees from the shared clone to answer.
var reviewInspectEnv = append(slices.Clone(reviewProvisionEnv), "GIT_NO_LAZY_FETCH=1")

// reviewUploadPack is the upload-pack every transfer from the shared clone into a review clone
// runs, on each fetch's command line and in the review clone's own remote.origin.uploadpack, so
// the reviewer's later reads that fetch a tree or blob run it too. It is git's shell command, and
// each of its parts is there for a reason. It allows object filters, which git's own upload-pack
// refuses by default: a review clone is a partial clone (--filter=tree:0), so each tree and blob
// the reviewer's git first reads is fetched from the shared clone through this, and without it
// that read's fetch warns "filtering not recognized by server" and fetches unfiltered. Its
// pack-objects reuses no object from the shared clone's packs (--no-reuse-object): a pack-objects
// that reuses objects builds the reverse index of the pack it reuses from, two 16-byte entries
// per object in git's radix sort where the pack has no .rev file, and a pod's shared clone has
// none, so on a copy of a shared clone of 15.5 million objects every upload-pack cost at least
// about 500 MiB in pack-objects whatever it sent (494 MiB for the 15,605 trees of a head's tree,
// 914 MiB for that head's 145,012 blobs), and the same trees took 22 MiB with no object reused and
// no delta searched. upload-pack hands its pack-objects command line to uploadpack.packObjectsHook,
// whose shell function here runs it with --no-reuse-object appended. pack.window=0 searches no
// delta, so each object goes whole over the local transport, and pack.threads=1 packs on one
// thread. git honours the hook only from protected configuration, which this command line's -c
// is: it outranks the shared clone's configuration, whose own uploadpack.packObjectsHook git
// ignores.
const reviewUploadPack = `git -c uploadpack.allowFilter=true -c pack.window=0 -c pack.threads=1 -c "uploadpack.packObjectsHook=f() { \"\$@\" --no-reuse-object; }; f" upload-pack`

// ReviewGitHubRemote names the review clone's remote of the issue's repository on GitHub, beside
// origin: origin is the shared clone, the clone's promisor, from which git fetches each tree and
// blob the reviewer reads that the clone lacks, so gh, which takes a command's own repository from
// a remote on github.com (internal/ghroute's ReadGitRemotes), finds that repository here, marked
// as gh's default (`remote.github.gh-resolved base`, the line `gh repo set-default` writes). It
// fetches by the default branch's refspec alone, or by none, and never by a wildcard
// (restoreGitHubRemote).
const ReviewGitHubRemote = "github"

// reviewStagingSuffix, then os.MkdirTemp's digits, ends the name of the temporary sibling a review
// clone is made in. The review clones of an issue's tasks stand side by side, `<key>` and
// `<key>.<part>`, and each clone makeReviewClone makes first removes every sibling named its
// clone's name, this suffix and digits; a slug holds no underscore (claim.IsTaskSlug), so no
// task's clone is such a sibling.
const reviewStagingSuffix = ".review_"

// oldReviewStagingPrefix, then os.MkdirTemp's digits, ends the name os.MkdirTemp gave a review
// clone's temporary sibling while the staging suffix was `.review-`. Each clone makeReviewClone
// makes also removes every sibling named its clone's name, this prefix and digits alone, so
// `<key>.review-x`, the review clone of the task whose slug is review-x, stays. A slug can be
// review- and digits alone (claim.IsTaskSlug takes review-17), and that task's review clone,
// `<key>.review-17`, would be removed: this sweep is safe only while nothing makes a task's review
// clone, and code that makes one must keep it off every name a task of the issue holds. This
// constant is no suffix, so TestNoTaskBranchIsAnotherWithASuffixOfAWorkingCopy does not read it.
const oldReviewStagingPrefix = ".review-"

// ProvisionReviewClone makes the reviewer's own clone at request.Dir, or brings the one there to
// the head. A new one starts empty (`git init`), with origin the shared clone's file:// URL, the
// clone's own remote.origin.uploadpack set to reviewUploadPack, its one fetch refspec the default
// branch's record at origin, or none where the daemon names no default branch, and its core.abbrev
// the length git abbreviates object ids to in the shared clone (restoreSharedOrigin), and takes
// each object it holds from there through git's
// transport. Over file:// git takes each object it reads through upload-pack and checks it
// against its name, rather than copying or linking the shared clone's files (a clone from a plain
// path hard-links them, and ignores --filter), so the review clone shares no object file with a
// clone another role writes to, and no objects/info/alternates the shared clone holds names a
// store it reads; a new clone that holds one all the same is refused
// (refuseAlternates). The review clone holds a bounded history of commits alone, with no tree
// (--filter=tree:0): origin's branches as the shared clone records them (its refs/remotes/origin)
// and the head, each tip fetched alone, and below them the history the review reads, fetched
// deeper until it is whole: the merge bases the review's reads compute, every commit on a path
// from the head or the default branch down to them, and the parents of each merge base of the
// head and the default branch (boundReviewHistory). Below that, git and jj read the history as
// stopping at the clone's shallow roots (.git/shallow): a read below them stops there. A git read
// by id of a commit the clone does not hold (`git show <id>`, `git diff <id> <head>`, `git
// merge-base --is-ancestor <id> <head>`) does not stop: git's lazy fetch, which sends no `have`
// line, takes that commit and every commit and tree of its history from the shared clone (a
// `--filter=tree:0 --depth=1` clone over file:// that held 1 commit held 51 commits and 50 trees
// after `git show <tip~250>`, git 2.53.0), and on a repository of millions of commits such a read
// can need more memory than the pod has free, and the pod's memory guard may stop it. So a
// reviewer reads a commit the clone does not hold, and older history, from GitHub, as its role
// prompt tells it (internal/prompts/roles/reviewer.md). git's own `git fetch
// --deepen=<n>` is no way to more of it: it marks each commit n below an old root as a root
// whether or not the clone holds that commit's parents through another path, so it can cut
// history the clone holds. No clone of a large repository's whole history
// fits beside a pod's other roles: a clone of every commit and tree (--filter=blob:none) of a
// repository of 15 million objects peaked above 3.9 GB and the pod's memory guard ended it, and
// on a synthetic history of 1.1 million commits a clone of the commits alone (--filter=tree:0)
// peaked at 1112 MiB and jj's import of them at 1947 MiB. A new clone that would hold more than
// reviewCommitBound commits is refused, naming its count, rather than cut. The clone holds the
// trees of the commits jj's reads of the review read (reviewTreeCommits), and only the blobs the
// review reads; git fetches any other tree or blob from the shared clone, its promisor remote,
// when it is first read, and jj fetches none. A head the shared clone does not hold is fetched
// from request.Origin straight into the new clone, whose configuration only this provision has
// written so far, its git reading no configuration of the shared clone's, and of the shared
// clone's objects only the delta bases origin's pack names (fetchFromOrigin), and so is each
// parent of it that the shared clone lacks, read as git reads a commit's parents
// (recordedParents, walkGitHubFrontier); after each such fetch the
// promisor remote git records for request.Origin's URL is removed (fetchFromGitHub), so the
// shared clone stays the clone's one promisor remote and no lazy read goes to GitHub. Then
// GitHub's remote beside origin, whose one fetch refspec is at most the default branch's
// (ReviewGitHubRemote), the trees jj's reads of the review need,
// in one transfer (fetchReviewTrees), a checkout of the head, detached, which fetches the head's
// blobs in one transfer, and jj colocated with it, since the shim's adoption of the working copy
// and every role's prompt run jj in the workspace; jj takes each shallow root as a root of the
// history. It is made under a temporary sibling and renamed into place only once whole, so a
// clone that stands at Dir is a finished one, and one that stands there without its .jj is no
// clone of this function's, and is removed and made again; a temporary sibling an earlier
// attempt left when it was killed is removed before the next is made.
//
// A clone already there is brought to the head as a fresh one would stand, at every provision, so
// a reviewer never starts on the head its clone was first made at: the git lock files a reviewer's
// git killed mid-write left in it are removed, since its only writer is the reviewer, which is not
// running while its next launch provisions; origin is set again to the shared clone, its
// upload-pack and its one refspec, or none where the daemon names no default branch, and
// core.abbrev to the shared clone's length
// (restoreSharedOrigin); origin's branches and the head are fetched again from the shared clone,
// with no network, and the clone's history is bounded as a new clone's is (boundReviewHistory);
// GitHub's remote is set again as a new clone has it (restoreGitHubRemote);
// the trees jj's reads of the review need (fetchReviewTrees)
// and the blobs of the head's tree that the clone lacks are fetched, each in one transfer, since jj
// reads no object a partial clone lacks and fetches none; jj's index is built again (`jj debug
// reindex`), since jj reads no history that a fetch added below a root it imported; a working copy
// jj finds stale is updated (`jj workspace update-stale`), since a provision cut off after its jj
// recorded an operation and before it updated the working copy leaves one, which `jj new` refuses;
// and `jj new <head>` puts the working copy on the head, leaving what the reviewer wrote there
// before in a change of its own. Five such clones are made again instead, each with a line to
// request.Log. One whose object store names another (objects/info/alternates, which on the tmux
// runtime any pane can write, every pane running as one user; remakeNamingAnotherStore) is removed
// first, so it neither reaches the reviewer nor stops every start of it after. One whose head the
// shared clone does not hold, where request.Origin is to fetch it (errHeadOnlyAtOrigin), is made
// again beside it and replaces it once whole (makeReviewClone), so that fetch, which carries a
// credential, reads only a configuration this provision has just made, and a head that still cannot
// be had leaves the clone there as it was. One that holds more commits than its bound
// (reviewCommitBound), as a clone of an earlier release's does (errOverReviewBound), is made again
// beside it and replaces it once whole, its history bounded from its first fetch, and where the new
// clone is over the bound too the provision is refused, leaving the clone there as it was.
// One whose stale working copy jj cannot update (errStaleWorkingCopy), as where @ was moved to a
// commit whose files the clone lacks, which jj reads and never fetches, is made again beside it
// and replaces it once whole. One whose .git/info/exclude the refresh cannot write `.codegraph/`
// into, whatever the error (errExcludeUnwritable), such as a symlink or a fifo the reviewer left
// there, is made again beside it the same way rather than refused at every start of the reviewer
// after, since a new clone's exclude file is git's own; what the reviewer wrote in the old clone
// goes with it.
// Whichever way a clone comes to the head, the HEAD of the clone at Dir, the clone the reviewer
// starts in, is then read once that clone is in place, and a clone that stands anywhere but the
// head is refused, naming both commits (requireReviewHead): a clone a provision of the same
// reviewer that ran beside this one put at Dir first is read the same way. The head it stands on
// is answered, which role-init logs as the head its reviewer starts on.
//
// The review clone's own .git/info/exclude holds `.codegraph/`, as the shared clone's does
// (excludeCodegraphDirectory), written into a new clone before its `jj git init` and into one
// already there before its first jj, so the warm-up's `codegraph init` there (WarmCodegraphIndex)
// leaves the reviewer's working copy clean: the review clone is a git repository of its own and
// reads no exclude file of the shared clone's.
//
// No other role's run writes it: a fetch copies neither the shared clone's configuration nor its
// hooks, and no normal git operation rewrites an object file of another clone's. Its init,
// fetches, head and checkout read no global or system configuration and run no fsmonitor or hook
// (reviewProvisionEnv), so nothing planted in the shared clone or the machine's configuration
// runs here; the reviewer's own git is held the same way (ReviewGitEnv, InstallReviewGit). The
// clone's own configuration is the reviewer's to write, an [include] of any file among it, so no
// command it names runs: every fetch from the shared clone names its upload-pack on the command
// line (reviewUploadPack), which outranks every configured one, and recurses into no submodule
// (--recurse-submodules=no), whose own configuration would name another; and every jj runs with a
// home and a JJ_CONFIG of the provision's own (reviewJJEnv), so neither the reviewer's user
// configuration nor the one jj keeps for the clone by its id reaches it, after the runner has
// removed each legacy configuration file of the clone's that jj would migrate (execRunner.Run).
// The shared clone's upload-pack reads the shared clone's configuration, and the one setting of it
// that would run a command there, uploadpack.packObjectsHook, counts only from protected
// configuration (system, global and command line), which only reviewUploadPack's own command line
// sets. It goes with the issue's workspace (RemoveReviewClone).
func ProvisionReviewClone(ctx context.Context, run Runner, request ReviewRequest) (string, error) {
	return provisionReviewClone(ctx, run, request, reviewCommitBound)
}

// provisionReviewClone is ProvisionReviewClone with commitBound the most commits the review clone
// may hold (boundReviewHistory).
func provisionReviewClone(ctx context.Context, run Runner, request ReviewRequest, commitBound int) (string, error) {
	switch {
	case !filepath.IsAbs(request.Clone) || !filepath.IsAbs(request.Dir):
		return "", fmt.Errorf("review clone %q of %q: each must be an absolute path", request.Dir, request.Clone)
	case underDirectory(request.Clone, request.Dir) || underDirectory(request.Dir, request.Clone):
		return "", fmt.Errorf("review clone %s and the shared clone %s: neither may lie in the other", request.Dir, request.Clone)
	case request.Repo.IsZero():
		return "", errors.New("review clone repository is required")
	case request.Issue == "":
		return "", errors.New("review clone issue is required")
	case request.Head != "" && !fullCommitID(request.Head):
		return "", fmt.Errorf("review clone of %s: the head under review %q is no full commit id", request.Issue, request.Head)
	}
	if err := refuseSymlinkedLayout(request.Dir, request.Dir); err != nil {
		return "", err
	}
	home, err := os.MkdirTemp("", "legion-review-jj-")
	if err != nil {
		return "", fmt.Errorf("make the review clone's jj home: %w", err)
	}
	defer func() { _ = os.RemoveAll(home) }()
	if err := os.WriteFile(filepath.Join(home, reviewJJConfig), nil, 0o600); err != nil {
		return "", fmt.Errorf("write the review clone's empty jj configuration: %w", err)
	}
	request.jjEnv = reviewJJEnv(home)
	complete := false
	if exists, err := pathExists(request.Dir); err != nil {
		return "", err
	} else if exists {
		if complete, err = pathExists(filepath.Join(request.Dir, ".jj")); err != nil {
			return "", err
		}
		if !complete {
			if err := rolefile.RemoveTree(request.Dir); err != nil {
				return "", fmt.Errorf("remove incomplete review clone %s: %w", request.Dir, err)
			}
		}
	}
	if complete {
		remade, err := remakeNamingAnotherStore(request)
		if err != nil {
			return "", err
		}
		complete = !remade
	}
	var head string
	if complete {
		head, err = refreshReviewClone(ctx, run, request, commitBound)
		switch {
		case err == nil:
		case errors.Is(err, errHeadOnlyAtOrigin):
			if request.Log != nil {
				request.Log(fmt.Sprintf("review clone %s: %v; a clone is made again beside it, whose fetch from %s reads only a configuration made now, and replaces it once whole", request.Dir, err, request.Origin.URL))
			}
		case errors.Is(err, errOverReviewBound):
			if request.Log != nil {
				request.Log(fmt.Sprintf("review clone %s: %v; a clone is made again beside it, its history bounded from its first fetch, and replaces it once whole", request.Dir, err))
			}
		case errors.Is(err, errStaleWorkingCopy):
			if request.Log != nil {
				request.Log(fmt.Sprintf("review clone %s: %v; a clone is made again beside it, and replaces it once whole", request.Dir, err))
			}
		case errors.Is(err, errExcludeUnwritable):
			if request.Log != nil {
				request.Log(fmt.Sprintf("review clone %s: %v; a clone is made again beside it, whose exclude file is git's own, and replaces it once whole", request.Dir, err))
			}
		default:
			return "", err
		}
	}
	if !complete || err != nil {
		// A clone already there is replaced only once the new one stands whole on the head.
		if head, err = makeReviewClone(ctx, run, request, complete, commitBound); err != nil {
			return "", err
		}
	}
	if err := requireReviewHead(ctx, run, request.Dir, head); err != nil {
		return "", err
	}
	return head, nil
}

// sharedCloneURL is the shared clone's file:// URL, over which a review clone takes its objects
// through git's transport (ProvisionReviewClone).
func sharedCloneURL(clone string) string { return "file://" + clone }

// makeReviewClone makes a new review clone (ProvisionReviewClone) under a temporary sibling of
// request.Dir and renames it into place once whole: an empty repository (`git init`) whose origin
// is the shared clone's file:// URL with reviewUploadPack and the default branch's refspec, or
// none where the daemon names no default branch, and
// whose core.abbrev is the shared clone's length (restoreSharedOrigin), then, under the shared
// clone's store lock, its history bounded (boundReviewHistory, with at most commitBound commits),
// which reads the head; GitHub's remote (restoreGitHubRemote), origin's HEAD and the commits whose
// trees jj's reads of the review need (reviewTreeCommits);
// then, in a checkout place, those trees (fetchReviewTrees), the head's checkout, which fetches
// the head's blobs, and jj colocated with it. With replace, the clone already at Dir is removed
// (RemoveReviewClone) only then, once the new one stands on the head, so a new clone that cannot
// be made leaves the one there as it was. It answers the head it read; a finished clone that a
// provision beside this one renamed into Dir first is kept, and ProvisionReviewClone reads where
// that one stands.
func makeReviewClone(ctx context.Context, run Runner, request ReviewRequest, replace bool, commitBound int) (string, error) {
	parent := filepath.Dir(request.Dir)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return "", fmt.Errorf("make the review clone's parent: %w", err)
	}
	base := filepath.Base(request.Dir)
	abandoned, err := filepath.Glob(filepath.Join(parent, base+reviewStagingSuffix+"*"))
	if err != nil {
		return "", err
	}
	old, err := filepath.Glob(filepath.Join(parent, base+oldReviewStagingPrefix+"*"))
	if err != nil {
		return "", err
	}
	for _, dir := range old {
		digits := strings.TrimPrefix(filepath.Base(dir), base+oldReviewStagingPrefix)
		if digits != "" && strings.Trim(digits, "0123456789") == "" {
			abandoned = append(abandoned, dir)
		}
	}
	for _, dir := range abandoned {
		if err := rolefile.RemoveTree(dir); err != nil {
			return "", fmt.Errorf("remove an abandoned review clone %s: %w", dir, err)
		}
	}
	temporary, err := os.MkdirTemp(parent, base+reviewStagingSuffix)
	if err != nil {
		return "", fmt.Errorf("make the review clone's temporary directory: %w", err)
	}
	defer func() { _ = rolefile.RemoveTree(temporary) }()
	if _, err := RunChecked(ctx, run, []string{"git", "init", "--quiet", temporary}, reviewProvisionEnv, parent); err != nil {
		return "", err
	}
	if err := restoreSharedOrigin(ctx, run, temporary, request.Clone, request.DefaultBranch, request.Log); err != nil {
		return "", err
	}
	head, err := func() (string, error) {
		store := &storeLock{locker: request.StoreLock}
		store.lock()
		defer store.unlock()
		head, err := boundReviewHistory(ctx, run, request, temporary, true, commitBound)
		if err != nil {
			return "", err
		}
		return head, refuseAlternates(temporary)
	}()
	if err != nil {
		return "", err
	}
	if err := excludeCodegraphDirectory(temporary); err != nil {
		return "", err
	}
	if err := restoreGitHubRemote(ctx, run, temporary, request.Repo, request.DefaultBranch); err != nil {
		return "", err
	}
	if err := pointOriginHeadAtDefault(ctx, run, temporary, request.DefaultBranch); err != nil {
		return "", err
	}
	trees, err := reviewTreeCommits(ctx, run, temporary, head, request.DefaultBranch, reviewTreeCommitLimit, request.Log)
	if err != nil {
		return "", err
	}
	err = inCheckoutPlace(ctx, request, func(bound time.Duration) error {
		// jj reads no object a partial clone lacks and fetches none, so the trees its reads of the
		// review need are fetched before its colocation below; the head's are the checkout's too.
		if err := fetchReviewTrees(ctx, run, temporary, trees, bound); err != nil {
			return err
		}
		for _, step := range []struct {
			dir  string
			argv []string
			env  []string
		}{
			// git fetches the blobs of the head's tree it lacks from the shared clone in one
			// transfer before it writes the tree, which jj's colocation below then reads.
			{temporary, []string{"git", "checkout", "--quiet", "--detach", head}, reviewProvisionEnv},
			// jj opens no repository here, so it runs in the parent (cloneSteps.dir says why).
			{parent, []string{"jj", "git", "init", "--colocate", temporary}, request.jjEnv},
		} {
			result, err := runCommandTimeout(ctx, run, step.argv, step.env, step.dir, bound)
			if _, err := checkedResult(step.argv, result, err); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if err := requireReviewHead(ctx, run, temporary, head); err != nil {
		return "", err
	}
	if replace {
		if err := RemoveReviewClone(request.Dir); err != nil {
			return "", fmt.Errorf("remove review clone %s for the one made again: %w", request.Dir, err)
		}
	}
	if err := os.Rename(temporary, request.Dir); err != nil {
		if complete, statErr := pathExists(filepath.Join(request.Dir, ".jj")); cloneCollision(err) && statErr == nil && complete {
			return head, nil
		}
		return "", fmt.Errorf("rename the review clone into place: %w", err)
	}
	return head, nil
}

// errStaleWorkingCopy is a refresh's answer where `jj workspace update-stale` could not update the
// review clone's stale jj working copy, as where @ was moved to a commit whose files the clone
// lacks, which jj reads and never fetches: the clone is made again (ProvisionReviewClone).
var errStaleWorkingCopy = errors.New("jj could not update the review clone's stale working copy")

// refreshReviewClone brings the review clone at request.Dir to the head (ProvisionReviewClone):
// the stale locks under its git directory and the packed-refs.new a killed git left at its top
// removed (removeLocksUnder), since the prune of the fetch below writes packed-refs, `.codegraph/`
// written into its .git/info/exclude (excludeCodegraphDirectory), origin set
// again to the shared clone, its upload-pack and its refspec, or none where the daemon names no
// default branch, and core.abbrev to the shared clone's length (restoreSharedOrigin),
// and, under the shared clone's store lock, its history bounded again (boundReviewHistory, with at
// most commitBound commits), which fetches origin's branches and the head again from the shared
// clone; GitHub's remote set again (restoreGitHubRemote); then the commits whose trees jj's reads
// of the review need (reviewTreeCommits), and, in a
// checkout place, those trees
// (fetchReviewTrees) and the head's blobs the clone lacks, each fetched in one transfer, jj's index
// built again (`jj debug reindex`), the working copy updated where jj finds it stale (`jj workspace
// update-stale`), and `jj new <head>` in the clone. It answers the head it read, which
// ProvisionReviewClone checks the clone stands on. A clone that holds more than commitBound
// commits, as a clone of an earlier release's does, which holds every commit of the shared clone,
// answers errOverReviewBound, one whose stale working copy jj cannot update answers
// errStaleWorkingCopy, and one whose exclude file cannot be written answers errExcludeUnwritable.
func refreshReviewClone(ctx context.Context, run Runner, request ReviewRequest, commitBound int) (string, error) {
	log := request.Log
	if log == nil {
		log = func(string) {}
	}
	why := "a review clone's only writer is its reviewer, which is not running while its launch provisions"
	if err := removeLocksUnder(filepath.Join(request.Dir, ".git"), time.Now(), log, why); err != nil {
		return "", err
	}
	if err := excludeCodegraphDirectory(request.Dir); err != nil {
		return "", fmt.Errorf("%w: %w", errExcludeUnwritable, err)
	}
	head, err := func() (string, error) {
		store := &storeLock{locker: request.StoreLock}
		store.lock()
		defer store.unlock()
		if err := restoreSharedOrigin(ctx, run, request.Dir, request.Clone, request.DefaultBranch, log); err != nil {
			return "", err
		}
		return boundReviewHistory(ctx, run, request, request.Dir, false, commitBound)
	}()
	if err != nil {
		return "", err
	}
	if err := restoreGitHubRemote(ctx, run, request.Dir, request.Repo, request.DefaultBranch); err != nil {
		return "", err
	}
	trees, err := reviewTreeCommits(ctx, run, request.Dir, head, request.DefaultBranch, reviewTreeCommitLimit, request.Log)
	if err != nil {
		return "", err
	}
	err = inCheckoutPlace(ctx, request, func(bound time.Duration) error {
		if err := fetchReviewTrees(ctx, run, request.Dir, trees, bound); err != nil {
			return err
		}
		if err := fetchHeadBlobs(ctx, run, request.Dir, head, bound); err != nil {
			return err
		}
		// jj imported each shallow root of the clone as a root of the history, and its index
		// keeps it one after a fetch has added history below it: jj would neither show that
		// history nor find a common ancestor in it, so a merge whose parents meet there would read
		// as a conflict. `jj debug reindex` builds the index again from the clone's commits as git
		// now reads them. A provision cut off after its jj recorded an operation and before that
		// jj updated the working copy leaves the working copy stale, and jj refuses `jj new` there,
		// as every command that reads the working copy, so every later launch would fail: `jj
		// workspace update-stale` updates it to the operation's @, and exits 0 where it is not
		// stale. jj reindexes a stale clone all the same, so it runs after the reindex. Where
		// update-stale fails, as where @ was moved to a commit whose files the clone lacks, the
		// refresh answers errStaleWorkingCopy, and the clone is made again. The runner guards each
		// jj as every jj it starts with -R (execRunner.Run): the clone's .jj held to a real
		// directory, and each legacy configuration file jj would migrate, the repository's and the
		// workspace's, removed first.
		jj := func(argv ...string) error {
			result, err := runCommandTimeout(ctx, run, argv, request.jjEnv, request.Dir, bound)
			_, err = checkedResult(argv, result, err)
			return err
		}
		if err := jj("jj", "debug", "reindex", "--color=never", "-R", request.Dir); err != nil {
			return err
		}
		if err := jj("jj", "workspace", "update-stale", "--color=never", "-R", request.Dir); err != nil {
			return fmt.Errorf("%w: %w", errStaleWorkingCopy, err)
		}
		return jj("jj", "new", byCommitID(head), "--color=never", "-R", request.Dir)
	})
	if err != nil {
		return "", err
	}
	return head, nil
}

// errExcludeUnwritable is a refresh's answer where it cannot write `.codegraph/` into the review
// clone's .git/info/exclude (excludeCodegraphDirectory), wrapping that function's error, whatever
// it is: the clone already there is made again (ProvisionReviewClone), and the new one's exclude
// file is git's own.
var errExcludeUnwritable = errors.New("its .git/info/exclude cannot be written")

// restoreSharedOrigin sets the review clone's origin at dir to the shared clone's file:// URL, its
// upload-pack to reviewUploadPack, its one fetch refspec to the default branch's record at origin
// (+refs/remotes/origin/<defaultBranch> to the same ref), or none where the daemon names no
// default branch (defaultBranch empty), and its
// core.abbrev to the length git abbreviates object ids to by itself in the shared clone at clone
// (reviewAbbrev of sharedCloneObjects, which tells log, which may be nil, each pack index it
// skips), each as the one value of its key. makeReviewClone sets them on the new clone, and a
// refresh sets them again: it fetches from origin by its name, the partial clone's promisor
// remote, from which the reviewer's git fetches each tree and blob it first reads, and the
// reviewer's own git, which on the tmux runtime runs as every pane's user, may have written any of
// them since; a clone of an earlier release, to which `git clone` gave the refspec
// +refs/heads/*:refs/remotes/origin/*, takes what a new one holds: the same refspec, or none where
// the daemon names no default branch. By that refspec a bare `git fetch origin` in the clone
// fetches only the shared clone's record of the default branch, whose history passes through the
// default branch the clone holds. With none it fetches the shared clone's HEAD, a local branch of
// the issue's workspace, which can stand below the clone's shallow roots, into FETCH_HEAD with
// that commit's whole history: a fetch into a shallow clone of a tip whose
// history passes through no commit the clone holds above its shallow roots sends it all. No fetch
// of a provision changes with it: each names its refspec or its ids on the command line, and a
// configured refspec only adds git's update of the ref it names where a fetch brings that ref,
// which fetchBranches' own refspec writes alike. core.abbrev is set because the review clone
// holds a bounded history: the length git takes by itself from the clone's own count of objects
// would be shorter than the one a clone of the whole repository prints, and a reviewer's `git
// log`, `git show` and `git show --remerge-diff` would print other ids than that clone's.
func restoreSharedOrigin(ctx context.Context, run Runner, dir, clone, defaultBranch string, log func(string)) error {
	if log == nil {
		log = func(string) {}
	}
	pairs := [][2]string{
		{"remote.origin.url", sharedCloneURL(clone)},
		{"remote.origin.uploadpack", reviewUploadPack},
		{"core.abbrev", strconv.Itoa(reviewAbbrev(sharedCloneObjects(clone, log)))},
	}
	if defaultBranch != "" {
		branch := "refs/remotes/origin/" + defaultBranch
		pairs = append(pairs, [2]string{"remote.origin.fetch", "+" + branch + ":" + branch})
	} else if err := unsetFetchRefspecs(ctx, run, dir, "origin"); err != nil {
		return err
	}
	return replaceCloneConfig(ctx, run, dir, pairs, reviewProvisionEnv)
}

// reviewAbbrev is the length to which git abbreviates an object id by itself (core.abbrev unset)
// in a repository whose packs hold count objects, as git 2.53's repo_find_unique_abbrev_r computes
// it from repo_approximate_object_count: the index of count's highest set bit plus one, halved and
// rounded up, and no less than 7 (FALLBACK_DEFAULT_ABBREV). A shared clone of 15.5 million objects
// gets 12, where a review clone's own few objects got 9. git still lengthens an abbreviation
// past it where it would name two objects.
func reviewAbbrev(count uint64) int {
	return max((bits.Len64(count)+1)/2, 7)
}

// sharedCloneObjects is the number of objects the pack indexes of the shared clone at clone hold,
// each `.idx` file of its git directory's objects/pack (packIndexObjects), read without running git
// there. Loose objects are left out, as git's own count (repo_approximate_object_count) leaves
// them out. git counts an index only where a regular file `<name>.pack` stands beside it, as stat
// reads it, following a link (add_packed_git gives no pack otherwise), so an index with none
// counts nothing here either, and is told to no log, since git counts nothing of it. An index
// that a repack removed since the directory was read counts nothing, its objects being in the pack
// that replaced it; each other index it cannot read, or that git would refuse to open, and a pack
// directory it cannot read, it tells log, naming it and why, and counts nothing of, so the length
// reviewAbbrev makes of the count can come out shorter than git's, never longer.
func sharedCloneObjects(clone string, log func(string)) uint64 {
	const skipped = "; its objects are left out of the count the review clone's core.abbrev is set from"
	pack := filepath.Join(clone, ".git", "objects", "pack")
	entries, err := os.ReadDir(pack)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log(fmt.Sprintf("read the shared clone's pack directory: %v%s", err, skipped))
		}
		return 0
	}
	var count uint64
	for _, entry := range entries {
		name, isIndex := strings.CutSuffix(entry.Name(), ".idx")
		if !isIndex {
			continue
		}
		if info, err := os.Stat(filepath.Join(pack, name+".pack")); err != nil || !info.Mode().IsRegular() {
			continue
		}
		objects, err := packIndexObjects(filepath.Join(pack, entry.Name()))
		switch {
		case errors.Is(err, fs.ErrNotExist):
		case err != nil:
			log(err.Error() + skipped)
		default:
			count += uint64(objects)
		}
	}
	return count
}

// packIndexSignature opens a pack index of version 2 or later (git's PACK_IDX_SIGNATURE); one of
// version 1 opens with its fanout table.
const packIndexSignature = "\xfftOc"

// packIndexHash is the length in bytes of each object id a review clone's shared clone's pack
// index holds, SHA-1's: the review clone is a SHA-1 repository (`git init`), and git fetches into
// it from no repository of another object format ("mismatched algorithms"), so a shared clone of
// SHA-256 has each of its indexes refused here and its provision refused at its first fetch.
const packIndexHash = 20

// packIndexObjects is the number of objects the pack index at index holds: the last of the 256
// big-endian entries of the fanout table that follows a version-2 index's signature and version
// (git's gitformat-pack). An index of any other version is refused, naming it and its version:
// git writes version 2 by default (pack.indexVersion) and reads no version past it. So is one git
// would refuse to open (check_packed_git_idx): a fanout table whose entries go down, or a file
// whose size is not one an index of that many objects of packIndexHash bytes has (its header and
// fanout table, an id, a CRC and an offset for each object, as many 8-byte offsets as one fewer
// than the objects at most, and the two trailing checksums). Any role can write the shared clone,
// so it opens the index as rolefile.OpenRegular opens a file, and refuses one that is a link or no
// regular file in its words, never following the one or waiting on the other.
func packIndexObjects(index string) (uint32, error) {
	file, err := rolefile.OpenRegular(unix.AT_FDCWD, index, index, unix.O_RDONLY, 0)
	if err != nil {
		return 0, fmt.Errorf("open the shared clone's pack index: %w", err)
	}
	defer func() { _ = file.Close() }()
	var header [8 + 256*4]byte
	if _, err := io.ReadFull(file, header[:]); err != nil {
		return 0, fmt.Errorf("read the signature, version and fanout table of the shared clone's pack index %s: %w", index, err)
	}
	if string(header[:4]) != packIndexSignature {
		return 0, fmt.Errorf("the shared clone's pack index %s is of version 1, not 2", index)
	}
	if version := binary.BigEndian.Uint32(header[4:8]); version != 2 {
		return 0, fmt.Errorf("the shared clone's pack index %s is of version %d, not 2", index, version)
	}
	var objects uint32
	for entry := 8; entry < len(header); entry += 4 {
		next := binary.BigEndian.Uint32(header[entry : entry+4])
		if next < objects {
			return 0, fmt.Errorf("the shared clone's pack index %s holds a fanout table whose entries go down, which git refuses", index)
		}
		objects = next
	}
	info, err := file.Stat()
	if err != nil {
		return 0, fmt.Errorf("read the size of the shared clone's pack index %s: %w", index, err)
	}
	least := uint64(len(header)) + uint64(objects)*(packIndexHash+4+4) + 2*packIndexHash
	most := least
	if objects > 0 {
		most += uint64(objects-1) * 8
	}
	if size := uint64(info.Size()); size < least || size > most {
		return 0, fmt.Errorf("the shared clone's pack index %s is of %d bytes, which no index of the %d objects its fanout table names is, and git refuses it", index, size, objects)
	}
	return objects, nil
}

// restoreGitHubRemote sets the review clone's remote of repository on GitHub (ReviewGitHubRemote)
// at dir, each key as its one value, as restoreSharedOrigin sets origin's: its URL; its one fetch
// refspec, the default branch's (+refs/heads/<defaultBranch>:refs/remotes/github/<defaultBranch>),
// or no fetch refspec at all where defaultBranch is empty; and gh's mark of it as the default
// repository (gh-resolved base). gh reads only the remote's URL and that mark. `git remote add`
// would give it git's refspec +refs/heads/*:refs/remotes/github/*, by which a bare `git fetch
// github`, `git fetch --all` or `git remote update` in this shallow clone fetches from GitHub the
// whole history of each branch whose history passes through no commit the clone holds, with every
// tree and blob: in a clone of 60 commits whose remote had one more branch at main~250, a bare
// `git fetch github` added 50 commits, 50 trees and 50 blobs (git 2.53.0). By the default branch's
// refspec such a fetch takes that branch alone, whose history passes through the default branch
// the clone holds; with none it takes GitHub's HEAD, its default branch, into FETCH_HEAD alone.
// Nothing else of GitHub's is set: no credential helper, since the reviewer's environment names
// its own (sandbox.GitConfigPairs), and origin stays the shared clone. makeReviewClone sets the
// remote on the new clone, and a refresh sets it again, creating each key the reviewer's git
// removed, since that git may have written any of them since, and a clone of an earlier release
// holds `git remote add`'s refspec.
func restoreGitHubRemote(ctx context.Context, run Runner, dir string, repository ghrepo.Repository, defaultBranch string) error {
	remote := "remote." + ReviewGitHubRemote
	pairs := [][2]string{{remote + ".url", GitHubURL(repository)}}
	if defaultBranch != "" {
		pairs = append(pairs, [2]string{remote + ".fetch", "+refs/heads/" + defaultBranch + ":refs/remotes/" + ReviewGitHubRemote + "/" + defaultBranch})
	} else if err := unsetFetchRefspecs(ctx, run, dir, ReviewGitHubRemote); err != nil {
		return err
	}
	pairs = append(pairs, [2]string{remote + ".gh-resolved", "base"})
	return replaceCloneConfig(ctx, run, dir, pairs, reviewProvisionEnv)
}

// unsetFetchRefspecs removes every fetch refspec of the review clone's remote named remote from the
// clone's own configuration at dir, whether or not it holds one.
func unsetFetchRefspecs(ctx context.Context, run Runner, dir, remote string) error {
	argv := []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "config", "--unset-all", "remote." + remote + ".fetch"}
	result, err := runCommand(ctx, run, argv, reviewProvisionEnv, dir)
	if err := answered(argv, result, err); err != nil {
		return err
	}
	// git config exits 5 where the key it is to unset is not there.
	if result.ExitCode != 0 && result.ExitCode != 5 {
		return commandFailure(argv, result)
	}
	return nil
}

// reviewTreeCommitLimit is how many of the commits from the merge base to the head, nearest the
// head, a provision fetches the trees of (reviewTreeCommits): a head far from the default branch,
// or one that shares no history with it, would otherwise have the trees of its whole history
// fetched, which is the clone that taking the commits alone keeps the provision from.
const reviewTreeCommitLimit = 1000

// reviewMergeDepth is how deep a provision follows jj's merge of the common ancestors of a merge's
// parents where they are more than one commit, as criss-cross merges leave them, and jj merges
// their trees over their own common ancestors in turn (mergeAncestors): for the trees it fetches
// (reviewTreeCommits) and for the history it holds (boundReviewHistory).
const reviewMergeDepth = 8

// reviewTreeCommits is each commit of the review clone at dir whose tree jj's reads of the review
// read. The clone holds commits alone (--filter=tree:0), of a bounded history (boundReviewHistory),
// and jj reads no object a partial clone lacks and fetches none: without those trees `jj diff -r`
// and `jj show` of a commit fail with `Object … of type tree not found`, and `jj log` prints that
// error in place of a merge's `(empty)`. The commits are the trunk, the commit the clone records
// for defaultBranch at origin (originBranch), if any; head's merge bases with it, from which the
// review reads the change; the commits head reaches and the trunk does not, only the limit nearest
// head where there are more, with a line to log naming the head and the limit (not the clone,
// whose directory a new clone's provision has not yet named); head, the trunk and each local
// branch, which jj log's default revset, `present(@) | ancestors(immutable_heads().., 2) |
// present(trunk())`, shows with each one's parent; the parents of every commit before, which a
// diff of it reads; and, for each merge among the commits before the parents, the common ancestors
// jj merges its parents' trees over (mergeAncestors). It reads commits alone and fetches nothing
// (inspectLines), and takes no checkout place: fetchReviewTrees fetches those commits' trees in
// one. log may be nil.
func reviewTreeCommits(ctx context.Context, run Runner, dir, head, defaultBranch string, limit int, log func(string)) ([]string, error) {
	if log == nil {
		log = func(string) {}
	}
	gitDir := "--git-dir=" + filepath.Join(dir, ".git")
	var commits []string
	seen := map[string]bool{}
	add := func(ids ...string) {
		for _, id := range ids {
			if !seen[id] {
				seen[id] = true
				commits = append(commits, id)
			}
		}
	}
	add(head)
	trunk, err := originBranch(ctx, run, dir, defaultBranch)
	if err != nil {
		return nil, err
	}
	between := []string{"git", gitDir, "rev-list", "--max-count=" + strconv.Itoa(limit+1), head}
	if trunk != "" {
		bases, err := mergeBases(ctx, run, dir, head, trunk)
		if err != nil {
			return nil, err
		}
		add(trunk)
		add(bases...)
		between = append(between, "--not", trunk)
	}
	listed, err := inspectLines(ctx, run, dir, "", run.Timeout(), between...)
	if err != nil {
		return nil, err
	}
	if len(listed) > limit {
		listed = listed[:limit]
		log(fmt.Sprintf("the head under review %s reaches more than the limit of %d commits that the default branch does not, so the trees of only the %d nearest it are fetched, and jj, which fetches none, cannot read the commits past them", head, limit, limit))
	}
	add(listed...)
	branches, err := inspectLines(ctx, run, dir, "", run.Timeout(), "git", gitDir, "for-each-ref", "--format=%(objectname)", "refs/heads")
	if err != nil {
		return nil, err
	}
	add(branches...)
	lines, err := inspectLines(ctx, run, dir, strings.Join(commits, "\n")+"\n", run.Timeout(), "git", gitDir, "rev-list", "--no-walk", "--parents", "--stdin")
	if err != nil {
		return nil, err
	}
	var merges [][]string
	for _, line := range lines {
		parents := strings.Fields(line)[1:]
		add(parents...)
		if len(parents) > 1 {
			merges = append(merges, parents)
		}
	}
	for _, parents := range merges {
		err := mergeAncestors(ctx, run, dir, parents, 1, log, func(_, ancestors []string) (bool, error) {
			add(ancestors...)
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return commits, nil
}

// fetchReviewTrees fetches from origin, the shared clone, in one transfer within bound, each tree
// that the review clone at dir lacks of commits (reviewTreeCommits): git lists them (`rev-list
// --objects --no-walk --missing=print --filter=blob:none`, which walks no parent and lists no
// blob), and fetches them by id with the blob filter, so each comes with its whole subtree and no
// blob (fetchLacking).
func fetchReviewTrees(ctx context.Context, run Runner, dir string, commits []string, bound time.Duration) error {
	return fetchLacking(ctx, run, dir, strings.Join(commits, "\n")+"\n", bound, "--filter=blob:none", "--stdin")
}

// mergeAncestors calls visit with each computation of common ancestors that jj's merge of the trees
// of parents takes, a merge's parents in their order, or common ancestors jj merges in turn, at
// depth: as jj-lib's merge_commit_trees takes them, for each parent after the first, the common
// ancestors of it and the parents before it (`git merge-base --all` of inputs, which answers what
// jj's common_ancestors does, mergeBases), each a commit whose tree jj reads; and where those are
// more than one commit and visit answers to follow them, the same of them as a list, one level
// deeper, to reviewMergeDepth, past which it tells log that it follows them no deeper. git lists
// common ancestors in an order of its own, so where three or more are merged the deeper ones it
// takes can differ from those jj reads.
func mergeAncestors(ctx context.Context, run Runner, dir string, parents []string, depth int, log func(string), visit func(inputs, ancestors []string) (follow bool, err error)) error {
	for i := 1; i < len(parents); i++ {
		inputs := slices.Concat(parents[i:i+1], parents[:i])
		ancestors, err := mergeBases(ctx, run, dir, inputs...)
		if err != nil {
			return err
		}
		follow, err := visit(inputs, ancestors)
		if err != nil {
			return err
		}
		if !follow || len(ancestors) < 2 {
			continue
		}
		if depth >= reviewMergeDepth {
			log(fmt.Sprintf("the common ancestors %s of %s are merged by jj past the depth of %d criss-cross merges that a provision follows, so neither the trees of their own common ancestors nor the history down to those is fetched", strings.Join(ancestors, ", "), strings.Join(parents, ", "), reviewMergeDepth))
			continue
		}
		if err := mergeAncestors(ctx, run, dir, ancestors, depth+1, log, visit); err != nil {
			return err
		}
	}
	return nil
}

// mergeBases is `git merge-base --all` of commits in the review clone at dir: the best common
// ancestors of the first commit and the others, none where they share no history (git's exit 1
// with nothing printed). It reads commits alone and fetches nothing (reviewInspectEnv).
func mergeBases(ctx context.Context, run Runner, dir string, commits ...string) ([]string, error) {
	argv := append([]string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "merge-base", "--all"}, commits...)
	result, err := runCommand(ctx, run, argv, reviewInspectEnv, dir)
	if err := answered(argv, result, err); err != nil {
		return nil, err
	}
	bases := OutputLines(result.Stdout)
	switch {
	case result.ExitCode == 0:
		return bases, nil
	case result.ExitCode == 1 && len(bases) == 0:
		return nil, nil
	}
	return nil, commandFailure(argv, result)
}

// inspectLines runs argv, a git that only reads the review clone at dir and fetches nothing
// (reviewInspectEnv), with stdin ("" for none) and within bound, and answers its output's lines,
// refusing an exit that is not 0.
func inspectLines(ctx context.Context, run Runner, dir, stdin string, bound time.Duration, argv ...string) ([]string, error) {
	result, err := run.Run(ctx, Command{Argv: argv, Env: reviewInspectEnv, Dir: dir, Stdin: stdin, Timeout: bound})
	if result, err = checkedResult(argv, result, err); err != nil {
		return nil, err
	}
	return OutputLines(result.Stdout), nil
}

// fetchHeadBlobs fetches from origin, the shared clone, in one transfer, each blob of head's tree
// that the review clone at dir lacks, within bound. jj reads no object a partial clone lacks and
// fetches none, so `jj new <head>` would fail on the first file the head changed; git lists the
// lacking blobs of the head's tree alone (`rev-list --objects --no-walk --missing=print`, which
// walks no parent), whose trees fetchReviewTrees has fetched, and fetches them by id
// (fetchLacking).
func fetchHeadBlobs(ctx context.Context, run Runner, dir, head string, bound time.Duration) error {
	return fetchLacking(ctx, run, dir, "", bound, head)
}

// fetchLacking lists each object the review clone at dir lacks of what `git rev-list --objects
// --no-walk --missing=print` with args lists, reading stdin ("" for none) and fetching nothing
// (inspectLines), and fetches those, its `?` lines, from origin, the shared clone, in one
// transfer, all within bound. It fetches them by id as git's own lazy fetch does: with no
// negotiation, and with the blob filter, so a tree comes with its whole subtree and no blob.
func fetchLacking(ctx context.Context, run Runner, dir, stdin string, bound time.Duration, args ...string) error {
	gitDir := "--git-dir=" + filepath.Join(dir, ".git")
	listed, err := inspectLines(ctx, run, dir, stdin, bound, slices.Concat([]string{"git", gitDir, "rev-list", "--objects", "--no-walk", "--missing=print"}, args)...)
	if err != nil {
		return err
	}
	var lacking strings.Builder
	for _, line := range listed {
		if id, missing := strings.CutPrefix(line, "?"); missing {
			lacking.WriteString(id + "\n")
		}
	}
	if lacking.Len() == 0 {
		return nil
	}
	fetch := []string{"git", gitDir, "-c", "fetch.negotiationAlgorithm=noop", "fetch", "--quiet", "--no-tags",
		"--no-write-fetch-head", "--recurse-submodules=no", "--filter=blob:none", "--upload-pack=" + reviewUploadPack, "--stdin", "origin"}
	result, err := run.Run(ctx, Command{Argv: fetch, Env: reviewProvisionEnv, Dir: dir, Stdin: lacking.String(), Timeout: bound})
	_, err = checkedResult(fetch, result, err)
	return err
}

// requireReviewHead refuses the review clone at dir unless the commit its git HEAD names is head,
// the one the daemon gives the reviewer (or, where it gives none, the one the provision brought it
// to): a reviewer reads the change through that HEAD, so a clone left at any other commit is
// refused, naming both, rather than handed to the reviewer.
func requireReviewHead(ctx context.Context, run Runner, dir, head string) error {
	result, err := RunChecked(ctx, run, []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "rev-parse", "HEAD"}, reviewInspectEnv, dir)
	if err != nil {
		return err
	}
	if at := strings.TrimSpace(result.Stdout); at != head {
		return fmt.Errorf("review clone %s stands on %s, not on %s, the head under review", dir, at, head)
	}
	return nil
}

// alternatesOf is the objects/info/alternates file of the review clone at dir, and whether one is
// there: a file that names another object store, which the clone's git would read objects from.
func alternatesOf(dir string) (string, bool, error) {
	alternates := filepath.Join(dir, ".git", "objects", "info", "alternates")
	if _, err := os.Lstat(alternates); err == nil {
		return alternates, true, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return alternates, false, fmt.Errorf("read the review clone's %s: %w", alternates, err)
	}
	return alternates, false, nil
}

// refuseAlternates refuses the new review clone at dir where its object store names another
// (alternatesOf): its git would read objects from a store that another role may write. A clone
// over file:// holds none, so this is a guard on git's own behaviour, and such a clone is refused
// rather than read.
func refuseAlternates(dir string) error {
	alternates, found, err := alternatesOf(dir)
	if err != nil || !found {
		return err
	}
	return fmt.Errorf("review clone %s: %s names another object store, which its git would read", dir, alternates)
}

// alternatesShown bounds what a log line quotes of a planted alternates file.
const alternatesShown = 1024

// remakeNamingAnotherStore removes the review clone at request.Dir where its object store names
// another (alternatesOf), and reports that it did, so the provision makes the clone again from the
// shared clone: a clone over file:// holds no such file, so one there was written into the clone
// since, and on the tmux runtime any pane can write it. It tells request.Log the file and what it
// names (its first alternatesShown bytes, read only from a regular file, opened as
// rolefile.OpenRegular opens one, so a link is not followed and a fifo not waited on), so the
// planted path is on record, and removes the clone as the issue's workspace removal does
// (RemoveReviewClone). What the reviewer wrote in the clone goes with it.
func remakeNamingAnotherStore(request ReviewRequest) (bool, error) {
	alternates, found, err := alternatesOf(request.Dir)
	if err != nil || !found {
		return false, err
	}
	named := "a file that is no regular file"
	if file, err := rolefile.OpenRegular(unix.AT_FDCWD, alternates, alternates, unix.O_RDONLY, 0); err == nil {
		body, _ := io.ReadAll(io.LimitReader(file, alternatesShown))
		named = strconv.Quote(strings.TrimSpace(string(body)))
		_ = file.Close()
	}
	if request.Log != nil {
		request.Log(fmt.Sprintf("review clone %s: %s names another object store, %s, which its git would read; the clone is removed and made again from the shared clone", request.Dir, alternates, named))
	}
	if err := RemoveReviewClone(request.Dir); err != nil {
		return false, fmt.Errorf("remove review clone %s, whose %s names another object store: %w", request.Dir, alternates, err)
	}
	return true, nil
}

// fullCommitID is whether id is a commit id as git writes one in full, lower-case hex of SHA-1's
// 40 digits or SHA-256's 64: a head the daemon gives is read by git as an object id and never as
// an option, a ref or a revision expression.
func fullCommitID(id string) bool {
	if len(id) != 40 && len(id) != 64 {
		return false
	}
	for _, r := range id {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// inCheckoutPlace runs checkout, a step that writes the review clone's whole working copy, holding
// one of request's checkout places and given the checkout's bound, as Provision's own checkout is.
func inCheckoutPlace(ctx context.Context, request ReviewRequest, checkout func(bound time.Duration) error) error {
	slot := Request{CheckoutSlot: request.CheckoutSlot}
	release, err := slot.checkoutPlace(ctx)
	if err != nil {
		return fmt.Errorf("check out review clone %s: wait for a checkout's place: %w", request.Dir, err)
	}
	defer release()
	if err := checkout(slot.checkoutBound()); err != nil {
		return fmt.Errorf("check out review clone %s: %w", request.Dir, err)
	}
	return nil
}

// reviewCommitBound is the most commits a review clone may hold (boundReviewHistory): a new clone
// whose history needs more is refused, naming its count and this bound, rather than cut, and a
// clone already there that holds more, as one an earlier release made of the shared clone's whole
// history does, is made again (errOverReviewBound). jj's import holds about 1.8 KiB of memory for
// each commit it imports (1947 MiB for a synthetic history of 1.1 million commits), so 100,000
// commits take about 180 MiB of it, under the 500 MiB a reviewer's role-init may peak at beside
// the other roles of its pod, with room for the head's working copy, and a last deepen that
// doubles the count stays under it.
const reviewCommitBound = 100000

// reviewDeepenFirst is how deep, in commits, the first fetch of deeper history reaches below each
// shallow root that keeps a review clone's history from being whole (reviewHistory.deepen); each
// fetch after it reaches twice as deep.
const reviewDeepenFirst = 64

// errOverReviewBound is a refresh's answer where the review clone already there holds more commits
// than its bound (reviewCommitBound): the clone is made again (ProvisionReviewClone), and the new
// one's history is bounded from its first fetch.
var errOverReviewBound = errors.New("the review clone holds more commits than a review clone may")

// reviewHistory is the review clone at dir while boundReviewHistory brings its history to its
// bound, under the shared clone's store lock: fresh where this provision made dir; bound the most
// commits it may hold; head request.Head ("" where the daemon gives none) until reviewHead has
// read the head under review, and that head after; shallow each commit of its .git/shallow with the
// parents it lacks, as the last fetch left them (settle); and gitHub each commit fetched from
// request.Origin rather than from the shared clone (walkGitHubFrontier).
type reviewHistory struct {
	ctx     context.Context
	run     Runner
	request ReviewRequest
	dir     string
	fresh   bool
	bound   int
	head    string
	shallow map[string][]string
	gitHub  []string
}

// boundReviewHistory brings the review clone at dir to a bounded history, under the shared
// clone's store lock, and answers the head under review; fresh is whether this provision made dir,
// and bound the most commits the clone may hold. git reads the history of a shallow clone as
// stopping at the commits its .git/shallow lists, and jj takes them as roots. The clone takes
// origin's branches as the shared clone records them, pruning the ones it no longer has, each tip
// alone (fetchBranches); then the head (reviewHead), alone likewise, and, where only GitHub held
// it, each parent the shared clone lacks (walkGitHubFrontier); then the history below them that
// the review reads (deepen): set B, the head's merge bases with the trunk and the common ancestors
// jj merges for each merge between, every commit on a path from the head or the trunk down to B,
// and the parents of each of the head's merge bases. Every fetch from the shared clone takes
// commits alone (--filter=tree:0), and each from GitHub a commit with the objects of its tree that
// GitHub does not find the clone to hold (--filter=blob:limit=1g, fetchFromOrigin). Every fetch
// that brings a commit names how deep it reaches, a tip alone (--depth=1) or deeper history below
// a shallow root by the root's id, since a fetch into a shallow clone of a tip whose history
// passes through no commit the clone holds above its shallow roots sends that tip's whole history;
// the branches' fetch, where the shared clone records no branch, names none and brings nothing
// (fetchBranches). Each fetch that brings a commit is followed by settle, which keeps
// .git/shallow true and refuses a clone over its bound.
func boundReviewHistory(ctx context.Context, run Runner, request ReviewRequest, dir string, fresh bool, bound int) (string, error) {
	h := &reviewHistory{ctx: ctx, run: run, request: request, dir: dir, fresh: fresh, bound: bound, head: request.Head}
	if err := h.fetchBranches(); err != nil {
		return "", err
	}
	head, err := h.reviewHead()
	if err != nil {
		return "", err
	}
	h.head = head
	if err := h.walkGitHubFrontier(); err != nil {
		return "", err
	}
	return head, h.deepen()
}

// fetchBranches fetches origin's branches as the shared clone records them (its
// refs/remotes/origin), pruning the ones it no longer has, each tip alone (--depth=1). git fails
// a fetch that names how deep it reaches where no ref of the remote matches its refspec, so where
// the shared clone records no branch (`git ls-remote`, through the upload-pack named on its
// command line), the fetch names no depth and only prunes.
func (h *reviewHistory) fetchBranches() error {
	const branches = "refs/remotes/origin/*"
	listed, err := RunChecked(h.ctx, h.run, []string{"git", "--git-dir=" + filepath.Join(h.dir, ".git"), "ls-remote", "--upload-pack=" + reviewUploadPack, "origin", branches}, reviewProvisionEnv, h.dir)
	if err != nil {
		return err
	}
	args := []string{"--prune", "origin", "+" + branches + ":" + branches}
	if strings.TrimSpace(listed.Stdout) != "" {
		args = append([]string{"--depth=1"}, args...)
	}
	return h.fetch(args...)
}

// fetchArgv is a fetch from origin, the shared clone, into the clone with args: commits alone
// (--filter=tree:0), no tag and no submodule, through the upload-pack named on the command line
// (reviewUploadPack).
func (h *reviewHistory) fetchArgv(args ...string) []string {
	return slices.Concat([]string{"git", "--git-dir=" + filepath.Join(h.dir, ".git"), "fetch", "--quiet", "--no-tags",
		"--recurse-submodules=no", "--filter=tree:0", "--upload-pack=" + reviewUploadPack}, args)
}

// fetch runs fetchArgv's fetch with args, refusing a fetch that fails, and settles the clone's
// history (settle).
func (h *reviewHistory) fetch(args ...string) error {
	argv := h.fetchArgv(args...)
	result, err := runCommandTimeout(h.ctx, h.run, argv, reviewProvisionEnv, h.dir, CloneTimeout)
	if _, err := checkedResult(argv, result, err); err != nil {
		return err
	}
	return h.settle()
}

// fetchCommit fetches commit from origin, the shared clone, by its id and alone (--depth=1), and
// answers whether the clone holds it then and what origin said, and settles the clone's history
// (settle) where it then holds it: a shared clone that does not hold it refuses the fetch, which
// is no failure here, and a refused fetch writes neither .git/shallow nor a pack. commit can be a
// parent read from a commit's object (walkGitHubFrontier), so it follows --end-of-options, after
// which git reads every word as a refspec and none as an option.
func (h *reviewHistory) fetchCommit(commit string) (bool, string, error) {
	argv := h.fetchArgv("--depth=1", "origin", "--end-of-options", commit)
	result, err := runCommand(h.ctx, h.run, argv, reviewProvisionEnv, h.dir)
	if err := answered(argv, result, err); err != nil {
		return false, "", err
	}
	said := strings.TrimSpace(result.Stderr)
	held, err := holdsCommit(h.ctx, h.run, h.dir, commit)
	if err != nil || !held {
		return false, said, err
	}
	if err := h.settle(); err != nil {
		return false, "", err
	}
	return true, said, nil
}

// fetchFromGitHub fetches commit from request.Origin, the issue's repository, alone, into a clone
// this provision made (fetchFromOrigin), removes from the clone's configuration the promisor
// remote git recorded there for request.Origin's URL (the section remote.<url>), settles the
// clone's history (settle), and answers why the clone does not hold it then, "" where it does:
// commit is then one whose parents the clone must hold, from the shared clone or from GitHub
// (walkGitHubFrontier). git's lazy fetch asks each promisor remote in turn for what the one before
// it did not send, so with that remote left a read of a tree or blob the shared clone cannot
// answer would go to GitHub. With it removed origin, the shared clone, stays the clone's one
// promisor remote: no lazy read goes to GitHub, and none needs a network or a credential. git
// writes the section at every such fetch, so a removal that fails refuses the provision with
// git's error. It writes it before it fetches, so a fetch that fails leaves it too, but the
// provision is then refused, and the clone it was making goes with its temporary directory
// (makeReviewClone).
func (h *reviewHistory) fetchFromGitHub(commit string) (string, error) {
	if failed := fetchFromOrigin(h.ctx, h.run, h.request, h.dir, commit); failed != "" {
		return failed, nil
	}
	if _, err := RunChecked(h.ctx, h.run, []string{"git", "--git-dir=" + filepath.Join(h.dir, ".git"), "config", "--remove-section", "remote." + h.request.Origin.URL}, reviewProvisionEnv, h.dir); err != nil {
		return "", err
	}
	if err := h.settle(); err != nil {
		return "", err
	}
	held, err := holdsCommit(h.ctx, h.run, h.dir, commit)
	if err != nil {
		return "", err
	}
	if !held {
		return fmt.Sprintf("origin %s answered its fetch and gave no such commit", h.request.Origin.URL), nil
	}
	h.gitHub = append(h.gitHub, commit)
	return "", nil
}

// reviewHeadRef is the ref a review clone holds at the head the daemon gave its reviewer, which jj
// shows the reviewer as the remote bookmark head-under-review@legion: jj reads a commit only
// through a ref it imports, and a head fetched by its id has no other.
const reviewHeadRef = "refs/remotes/legion/head-under-review"

// errHeadOnlyAtOrigin is a refresh's answer where the shared clone does not hold the head under
// review and request.Origin is to fetch it: the clone already there is made again
// (ProvisionReviewClone), and the new one fetches it from origin.
var errHeadOnlyAtOrigin = errors.New("the head under review is no commit of the shared clone")

// reviewHead is the head the clone is to stand on, read under the shared clone's store lock once
// origin's branches are fetched (boundReviewHistory). Where the daemon gives a head
// (request.Head), it is that commit: fetched by its id from origin, the shared clone, alone, where
// the branches did not bring it (fetchCommit). Where the shared clone does not hold it either and
// request.Origin names a way to it, a fresh clone (fresh: dir was made by this provision, so its
// configuration is this provision's alone) fetches it straight from origin (fetchFromGitHub), and
// a clone already there answers errHeadOnlyAtOrigin, so it is made again first. It is refused only
// where it still cannot be had, naming it and the commit the shared clone records for Issue's
// branch, with what each fetch answered, since what the shared clone's refs say is no part of
// what the reviewer reads. The clone's reviewHeadRef is then set to it. Where the daemon gives no
// head, it is Issue's branch at origin, else DefaultBranch's, as the fetch recorded them.
func (h *reviewHistory) reviewHead() (string, error) {
	request, dir := h.request, h.dir
	if request.Head == "" {
		for _, branch := range []string{Bookmark(request.Issue), request.DefaultBranch} {
			if branch == "" {
				continue
			}
			if at, err := originBranch(h.ctx, h.run, dir, branch); err != nil || at != "" {
				return at, err
			}
		}
		return "", fmt.Errorf("review clone of %s: the shared clone %s records neither %s nor %q at origin", request.Repo, request.Clone, Bookmark(request.Issue), request.DefaultBranch)
	}
	held, err := holdsCommit(h.ctx, h.run, dir, request.Head)
	if err != nil {
		return "", err
	}
	if !held {
		var said string
		if held, said, err = h.fetchCommit(request.Head); err != nil {
			return "", err
		}
		answers := []string{"the shared clone answered: " + said}
		switch {
		case held:
		case request.Origin.IsZero():
			answers = append(answers, "no origin is given to fetch it from")
		case !h.fresh:
			return "", fmt.Errorf("%w: %s holds no %s", errHeadOnlyAtOrigin, request.Clone, request.Head)
		default:
			failed, err := h.fetchFromGitHub(request.Head)
			if err != nil {
				return "", err
			}
			held = failed == ""
			if !held {
				answers = append(answers, failed)
			}
		}
		if !held {
			recorded, err := originBranch(h.ctx, h.run, dir, Bookmark(request.Issue))
			if err != nil {
				return "", err
			}
			if recorded == "" {
				recorded = "nothing"
			}
			return "", fmt.Errorf("review clone of %s: the head under review %s is no commit of the shared clone %s, whose %s at origin is %s, and it could not be had (%s)",
				request.Repo, request.Head, request.Clone, Bookmark(request.Issue), recorded, strings.Join(answers, "; "))
		}
	}
	if _, err := RunChecked(h.ctx, h.run, []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "update-ref", reviewHeadRef, request.Head}, reviewProvisionEnv, dir); err != nil {
		return "", err
	}
	return request.Head, nil
}

// walkGitHubFrontier fetches each parent the clone lacks of each commit fetched from GitHub
// (fetchFromGitHub), which the GitHub frontier is: a head only GitHub holds may have parents the
// shared clone lacks too, and deepen fetches deeper history from the shared clone alone. Each
// such parent is fetched from origin, the shared clone, by its id and alone (fetchCommit), and,
// where the shared clone does not hold it, from GitHub likewise, which makes it a commit of the
// frontier in turn; until each commit fetched from GitHub has its parents, so every shallow root
// left is a commit the shared clone answered for, or the clone holds more commits than its bound
// (settle). A head the shared clone holds, the usual case, fetches nothing here.
func (h *reviewHistory) walkGitHubFrontier() error {
	for {
		var lacking []string
		for _, commit := range h.gitHub {
			lacking = append(lacking, h.shallow[commit]...)
		}
		if len(lacking) == 0 {
			return nil
		}
		slices.Sort(lacking)
		for _, parent := range slices.Compact(lacking) {
			held, said, err := h.fetchCommit(parent)
			if err != nil {
				return err
			}
			if held {
				continue
			}
			failed, err := h.fetchFromGitHub(parent)
			if err != nil {
				return err
			}
			if failed != "" {
				return fmt.Errorf("review clone of %s at the head %s: %s, a parent of a commit fetched from origin %s, is no commit of the shared clone %s (the shared clone answered: %s), and it could not be had (%s)",
					h.request.Repo, h.head, parent, h.request.Origin.URL, h.request.Clone, said, failed)
			}
		}
	}
}

// deepen fetches deeper history below the shallow roots blockingRoots answers, until set B holds
// (blockingRoots answers none): from origin, the shared clone, by each root's id, reaching
// reviewDeepenFirst commits deep below it at first and twice as deep at each fetch after, but no
// deeper than the bound, past which no fetch could stay. A root is named by its id and never by a
// ref, which, where it moved since, would bring a new tip's whole history; and each fetch reaches
// deeper below the roots it names alone (--depth, counted from each), since `git fetch --deepen`
// deepens every shallow root of the clone, each other branch's tip among them, by as many commits.
// The roots, read from .git/shallow, follow --end-of-options, as fetchCommit's commit does.
// A fetch that leaves every root it named a root is refused, since no later one would get further.
func (h *reviewHistory) deepen() error {
	trunk := ""
	if h.request.DefaultBranch != "" {
		var err error
		if trunk, err = originBranch(h.ctx, h.run, h.dir, h.request.DefaultBranch); err != nil {
			return err
		}
	}
	for depth := reviewDeepenFirst; ; depth = min(2*depth, h.bound+1) {
		roots, err := h.blockingRoots(trunk)
		if err != nil || len(roots) == 0 {
			return err
		}
		if err := h.fetch(slices.Concat([]string{"--depth=" + strconv.Itoa(depth), "origin", "--end-of-options"}, roots)...); err != nil {
			return err
		}
		if !slices.ContainsFunc(roots, func(root string) bool { _, shallow := h.shallow[root]; return !shallow }) {
			return fmt.Errorf("review clone of %s at the head %s: the shared clone %s gave no history below %s, which the review reads", h.request.Repo, h.head, h.request.Clone, strings.Join(roots, ", "))
		}
	}
}

// blockingRoots is the shallow roots of the clone that the next fetch deepens for set B to hold,
// none where it holds. B is computed as the review's reads compute it, `git merge-base --all` of
// inputs answering ancestors (mergeBases): the head's merge bases with the trunk; for each of
// those that is a merge, and each merge the head reaches and none of them does, the common
// ancestors jj merges its parents' trees over, in turn where they are more than one commit
// (mergeAncestors). Each such computation holds where no commit of `git rev-list <inputs> --not
// <ancestors>` is a shallow root: every root the inputs reach then lies below an answer, so no
// commit the clone lacks could be a better common ancestor than the ones git and jj find. One that
// does not hold blocks each root that list holds and each root its answers reach (`git rev-list
// <ancestors>`): a listed commit can lie above an answer in the whole history on a path that
// crosses a root the answers reach, and only a fetch below that root fills the gap, where one below
// the listed root reaches further down, away from it. The head's merge bases hold too where none
// is itself a shallow root, so their parents, which a diff of each reads, are held. Where the
// head's merge bases do not hold, it answers the roots they block alone, since B's other
// computations start from them; and it follows no computation deeper that does not hold. Where the
// head and the trunk share no commit the clone holds, it answers the roots of one side alone, the
// head's or the trunk's, whose newest root by committer date is the newer, both sides' where they
// tie (newestSide), as git's own merge-base walk takes the newest commit first: the side that runs
// later reaches back toward the other, whose roots can already lie below where the two meet,
// rather than each fetch deepening both by as much. Each fetch moves that side's roots back in
// time, so the other side is taken once its newest root is the newer. With no trunk, B is empty,
// and every root the head reaches keeps the head's history from holding.
func (h *reviewHistory) blockingRoots(trunk string) ([]string, error) {
	if len(h.shallow) == 0 {
		return nil, nil
	}
	gitDir := "--git-dir=" + filepath.Join(h.dir, ".git")
	var roots []string
	seen := map[string]bool{}
	block := func(commit string) bool {
		if _, shallow := h.shallow[commit]; !shallow {
			return false
		}
		if !seen[commit] {
			seen[commit] = true
			roots = append(roots, commit)
		}
		return true
	}
	reaches := func(inputs, ancestors []string) (bool, error) {
		argv := slices.Concat([]string{"git", gitDir, "rev-list"}, inputs)
		if len(ancestors) > 0 {
			argv = slices.Concat(argv, []string{"--not"}, ancestors)
		}
		listed, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), argv...)
		if err != nil {
			return false, err
		}
		reached := false
		for _, commit := range listed {
			reached = block(commit) || reached
		}
		if !reached || len(ancestors) == 0 {
			return reached, nil
		}
		below, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), slices.Concat([]string{"git", gitDir, "rev-list"}, ancestors)...)
		for _, commit := range below {
			block(commit)
		}
		return true, err
	}
	if trunk == "" {
		_, err := reaches([]string{h.head}, nil)
		return roots, err
	}
	bases, err := mergeBases(h.ctx, h.run, h.dir, h.head, trunk)
	if err != nil {
		return nil, err
	}
	if len(bases) == 0 {
		// No commit is both the head's and the trunk's, so neither is any root.
		var sides [2][]string
		for i, tip := range []string{h.head, trunk} {
			if _, err := reaches([]string{tip}, nil); err != nil {
				return nil, err
			}
			sides[i], roots = roots, nil
		}
		if len(sides[0]) > 0 || len(sides[1]) > 0 {
			return h.newestSide(sides)
		}
	} else if _, err := reaches([]string{h.head, trunk}, bases); err != nil {
		return nil, err
	}
	for _, base := range bases {
		block(base)
	}
	if len(roots) > 0 {
		return roots, nil
	}
	between := []string{"git", gitDir, "rev-list", "--merges", "--parents", h.head}
	if len(bases) > 0 {
		between = slices.Concat(between, []string{"--not"}, bases)
	}
	merges, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), between...)
	if err != nil {
		return nil, err
	}
	if len(bases) > 0 {
		baseMerges, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), slices.Concat([]string{"git", gitDir, "rev-list", "--merges", "--parents", "--no-walk"}, bases)...)
		if err != nil {
			return nil, err
		}
		merges = append(baseMerges, merges...)
	}
	for _, line := range merges {
		// This walk tells request.Log nothing where it follows criss-cross merges no deeper:
		// reviewTreeCommits, after it, tells it that of the merges among the commits it lists,
		// whose trees it fetches, where this walk takes each merge the head reaches and the merge
		// bases do not, and each merge base that is a merge.
		err := mergeAncestors(h.ctx, h.run, h.dir, strings.Fields(line)[1:], 1, func(string) {}, func(inputs, ancestors []string) (bool, error) {
			reached, err := reaches(inputs, ancestors)
			return !reached, err
		})
		if err != nil {
			return nil, err
		}
	}
	return roots, nil
}

// newestSide is the shallow roots blockingRoots answers where the head and the trunk share no
// commit the clone holds, of sides, the head's roots and the trunk's: those of the side whose
// newest root by committer date (`git rev-list --no-walk --timestamp`) is the newer, both sides'
// where they tie. It reads commits alone and fetches nothing (inspectLines). The roots, read from
// .git/shallow, follow --end-of-options, after which git reads every word as a revision.
func (h *reviewHistory) newestSide(sides [2][]string) ([]string, error) {
	argv := slices.Concat([]string{"git", "--git-dir=" + filepath.Join(h.dir, ".git"), "rev-list", "--no-walk", "--timestamp", "--end-of-options"}, sides[0], sides[1])
	lines, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), argv...)
	if err != nil {
		return nil, err
	}
	dates := make(map[string]int64, len(lines))
	for _, line := range lines {
		date, commit, _ := strings.Cut(line, " ")
		seconds, err := strconv.ParseInt(date, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("git rev-list --no-walk --timestamp of review clone %s's shallow roots answered %q", h.dir, line)
		}
		dates[commit] = seconds
	}
	newest := [2]int64{-1, -1}
	for i, roots := range sides {
		for _, root := range roots {
			newest[i] = max(newest[i], dates[root])
		}
	}
	switch {
	case newest[0] > newest[1]:
		return sides[0], nil
	case newest[1] > newest[0]:
		return sides[1], nil
	}
	return slices.Concat(sides[0], sides[1]), nil
}

// settle keeps the clone's .git/shallow true after a fetch (reconcileShallow), keeping each commit
// left there with the parents it lacks, and refuses the clone where it then holds more commits
// than its bound (`git rev-list --count --all`): a new clone with an error that names the count,
// the bound, the head and the repository, a clone already there with errOverReviewBound, so it is
// made again. Nothing is cut to fit the bound.
func (h *reviewHistory) settle() error {
	shallow, err := reconcileShallow(h.ctx, h.run, h.dir)
	if err != nil {
		return err
	}
	h.shallow = shallow
	counted, err := inspectLines(h.ctx, h.run, h.dir, "", h.run.Timeout(), "git", "--git-dir="+filepath.Join(h.dir, ".git"), "rev-list", "--count", "--all")
	if err != nil {
		return err
	}
	count, err := strconv.Atoi(strings.Join(counted, ""))
	if err != nil {
		return fmt.Errorf("count the commits of review clone %s: %w", h.dir, err)
	}
	if count <= h.bound {
		return nil
	}
	if !h.fresh {
		return fmt.Errorf("%w: it holds %d commits, more than the bound of %d", errOverReviewBound, count, h.bound)
	}
	head := h.head
	if head == "" {
		head = "that the shared clone records for " + Bookmark(h.request.Issue)
		if h.request.DefaultBranch != "" {
			head += ", or else for " + h.request.DefaultBranch
		}
	}
	return fmt.Errorf("review clone of %s at the head %s: its history holds %d commits, more than the bound of %d commits a review clone may hold, and the clone is refused rather than cut to the bound",
		h.request.Repo, head, count, h.bound)
}

// reconcileShallow drops from the .git/shallow of the review clone at dir, whose commits git and
// jj read as roots of its history, each commit whose parents the clone all holds, and answers each
// commit left there with the parents it lacks. A fetch that names how deep it reaches lists there
// each commit at that depth, one whose parents the clone already holds too, which would cut
// history the clone holds; and a commit whose parents a later fetch brought is a root no longer.
// The parents are those each commit's object records (commitParents), which the file hides from
// git's walks, and the clone holds one where git finds it without fetching (lackingCommits). The
// file is written whole under another name in .git and renamed over it, or removed where no commit
// is left.
func reconcileShallow(ctx context.Context, run Runner, dir string) (map[string][]string, error) {
	path := filepath.Join(dir, ".git", "shallow")
	body, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("read review clone %s's shallow roots: %w", dir, err)
	}
	roots := OutputLines(string(body))
	parents, err := commitParents(ctx, run, dir, roots)
	if err != nil {
		return nil, err
	}
	var all []string
	for _, root := range roots {
		all = append(all, parents[root]...)
	}
	lacking, err := lackingCommits(ctx, run, dir, all)
	if err != nil {
		return nil, err
	}
	left := map[string][]string{}
	var kept []string
	for _, root := range roots {
		var missing []string
		for _, parent := range parents[root] {
			if lacking[parent] {
				missing = append(missing, parent)
			}
		}
		if len(missing) > 0 {
			left[root] = missing
			kept = append(kept, root)
		}
	}
	switch {
	case len(kept) == len(roots):
		return left, nil
	case len(kept) == 0:
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove review clone %s's shallow roots: %w", dir, err)
		}
		return left, nil
	}
	file, err := os.CreateTemp(filepath.Dir(path), "shallow.reconcile.*")
	if err != nil {
		return nil, fmt.Errorf("write review clone %s's shallow roots: %w", dir, err)
	}
	defer func() { _ = os.Remove(file.Name()) }()
	_, err = file.WriteString(strings.Join(kept, "\n") + "\n")
	if err == nil {
		err = file.Chmod(0o644)
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(file.Name(), path)
	}
	if err != nil {
		return nil, fmt.Errorf("write review clone %s's shallow roots: %w", dir, err)
	}
	return left, nil
}

// commitParents is the parents each of commits, which the review clone at dir holds, records in
// its object (`git cat-file --batch`), whether or not .git/shallow hides them from git's walks, as
// git reads them (recordedParents). It fetches nothing (reviewInspectEnv).
func commitParents(ctx context.Context, run Runner, dir string, commits []string) (map[string][]string, error) {
	argv := []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "cat-file", "--batch"}
	result, err := run.Run(ctx, Command{Argv: argv, Env: reviewInspectEnv, Dir: dir, Stdin: strings.Join(commits, "\n") + "\n", Timeout: run.Timeout()})
	if result, err = checkedResult(argv, result, err); err != nil {
		return nil, err
	}
	parents := make(map[string][]string, len(commits))
	answer := result.Stdout
	for _, commit := range commits {
		header, rest, _ := strings.Cut(answer, "\n")
		digits, found := strings.CutPrefix(header, commit+" commit ")
		size, err := strconv.Atoi(digits)
		if err != nil || !found || size >= len(rest) {
			return nil, fmt.Errorf("%s answered %q for the commit %s of review clone %s's shallow roots", strings.Join(argv, " "), header, commit, dir)
		}
		if parents[commit], err = recordedParents(commit, rest[:size]); err != nil {
			return nil, fmt.Errorf("read the parents of review clone %s's shallow roots: %w", dir, err)
		}
		answer = rest[size+1:]
	}
	return parents, nil
}

// recordedParents is the parents that object, the body of commit, records as git 2.53's
// parse_commit_buffer reads them: the `parent` lines that directly follow its first line, the
// `tree` line, up to the first other header. git reads no later `parent` header as a parent, and
// neither does this: a commit whose last header is `parent <text>`, after `committer`, is one `git
// hash-object -t commit -w` stores and `git fsck --strict` passes, and `git log --format=%P`
// shows the parents before it alone. Whoever can push to a pull request's head can write such a
// header, and its text, read as a parent the clone lacks, would reach a fetch's command line
// (walkGitHubFrontier). git reads a parent as 40 hex digits of SHA-1 in either case, and this returns
// its lower-case id. Every other value is refused, naming the commit and the value, as git refuses
// a commit whose parents are bad, and so is a commit whose first header is no tree.
func recordedParents(commit, object string) ([]string, error) {
	headers, _, _ := strings.Cut(object, "\n\n")
	lines := strings.Split(headers, "\n")
	if !strings.HasPrefix(lines[0], "tree ") {
		return nil, fmt.Errorf("the commit %s opens with %q, not its tree", commit, lines[0])
	}
	var parents []string
	for _, line := range lines[1:] {
		parent, ok := strings.CutPrefix(line, "parent ")
		if !ok {
			break
		}
		if len(parent) != 40 || strings.Trim(parent, "0123456789abcdefABCDEF") != "" {
			return nil, fmt.Errorf("the commit %s records the parent %q, which is no full SHA-1 commit id", commit, parent)
		}
		parents = append(parents, strings.ToLower(parent))
	}
	return parents, nil
}

// lackingCommits is each of commits that the review clone at dir does not hold, read without
// fetching (`git cat-file --batch-check`, reviewInspectEnv).
func lackingCommits(ctx context.Context, run Runner, dir string, commits []string) (map[string]bool, error) {
	lacking := map[string]bool{}
	if len(commits) == 0 {
		return lacking, nil
	}
	lines, err := inspectLines(ctx, run, dir, strings.Join(commits, "\n")+"\n", run.Timeout(), "git", "--git-dir="+filepath.Join(dir, ".git"), "cat-file", "--batch-check")
	if err != nil {
		return nil, err
	}
	for _, line := range lines {
		if commit, missing := strings.CutSuffix(line, " missing"); missing {
			lacking[commit] = true
		}
	}
	return lacking, nil
}

// fetchFromOrigin fetches commit, the head under review or a parent of a commit it fetched
// (walkGitHubFrontier), alone (--depth=1) and straight into the review clone at dir, one this
// provision has just made, from request.Origin.URL, the issue's recorded repository, with
// request.Origin's credential, made for this fetch and removed after it, and answers why it could
// not, "" where git fetched it. The fetch's own git reads no configuration of the shared clone's:
// neither the URL it names nor any other key of it, so no url.<base>.insteadOf, http.proxy or
// credential helper another role planted there sees the fetch or its credential. It reads the new
// clone's configuration alone, which this provision made and nothing else has written, and no
// global or system configuration, with the fsmonitor off and no hook (the runner's pins), every
// credential helper configured before request.Origin's reset, and two transports alone. One is
// that URL's own: https for GitHub, the file transport for a local repository, and nothing else,
// so a URL that names a command (ext::) or any other transport is never fetched from. The other is
// the file transport of the clone's promisor, the shared clone. Origin knows nothing of the partial
// clone: it sends the commit as a pack thin against the commits the clone holds, whose deltas can
// name a tree or blob of those commits that the clone lacks, and git reads each such base from the
// shared clone, through the new clone's own origin and its upload-pack (reviewUploadPack), as it
// takes the pack in. That upload-pack reads the shared clone's configuration, as every transfer
// from the shared clone does, and runs no command it names (ProvisionReviewClone), and it fetches
// no object the shared clone lacks from a promisor of the shared clone's own: git 2.45.1, and the
// security releases from 2.39.4 that carry the same fix, run upload-pack with lazy fetching off
// (the worker image's git is 2.47.3). The fetch recurses into no submodule
// (--recurse-submodules=no), so the file transport reaches the shared clone alone. It writes no
// FETCH_HEAD and starts no gc. The four pack settings are on its command line (isolatedGit), since
// its credential carries GIT_CONFIG pairs of its own. origin sends the commit alone, as a shallow
// root, since a fetch into a shallow clone of a commit whose history passes through no commit the
// clone holds above its shallow roots sends that commit's whole history; and with it each object
// of its tree that origin does not find the clone to hold, which holds commits alone
// (--filter=tree:0), with no tree. The fetch names a filter, blob:limit=1g, which makes git index
// origin's pack as a promisor pack, so that its connectivity check takes each tree origin left
// out, as reachable from the clone's commits, for a promisor's: fetchReviewTrees then fetches
// those from origin, the shared clone, and the head's checkout its blobs. GitHub refuses a file
// over 100 MiB, so the limit leaves out no blob; a local repository's upload-pack takes no filter,
// warns, and sends every one. git records the URL as a promisor remote in the new clone's
// configuration before it fetches (remote.<url>.promisor and partialclonefilter; for a local
// repository's path it warns that a remote's name cannot begin with '/', and fetches all the
// same), and fetchFromGitHub removes that section once the fetch is done, so origin, the shared
// clone, stays the clone's one promisor remote: no lazy read of the clone goes to GitHub, and none
// needs a network or a credential. origin's pack stays a promisor pack (its .promisor file), which
// is all the fetch's connectivity check needed. commit, which can be a parent read from a commit's
// object (walkGitHubFrontier), follows --end-of-options, as fetchCommit's commit does.
func fetchFromOrigin(ctx context.Context, run Runner, request ReviewRequest, dir, commit string) string {
	url := request.Origin.URL
	protocols := ""
	switch {
	case strings.HasPrefix(url, "https://"):
		protocols = "https:file"
	case filepath.IsAbs(url):
		protocols = "file"
	default:
		return fmt.Sprintf("origin %q is neither GitHub over https nor a local repository, so nothing was fetched from it", url)
	}
	credential, err := request.Origin.credential()
	if err != nil {
		return fmt.Sprintf("no credential to fetch it from origin %s: %v", url, err)
	}
	defer func() { _ = credential.remove() }()
	argv := slices.Concat(isolatedGit, []string{"-c", "core.fsmonitor=false", "--git-dir=" + filepath.Join(dir, ".git"), "fetch", "--quiet", "--no-tags",
		"--no-write-fetch-head", "--no-auto-gc", "--recurse-submodules=no", "--filter=blob:limit=1g", "--depth=1", url, "--end-of-options", commit})
	env := slices.Concat(isolatedGitConfig, []string{"GIT_ALLOW_PROTOCOL=" + protocols}, credential.env)
	result, err := runCommandTimeout(ctx, run, argv, env, dir, CloneTimeout)
	result.Stderr = credential.scrub(result.Stderr)
	if err := answered(argv, result, err); err != nil {
		return credential.scrub(fmt.Sprintf("its fetch from origin %s did not answer: %v", url, err))
	}
	if result.ExitCode != 0 {
		return fmt.Sprintf("origin %s answered: %s", url, strings.TrimSpace(result.Stderr))
	}
	return ""
}

// originBranch is the commit the review clone at dir records for branch at origin, as its last
// fetch of the shared clone's record brought it, "" where it records none.
func originBranch(ctx context.Context, run Runner, dir, branch string) (string, error) {
	argv := []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "rev-parse", "--verify", "--quiet",
		"refs/remotes/origin/" + branch + "^{commit}"}
	found, err := runCommand(ctx, run, argv, reviewInspectEnv, dir)
	if err := answered(argv, found, err); err != nil {
		return "", err
	}
	if found.ExitCode != 0 {
		return "", nil
	}
	return strings.TrimSpace(found.Stdout), nil
}

// pointOriginHeadAtDefault makes the review clone's refs/remotes/origin/HEAD name the issue's
// default branch at origin, or removes it where the clone records no such branch, before
// `jj git init --colocate` reads it. The clone is `git init` and fetches, and the branches' fetch
// (fetchBranches) copies the shared clone's refs/remotes/origin/HEAD, a symbolic ref there, as a
// plain ref at the commit it names, which can be the issue's own branch's: such a ref names no
// branch, so jj writes no trunk() alias from it, and its built-in trunk() names only a branch
// called main, master or trunk (jj 0.46 read a default branch called develop as the root commit),
// while the reviewer's git reads `origin` as that commit. jj writes the branch a symbolic origin
// HEAD names into the repository's configuration as its trunk() alias, `<branch>@origin`, with no
// present() around it, so once that branch leaves origin every jj command of the clone fails
// resolving trunk(): jj 0.46 resolves it for the short prefixes of each commit it prints, so the
// next provision's `jj new` fails too. The default branch is what trunk() means, and it stays at
// origin where the issue's branch goes once its pull request merges; with no origin HEAD, git
// reads no `origin` and jj keeps its built-in trunk(), which names its branches through present().
func pointOriginHeadAtDefault(ctx context.Context, run Runner, dir, defaultBranch string) error {
	gitDir := "--git-dir=" + filepath.Join(dir, ".git")
	at, err := originBranch(ctx, run, dir, defaultBranch)
	if err != nil {
		return err
	}
	argv := []string{"git", gitDir, "update-ref", "--no-deref", "-d", "refs/remotes/origin/HEAD"}
	if at != "" {
		argv = []string{"git", gitDir, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/" + defaultBranch}
	}
	_, err = RunChecked(ctx, run, argv, reviewProvisionEnv, dir)
	return err
}

// holdsCommit is whether the review clone at dir holds commit, a full commit id, as a commit. It
// fetches nothing (reviewInspectEnv): a commit the clone lacks is fetched by reviewHead's own
// fetch, which names what it fetches. commit can be a parent read from a commit's object
// (walkGitHubFrontier), so it follows --end-of-options, as fetchCommit's commit does.
func holdsCommit(ctx context.Context, run Runner, dir, commit string) (bool, error) {
	argv := []string{"git", "--git-dir=" + filepath.Join(dir, ".git"), "cat-file", "-e", "--end-of-options", commit + "^{commit}"}
	found, err := runCommand(ctx, run, argv, reviewInspectEnv, dir)
	if err := answered(argv, found, err); err != nil {
		return false, err
	}
	return found.ExitCode == 0, nil
}

// RemoveReviewClone removes the reviewer's clone at dir, which its issue's workspace removal does
// with the workspace. It refuses a dir reached through a link in the layout below the state
// directory first (refuseSymlinkedLayout), as Remove and ProvisionReviewClone do, so no step of it
// follows a link. It renames the clone aside (removingSuffix, as Remove does), so a kill in the
// slower delete after leaves no half a clone at dir, which ProvisionReviewClone would otherwise
// take for a whole one; an aside an earlier removal left is cleared first.
func RemoveReviewClone(dir string) error {
	if err := refuseSymlinkedLayout(dir, dir); err != nil {
		return err
	}
	aside := removingPath(dir)
	if err := rolefile.RemoveTree(aside); err != nil {
		return fmt.Errorf("clear a stale removal of review clone %s: %w", dir, err)
	}
	if exists, err := pathExists(dir); err != nil {
		return err
	} else if exists {
		if err := os.Rename(dir, aside); err != nil {
			return fmt.Errorf("rename review clone %s aside before removing it: %w", dir, err)
		}
	}
	return rolefile.RemoveTree(aside)
}
