package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/dispatch/delivery"
	"github.com/sjawhar/envoy/internal/dispatch/docs"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/refs"
	"github.com/sjawhar/envoy/internal/dispatch/text"
)

// results_ci.go answers a check CI proves (validCICheck) on the read of an issue's results. No
// role records a result for such a check (refuseCheckProvedByCI), and nothing is stored for it
// either: each read takes the head of each open pull request of the issue
// (delivery.Attributor.HeadsAttributedTo), or where none is open the merged one that merged last
// (delivery.NewestPullRequestHead), reads each such commit's check runs from GitHub once, in the
// repository of that pull request's own row, and derives a result at each from the run its
// `ci_check` names. A check that names the repository its CI runs in (`ci_repo`) takes those heads
// from the issue's pull requests in that repository alone, compared without case (R3), and no
// check run of another repository is read for it. The derived results go through the same
// comparisonReader a recorded result does, so one rule judges where both kinds stand.

// ciReadDeadline bounds the whole read of the check runs of every head of one results read, the
// token mints and every page together: the route is read inside a role's turn and inside the
// reviewer's gate, and a read that runs out is a failed read the next one repairs.
// githubapp.RequestTimeout bounds one call at twice this, so the bound is the context's
// (ciReadBound), which runs on the server's clock.
const ciReadDeadline = 10 * time.Second

// ciReadBound is ctx bounded by ciReadDeadline on c, the server's clock (s.clock(): Deps.Clock,
// the real clock in production), the bound of each read of GitHub a results read makes: the reads
// of every head together (readCIHeads), and each head's read inside it (readCIRuns). A var so a
// test can end a bound on an event of its own, once the reads it waits for have ended, and never
// on a clock a stopped scheduler runs past.
var ciReadBound = func(ctx context.Context, c clock.Clock) (context.Context, context.CancelFunc) {
	return c.WithTimeout(ctx, ciReadDeadline)
}

// ciHeadReadConcurrency is how many heads' check runs one results read reads at one time: the
// number the reconcile reads pull requests with (delivery's reconcilePartialConcurrency), so an
// issue with eleven open pull requests takes two rounds within the one ciReadDeadline.
const ciHeadReadConcurrency = 8

// ciCheckRunPages bounds the pages of one head's check runs, a hundred runs a page, as
// cireconcile bounds its own reads of the same listing: a listing GitHub keeps reporting full
// past it is a failed read rather than a loop.
const ciCheckRunPages = 100

// ciResultRole is the role a derived result names: the producer, never a role that recorded it.
const ciResultRole = "ci"

// ciResultActorKind is the kind of actor a derived result names, whose id is the slug of the
// GitHub App that created the run.
const ciResultActorKind = "github_app"

// ciResultIDPrefix is what a derived result's id begins with, before the check run's own id, so
// no derived id can be read as a stored row's uuid.
const ciResultIDPrefix = "ci-run:"

// ciObservedOutputRunes is how much of the run's output title and summary, taken together, a
// derived result's observed text carries.
const ciObservedOutputRunes = 2000

// ciUnreadDetailRunes is how long the detail of a check whose runs GitHub could not be read for
// is, at most: the bound ciObservedOutputRunes puts on a run's output.
const ciUnreadDetailRunes = ciObservedOutputRunes

// The cases that name why a check CI proves holds no derived result, beside the conclusions GitHub
// writes. A conclusion decides by its class (delivery.ProofOfCheckRun): a pass or a fail derives a
// result, and every other conclusion is its own case, which proves nothing.
const (
	ciCaseNotCompleted = delivery.CICaseNotCompleted
	ciCaseAbsent       = "absent"
	ciCaseNoHead       = "no_head"
	ciCaseUnreadable   = "github_unreadable"
	// ciCaseJobRecorded is a run that passed or failed at a head where the check's CI job
	// recorded a result of its own for the check (jobAtHeadRecorded): no_result, since the run's
	// conclusion is the whole job's.
	ciCaseJobRecorded = "job_recorded"
	// ciCaseNotDerivedAt is the `ci` of a read at a commit (?at=) that is none of the heads the
	// check is derived at (ciAt): no_result there, since Dispatch reads no check run at that
	// commit, and a run at another head is no answer at it.
	ciCaseNotDerivedAt = "not_derived_at"
	// ciCaseReadFailed is a check whose run Dispatch did not read because a read of its own did
	// not answer: unread. Where the issue has no open pull request and Dispatch cannot tell which
	// of its merged ones merged last (ciHeadsOf), in the repository the check names in `ci_repo`
	// where it names one, it reads no head, since the head it would read may be an older merge's.
	// At a head where the check's CI job recorded a result that names no repository, and
	// Dispatch's read of the repository the issue resolves to did not answer
	// (jobAtHeadUnresolved), whether that result or the run decides the head turns on the
	// repository the read would have named.
	ciCaseReadFailed = model.ReasonReadFailed
)

// ciRunCompleted is the status of a check run that has concluded.
const ciRunCompleted = "completed"

// ciRun is one GitHub check run, with the fields a derived result is made of.
type ciRun struct {
	id          int64
	name        string
	status      string
	conclusion  string
	completedAt time.Time
	htmlURL     string
	title       string
	summary     string
	appSlug     string
}

// deriveCIResults answers every check CI proves among checks (validCICheck, its block and whether
// it holds a recorded result): its `ci` member, the read at the commit the reader named or, where
// it named none, the read of the newest head (ciAt), and, at each head where the run that decides
// it passed or failed, the result derived from that run, merged into the results the read loaded
// for it, newest first (newestResultsFirst). The heads of a check that names no repository in
// `ci_repo` are the head of each open pull request of the issue, each read in the repository of
// its own row, or where none is open the merged one that merged last (R4). The heads of a check
// that names one are taken the same way from the issue's pull requests in that repository alone,
// compared without case (R3): a head of another repository is no head of the check, and no check
// run is read there for it. The checks of one scope share their heads (ciHeadSetsOf, ciHeadsOf),
// and the merged ones are ordered by the read's fill (fillMergeTimes, over fills, the memo
// listCheckResults made). In a read at a commit a reader named, each head of an open or a merged
// pull request at that commit, out of the same pull requests (those of the check's repository
// alone, where it names one) and of a repository and commit not among the heads yet, is read too,
// so a check CI proves read at a merged pull request's head answers from it. Where Dispatch cannot
// tell which merged one merged last, it reads no head for that scope, and the `ci` of each of its
// checks is unread for the case read_failed (ciCaseReadFailed). Where the scope holds no head, the
// `ci` of each of its checks is the case no_head, and that of a check naming a repository names it
// as its repo. GitHub is read once for each distinct head of every scope (readCIHeads), so a head
// two scopes share is read once, and each check is answered at its own heads alone. It answers
// each check's read at each of its heads, by block id and then by the head's repository and commit
// (ciHeadKey), which the comparison gives each subject (comparison.ci): two repositories at one
// commit each read their own runs there, and each derives a result of its own, so a fail in one is
// never hidden by a pass in the other (R8). At a head where the check's CI job recorded a result
// of its own for the check, the run would derive the check none (jobAtHead, ciCaseJobRecorded);
// no row this build reads is such a result, so jobs is nil and every head reads jobAtHeadNone. A
// head whose read did not end within the one ciReadDeadline of the whole read is unread there
// alone (readCIHeads). An issue holding no check CI proves asks nothing of the database or of
// GitHub. issueKey is the route's issue, whose Verification document holds the checks and whose
// pull request heads they are read at. Only a failed read of Dispatch's own database is an error;
// whatever GitHub answers is a case of the answer.
func (s *server) deriveCIResults(ctx context.Context, reader *comparisonReader, issueKey string, checks []model.CheckBlock) (map[string]map[ciHeadKey]*model.CheckCI, error) {
	var proved []provedCI
	names := map[string]struct{}{}
	for index := range checks {
		if validCICheck(checks[index], len(checks[index].Results) > 0) {
			attributes := docs.CheckAttributesOfBlock(checks[index])
			proved = append(proved, provedCI{check: &checks[index], name: attributes.CICheck, repo: attributes.CIRepo, scope: s.ciRepoScopeOf(attributes.CIRepo)})
			names[attributes.CICheck] = struct{}{}
		}
	}
	if len(proved) == 0 {
		return nil, nil
	}
	// Every case below writes a line, and every line names the run, so the rule its words are kept
	// by is read before any of them; an issue holding no check CI proves still reads nothing.
	words, err := s.readLineWords(ctx, s.deps.Store.Pool)
	if err != nil {
		return nil, err
	}
	sets, err := s.ciHeadSetsOf(ctx, issueKey, reader, proved)
	if err != nil {
		return nil, err
	}
	// Each distinct head of every scope is read once, whichever checks are read at it, and a check
	// is answered below at its own scope's heads alone.
	var heads []delivery.NewestHead
	readAt := map[ciHeadKey]int{}
	for _, p := range proved {
		for _, head := range sets[p.scope].heads {
			key := ciHeadKeyOf(head.Repo, head.HeadSHA)
			if _, held := readAt[key]; !held {
				readAt[key] = len(heads)
				heads = append(heads, head)
			}
		}
	}
	var reads []ciHeadRead
	if len(heads) > 0 {
		reads = s.readCIHeads(ctx, heads, names)
	}
	var jobs map[string]map[ciHeadKey]jobAtHead
	answers := make(map[string]map[ciHeadKey]*model.CheckCI, len(proved))
	for _, p := range proved {
		set := sets[p.scope]
		switch {
		case !set.ordered:
			p.check.CI = ciUnconcluded(*p.check, p.name, nil, model.CIStateUnread, ciCaseReadFailed,
				fmt.Sprintf("Dispatch holds no time of merge for a merged pull request of %s, so it cannot tell which of them merged last, and read no head.", ciIssueIn(issueKey, p.repo)), words)
			continue
		case len(set.heads) == 0:
			p.check.CI = ciUnconcluded(*p.check, p.name, nil, model.CIStateNoResult, ciCaseNoHead,
				fmt.Sprintf("Dispatch holds no open or merged pull request head of %s.", ciIssueIn(issueKey, p.repo)), words)
			p.check.CI.Repo = p.repo
			continue
		}
		atHead := make(map[ciHeadKey]*model.CheckCI, len(set.heads))
		for _, head := range set.heads {
			key := ciHeadKeyOf(head.Repo, head.HeadSHA)
			read := reads[readAt[key]]
			job := jobs[p.check.BlockID][key]
			switch {
			case read.err != nil:
				atHead[key] = ciUnconcluded(*p.check, p.name, &head, model.CIStateUnread, ciCaseUnreadable,
					ciUnreadDetail(head, read.err), words)
				continue
			case job == jobAtHeadUnresolved:
				atHead[key] = ciUnconcluded(*p.check, p.name, &head, model.CIStateUnread, ciCaseReadFailed,
					fmt.Sprintf("Dispatch could not read the repository %s resolves to, so whether the result the check's CI job recorded at %s is of %s, and decides that head in place of the run, is not known.",
						issueKey, head.HeadSHA, head.Repo), words)
				continue
			}
			answer, result := ciAnswerOf(*p.check, p.name, head, read.runs[p.name], job == jobAtHeadRecorded, words)
			atHead[key] = answer
			if result != nil {
				p.check.Results = append(p.check.Results, *result)
			}
		}
		p.check.Results = newestResultsFirst(p.check.Results)
		p.check.CI = ciAt(*p.check, p.name, reader.at, set.heads, atHead, words)
		answers[p.check.BlockID] = atHead
	}
	return answers, nil
}

// ciIssueIn is how a `ci` detail names the pull requests whose heads a check is read at: the
// issue's, and those of the issue in repo where the check names one in `ci_repo`.
func ciIssueIn(issueKey, repo string) string {
	if repo == "" {
		return issueKey
	}
	return issueKey + " in " + repo
}

// ciAt is the `ci` of a check CI proves, out of atHead, the read at each of heads, the check's own
// heads (ciHeadsOf). With no commit named (at is noCommitNamed) it is the read at heads[0], the
// open pull request of the highest number. A commit named that one of heads is at takes the read
// at the first such head. A commit named that none of heads is at holds no result there for the
// case not_derived_at, which names that commit and each head the check is derived at, and no other:
// Dispatch reads no check run at that commit, and the run at another head is no answer at it.
func ciAt(check model.CheckBlock, name, at string, heads []delivery.NewestHead, atHead map[ciHeadKey]*model.CheckCI, words lineWords) *model.CheckCI {
	if at == noCommitNamed {
		return atHead[ciHeadKeyOf(heads[0].Repo, heads[0].HeadSHA)]
	}
	derivedAt := make([]string, len(heads))
	for index, head := range heads {
		if head.HeadSHA == at {
			return atHead[ciHeadKeyOf(head.Repo, head.HeadSHA)]
		}
		derivedAt[index] = fmt.Sprintf("at %s, the head of %s#%d", head.HeadSHA, head.Repo, head.Number)
	}
	ci := ciUnconcluded(check, name, nil, model.CIStateNoResult, ciCaseNotDerivedAt,
		fmt.Sprintf("Dispatch holds no result of this check at %s, since it derives the check only %s.", at, joinAnd(derivedAt)), words)
	ci.Commit = at
	return ci
}

// ciHeadKey is one head a check CI proves is read at: the repository of its pull request, where
// its check runs are read, and its commit. Two repositories may hold one commit, each with runs of
// its own there, so every step of the read keys a head by both (deriveCIResults, ciHeadsOf,
// eachSubjectStands), never by the commit alone.
type ciHeadKey struct {
	repo   string
	commit string
}

// ciHeadKeyOf is the one key constructor for inserting and looking up a repository's head.
func ciHeadKeyOf(repo, commit string) ciHeadKey {
	return ciHeadKey{repo: repo, commit: commit}
}

// jobAtHead is what the check's CI job recorded at one head, in rising order: of two readings at
// one head the higher stands, so a result that is of the head's repository decides the head
// whatever another result's unresolved repository would have said. No row this build reads is a
// CI job's result, so every head reads jobAtHeadNone (deriveCIResults).
type jobAtHead int

const (
	// jobAtHeadNone: no result of the job that counts is of the head's repository at its commit.
	jobAtHeadNone jobAtHead = iota
	// jobAtHeadUnresolved: the job recorded a result that counts at the head's commit and names
	// no repository, so it is of the issue's own, and the read of the repository the issue
	// resolves to did not answer: whether the result is of the head's repository is not known.
	jobAtHeadUnresolved
	// jobAtHeadRecorded: the job recorded a result there that counts, of the head's repository.
	jobAtHeadRecorded
)

// ciHeadSet is the heads the checks CI proves of one scope are read at (ciHeadsOf), and ordered
// false where Dispatch cannot tell which merged pull request merged last and read no head.
type ciHeadSet struct {
	heads   []delivery.NewestHead
	ordered bool
}

// ciHeadSetsOf is the heads each scope of proved is read at, by the scope (ciRepoScopeOf): "" for
// the checks that name no repository in `ci_repo`, whose heads are of every repository (R4), and
// the repository's canonical name, lower-cased, for the checks that name one, whose heads are of
// that repository alone (R3). Each scope's heads are read once (ciHeadsOf), at a generation of
// the read's fill its own read ended at. A refresh one scope's fill makes can move another
// scope's rows, so where a later scope's read ended at another generation than an earlier one's,
// every scope is read again, as comparedWith reads the bases again: the heads each check is read
// at are then the heads its comparison names. Each row is refreshed once a read (refreshMerge),
// so the reads settle.
func (s *server) ciHeadSetsOf(ctx context.Context, issueKey string, reader *comparisonReader, proved []provedCI) (map[string]ciHeadSet, error) {
	for {
		sets := map[string]ciHeadSet{}
		var settled uint64
		moved := false
		for _, p := range proved {
			if _, read := sets[p.scope]; read {
				continue
			}
			heads, ordered, err := s.ciHeadsOf(ctx, issueKey, p.scope, reader)
			if err != nil {
				return nil, err
			}
			if len(sets) > 0 && reader.fills.generation != settled {
				moved = true
			}
			settled = reader.fills.generation
			sets[p.scope] = ciHeadSet{heads: heads, ordered: ordered}
		}
		if !moved {
			return sets, nil
		}
	}
}

// ciHeadsOf is the heads a check CI proves is read at, of the pull requests of issueKey
// (delivery.Attributor.HeadsAttributedTo) in the repository scope names (repositoryHeads), where
// scope is the check's (ciRepoScopeOf), and of every repository where it is "". Each decision it
// makes is made within those rows alone. The heads are the head of each open pull request there,
// each in its own row's repository and each commit of a repository once, the open pull request
// of the highest number first, whose read is the check's `ci`; where none is open there, the
// final head of the merged pull request that merged last there: in every repository the one head
// delivery.NewestPullRequestHead answers, and in one the head SQL marks as the newest merge among
// its rows (delivery.AttributedHead.NewestMergedInRepo); and none where Dispatch holds neither
// there. Where none is open, the merged pull requests are taken in the order they merged only
// once the read's fill (fillMergeTimes, over fills) says those rows can be: where it says they
// cannot, ordered is false and no head is read, since the head of the highest number, or of a
// merge with no time ordered last, may be an older merge's than the newest.
//
// In a read at a commit a reader named (`?at=`), each head of an open or a merged pull request
// at that commit, out of the same rows (those of the repository scope names, where it names one),
// is read too, after the heads those rules select, and alone where ordered is true and they select
// none (withNamedCommitHeads): a check CI proves read at a merged pull request's head answers from
// that head's run though no read naming no commit selects it (R8 lets `--at` name a merged pull
// request's head), and each repository among those rows whose pull request heads the commit is
// read there, so a fail in one is never hidden by a pass in another. A commit that heads no open
// or merged pull request there adds no head, so ciAt answers it not_derived_at and Dispatch reads
// no check run at it: the head of a pull request in another repository than the one scope names is
// no head of the check.
func (s *server) ciHeadsOf(ctx context.Context, issueKey, scope string, reader *comparisonReader) ([]delivery.NewestHead, bool, error) {
	for {
		generation := reader.fills.generation
		attributed, err := s.deps.Attributor.HeadsAttributedTo(ctx, s.deps.Store.Pool, issueKey, reader.answers)
		if err != nil {
			return nil, false, err
		}
		if scope != "" {
			attributed = repositoryHeads(attributed, scope)
		}
		var heads []delivery.NewestHead
		for _, head := range attributed {
			if head.Open {
				heads = withCIHead(heads, head)
			}
		}
		if len(heads) > 0 {
			slices.SortStableFunc(heads, func(a, b delivery.NewestHead) int { return b.Number - a.Number })
			return withNamedCommitHeads(heads, attributed, reader.at), true, nil
		}
		merged := make([]delivery.MergeTime, len(attributed))
		for index, head := range attributed {
			merged[index] = head.MergeTime()
		}
		ordered := s.fillMergeTimes(ctx, reader.fills, merged)
		if generation != reader.fills.generation {
			continue
		}
		if !ordered {
			return nil, false, nil
		}
		if scope != "" {
			for _, head := range attributed {
				if head.NewestMerged {
					heads = withCIHead(heads, head)
					break
				}
			}
			return withNamedCommitHeads(heads, attributed, reader.at), true, nil
		}
		head, found, err := delivery.NewestPullRequestHead(ctx, s.deps.Store.Pool, issueKey, reader.answers)
		if err != nil {
			return nil, true, err
		}
		if found {
			heads = append(heads, head)
		}
		return withNamedCommitHeads(heads, attributed, reader.at), true, nil
	}
}

// withNamedCommitHeads is heads followed by each of attributed whose commit is at, the commit a
// reader named, unless heads holds its repository and commit already (withCIHead), and heads
// alone where at is noCommitNamed.
func withNamedCommitHeads(heads []delivery.NewestHead, attributed []delivery.AttributedHead, at string) []delivery.NewestHead {
	if at == noCommitNamed {
		return heads
	}
	for _, head := range attributed {
		if head.HeadSHA == at {
			heads = withCIHead(heads, head)
		}
	}
	return heads
}

// withCIHead is heads with head after them, read in the repository of its own row, unless one of
// them is of that repository and commit already: two repositories at one commit are two heads,
// each read there (ciHeadKey).
func withCIHead(heads []delivery.NewestHead, head delivery.AttributedHead) []delivery.NewestHead {
	key := ciHeadKeyOf(head.Repo, head.HeadSHA)
	if slices.ContainsFunc(heads, func(held delivery.NewestHead) bool { return ciHeadKeyOf(held.Repo, held.HeadSHA) == key }) {
		return heads
	}
	return append(heads, delivery.NewestHead{Repo: head.Repo, Number: head.Number, HeadSHA: head.HeadSHA})
}

// ciHeadRead is GitHub's answer for the check runs at one head: the run of each name, or the
// error that made the read fail.
type ciHeadRead struct {
	runs map[string]*ciRun
	err  error
}

// readCIHeads reads the check runs of each head (readCIRuns), at most ciHeadReadConcurrency at one
// time, all under one ciReadDeadline: a head whose read did not end by then answers its error,
// and every other head keeps its own answer. Each answer is at the index of its head.
func (s *server) readCIHeads(ctx context.Context, heads []delivery.NewestHead, names map[string]struct{}) []ciHeadRead {
	ctx, cancel := ciReadBound(ctx, s.clock())
	defer cancel()
	reads := make([]ciHeadRead, len(heads))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(ciHeadReadConcurrency)
	for index, head := range heads {
		group.Go(func() error {
			runs, err := s.readCIRuns(groupCtx, head, names)
			reads[index] = ciHeadRead{runs: runs, err: err}
			return nil
		})
	}
	_ = group.Wait()
	return reads
}

// newestResultsFirst orders results as the read of the stored ones does (loadCheckResults), by
// newerResultFirst.
func newestResultsFirst(results []model.CheckResult) []model.CheckResult {
	slices.SortStableFunc(results, newerResultFirst)
	return results
}

// newerResultFirst is the one order of a check's results, the order the results read lists them
// in: newest first by CreatedAt, the higher ID first between two of one time. It is below zero
// where a comes before b, so a was recorded after b. Every choice of "the newest" result among
// several reads it (newestResultsFirst, subjectState), so the list and the results that decide a
// state never disagree on which result is newer.
func newerResultFirst(a, b model.CheckResult) int {
	if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
		return order
	}
	return strings.Compare(b.ID, a.ID)
}

// provedCI is a check CI proves, name, the run its `ci_check` names, and repo, the repository its
// `ci_repo` names or "" where it names none, each as the rules read it, trimmed
// (docs.CheckAttributesOfBlock): the block as served keeps `ci_check` and `ci_repo` as written.
// scope is repo's scope (ciRepoScopeOf), the key of the heads it is read at; repo, as the check
// writes it, is what its `ci` names.
type provedCI struct {
	check *model.CheckBlock
	name  string
	repo  string
	scope string
}

// ciRepoScope is the scope of the repository whose heads alone a check is read at and compared
// with (R3): that of the trimmed `ci_repo` of a check CI proves that carries one (ciRepoScopeOf),
// and "" for every other check. The read sets check.CI for exactly the checks CI proves
// (deriveCIResults), so the `ci_repo` of an ordinary check, one whose `ci_check` is missing or
// breaks a rule of a check CI proves, scopes nothing.
func (s *server) ciRepoScope(check model.CheckBlock) string {
	if check.CI == nil {
		return ""
	}
	return s.ciRepoScopeOf(docs.CheckAttributesOfBlock(check).CIRepo)
}

// ciRepoScopeOf is the scope a `ci_repo`, trimmed as the rules read it, names: the repository in
// the form Dispatch stores one it reads (refs.ParseExternalRepo: lower-cased, one trailing `.git`
// trimmed off the name, as GitHub strips it and as the rules take it, refs.SplitGitHubRepo), under
// its canonical name under this deployment's rename pairs (refs.Renames.Canonical), since every
// pull request row is stored under the canonical name, lower-cased, since rows are compared with
// it without case (repositoryHeads); and "" where it names none. A value refs.ParseExternalRepo
// refuses, such as one with a second `/`, whitespace inside or a `#` in its name, breaks the
// repository rule of `ci_repo`, and reaches here all the same: validCICheck holds a check CI
// proves to the rules of `ci_check` alone, and a write from the browser keeps such a `ci_repo`
// until settlement deletes it. It keeps its trimmed form, under its canonical name and
// lower-cased, so it names no stored row and the check reads no head (ciCaseNoHead). It never
// scopes to "", which is every repository (R4). Every key of a scope's heads and comparison is
// made here, so a check is read at the heads its comparison names.
func (s *server) ciRepoScopeOf(repo string) string {
	if repo == "" {
		return ""
	}
	if parsed, ok := refs.ParseExternalRepo(repo); ok {
		repo = parsed
	}
	return strings.ToLower(s.deps.Renames.Canonical(repo))
}

// readCIRuns reads every page of the check runs of head's commit, in head's own repository,
// under one ciReadDeadline, and answers the run of the highest id of each name in names: GitHub
// keeps every attempt of a run, and the newest decides (classify.mergeAttemptSets in the daemon
// keeps one name's run the same way). A row whose repository is no name GitHub allows
// (refs.SplitGitHubRepo) is the error before any GitHub call: a rename stored before the routes
// held names to that rule can make `acme/..` the canonical name of a row, and its halves would go
// into the paths as they are. A deployment holding no App key, a token GitHub would not mint, an
// HTTP error, a rate limit and the deadline are each the error, worded as GitHub answered it. The
// token never reaches it: it is sent in a header, and no answer names it.
func (s *server) readCIRuns(ctx context.Context, head delivery.NewestHead, names map[string]struct{}) (map[string]*ciRun, error) {
	owner, repo, err := refs.SplitGitHubRepo(head.Repo)
	if err != nil {
		return nil, fmt.Errorf("the pull request row's %w", err)
	}
	ctx, cancel := ciReadBound(ctx, s.clock())
	defer cancel()
	runs, err := s.readCIRunPages(ctx, owner, repo, head.HeadSHA, names)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, fmt.Errorf("no answer within %s: %w", ciReadDeadline, err)
	}
	return runs, err
}

// readCIRunPages is readCIRuns's own read, pages 1..N until the first page that is not full, as
// cireconcile reads the same listing.
func (s *server) readCIRunPages(ctx context.Context, owner, repo, sha string, names map[string]struct{}) (map[string]*ciRun, error) {
	token, err := s.deps.GitHub.RepositoryToken(ctx, owner, repo)
	if err != nil {
		return nil, fmt.Errorf("mint an installation token: %w", err)
	}
	newest := map[string]*ciRun{}
	for number := 1; number <= ciCheckRunPages; number++ {
		page, err := s.deps.GitHub.CommitCheckRuns(ctx, token, owner, repo, sha, number, "")
		if err != nil {
			return nil, err
		}
		for _, object := range page.Objects {
			name, _ := object["name"].(string)
			if _, wanted := names[name]; !wanted {
				continue
			}
			// encoding/json decodes a number into float64, which holds a check run's id exactly:
			// GitHub's ids are far below 2^53.
			id, _ := object["id"].(float64)
			if held, ok := newest[name]; !ok || int64(id) > held.id {
				newest[name] = ciRunOf(int64(id), name, object)
			}
		}
		if !page.Full {
			return newest, nil
		}
	}
	return nil, fmt.Errorf("the check runs did not end within %d pages", ciCheckRunPages)
}

// ciUnreadDetail is the detail of a check whose runs at head GitHub could not be read for, err
// the read's error, worded by gitHubErrorText: where GitHub refused or rate-limited the read, the
// error's text ends with GitHub's body as githubapp.ShownBody shows it, its first 512 characters
// of a page of check runs that may take 16 MiB, and that gives way to GitHub's `message`, read
// from the whole body, so the status stays. The sentence is then cut to ciUnreadDetailRunes.
func ciUnreadDetail(head delivery.NewestHead, err error) string {
	return text.HeadRunes(fmt.Sprintf("GitHub could not be read for the check runs of %s at %s: %s.",
		head.Repo, head.HeadSHA, gitHubErrorText(err)), ciUnreadDetailRunes)
}

// gitHubErrorText is the text of err, a GitHub read's error. Where GitHub refused the read
// (githubapp.StatusError) or rate-limited it (githubapp.RateLimitError), the body the error's
// text ends with, as githubapp.ShownBody shows it, is replaced by the `message` GitHub writes in
// the JSON it refuses a request with, read from the whole body, and left out where the body holds
// none (withGitHubMessage). Any other error keeps its text.
func gitHubErrorText(err error) string {
	var refused *githubapp.StatusError
	if errors.As(err, &refused) {
		return withGitHubMessage(err.Error(), githubapp.ShownBody(refused.Body), refused.Message())
	}
	if limited, ok := githubapp.AsRateLimit(err); ok {
		return withGitHubMessage(err.Error(), githubapp.ShownBody(limited.Body), limited.Message())
	}
	return err.Error()
}

// gitHubReason is err's text as a refusal sentence carries it: gitHubErrorText, cut to its first
// gitHubReasonBytes at a whole character (text.HeadBytes) where it is longer, saying so. The cut
// is the one bound of every 502 GITHUB_UNREADABLE that names GitHub's error (linkedReadRefusal,
// getAppInstallation) on the whole reason: an error GitHub answered with a page that is no JSON
// carries the page as githubapp.ShownBody shows it, its first 512 characters, which may take
// 2,048 bytes, and its size, after the request's own text, and an error of any other package
// carries whatever text it holds.
func gitHubReason(err error) string {
	reason := gitHubErrorText(err)
	head, cut := text.HeadBytes(reason, gitHubReasonBytes)
	if !cut {
		return reason
	}
	return fmt.Sprintf("%s… (GitHub's error, cut to its first %d of %d bytes)", head, len(head), len(reason))
}

// gitHubReasonBytes is the most bytes of GitHub's error gitHubReason keeps, about a kilobyte:
// room for the status and a message as GitHub writes one, while the refusal stays a sentence a
// caller prints whole.
const gitHubReasonBytes = 1024

// withGitHubMessage is reason, an error's text, with body, which ends it after ": ", replaced by
// ": " and message, or by nothing where message is "". A text that does not end so is kept.
func withGitHubMessage(reason, body, message string) string {
	kept, ends := strings.CutSuffix(reason, body)
	if !ends {
		return reason
	}
	if kept, ends = strings.CutSuffix(kept, ": "); !ends {
		return reason
	}
	if message == "" {
		return kept
	}
	return kept + ": " + message
}

// ciRunOf reads the check run id named name out of the object GitHub listed. A field GitHub
// left null or out reads as its zero value: a run not completed carries no conclusion and no
// completion time, and GitHub Actions fills no output for its own jobs.
func ciRunOf(id int64, name string, object map[string]any) *ciRun {
	run := &ciRun{id: id, name: name}
	run.status, _ = object["status"].(string)
	run.conclusion, _ = object["conclusion"].(string)
	run.htmlURL, _ = object["html_url"].(string)
	if completed, ok := object["completed_at"].(string); ok {
		run.completedAt, _ = time.Parse(time.RFC3339, completed)
	}
	if output, ok := object["output"].(map[string]any); ok {
		run.title, _ = output["title"].(string)
		run.summary, _ = output["summary"].(string)
	}
	if app, ok := object["app"].(map[string]any); ok {
		run.appSlug, _ = app["slug"].(string)
	}
	return run
}

// ciAnswerOf decides one check CI proves from run, the run named name at head, nil where head
// carries none: the `ci` member, which names head and, for a pass or a fail, the id of the result
// derived from run, and that derived result, nil for every other case. recorded says that the
// check's CI job recorded a result of its own for the check at head (jobAtHeadRecorded): a run
// that passed or failed there is then the case job_recorded and derives nothing, since its
// conclusion is the whole job's. words is the rule the pull-request body line keeps the run's name
// and the check's words by.
func ciAnswerOf(check model.CheckBlock, name string, head delivery.NewestHead, run *ciRun, recorded bool, words lineWords) (*model.CheckCI, *model.CheckResult) {
	at := fmt.Sprintf("%s, the head of %s#%d", head.HeadSHA, head.Repo, head.Number)
	switch {
	case run == nil:
		return ciUnconcluded(check, name, &head, model.CIStateNoResult, ciCaseAbsent,
			fmt.Sprintf("No CI run named %s is on %s.", name, at), words), nil
	case run.status != ciRunCompleted:
		return ciUnconcluded(check, name, &head, model.CIStateNoResult, ciCaseNotCompleted,
			fmt.Sprintf("CI run %s is %s at %s, and has not concluded.", run.name, run.status, at), words), nil
	}
	proof := delivery.ProofOfCheckRun(run.conclusion)
	switch {
	case proof.Case == ciCaseNotCompleted:
		return ciUnconcluded(check, name, &head, model.CIStateNoResult, ciCaseNotCompleted,
			fmt.Sprintf("CI run %s completed at %s with the conclusion %q, which is none yet.", run.name, at, run.conclusion), words), nil
	case proof.Verdict == "":
		return ciUnconcluded(check, name, &head, model.CIStateNoResult, proof.Case,
			fmt.Sprintf("CI run %s concluded %s at %s, which proves nothing.", run.name, run.conclusion, at), words), nil
	}
	if recorded {
		return ciUnconcluded(check, name, &head, model.CIStateNoResult, ciCaseJobRecorded,
			fmt.Sprintf("CI run %s concluded %s at %s, and its job recorded its own result of %s there: the conclusion of the whole job decides no check its job records.",
				run.name, run.conclusion, at, check.BlockID), words), nil
	}
	verdict := proof.Verdict
	result := model.CheckResult{
		ID:       ciResultIDPrefix + strconv.FormatInt(run.id, 10),
		IssueKey: check.IssueKey, CheckIssueKey: check.IssueKey,
		CheckArtifactID: check.ArtifactID, CheckBlockID: check.BlockID,
		CheckVersion: check.Version, CheckSHA256: check.SHA256,
		Role: ciResultRole, Surface: check.Surface, Run: run.name, Observed: ciObserved(*run),
		CommitSHA: head.HeadSHA, NegativeControl: check.NegativeControl, Verdict: verdict,
		Screenshots: []string{}, Actor: model.Actor{Kind: ciResultActorKind, ID: run.appSlug},
		CreatedAt: run.completedAt,
	}
	answer := &model.CheckCI{
		Run: run.name, State: verdict, Case: run.conclusion,
		Detail: fmt.Sprintf("CI run %s concluded %s at %s.", run.name, run.conclusion, at),
		Line:   ciVerdictLine(check, name, verdict, head.HeadSHA, words),
		Commit: head.HeadSHA, Repo: head.Repo, Result: result.ID,
	}
	return answer, &result
}

// ciUnconcluded is the `ci` member of a check its run, the one named name, did not decide, for
// the case given, at head, nil where Dispatch read no head.
func ciUnconcluded(check model.CheckBlock, name string, head *delivery.NewestHead, state, ciCase, detail string, words lineWords) *model.CheckCI {
	ci := &model.CheckCI{
		Run: name, State: state, Case: ciCase, Detail: detail,
		Line: fmt.Sprintf("- Check %s (%s): %s has no result (%s)", check.BlockID, check.When, ciRunOfLine(name, words), ciCase),
	}
	if head != nil {
		ci.Commit, ci.Repo = head.HeadSHA, head.Repo
	}
	return ci
}

// ciRunOfLine is the run a check's ci_check names as a pull-request body line names it: `CI run`
// and the name's words joined by single blanks, when the line drops none of them (lineWords.drops).
// The name is text the check's author wrote, so where the line drops any of its words, or the name
// has none, the line says `the CI run the check names` instead. The words left of a name that lost
// some are a run nobody can find (`0)` of `unit_tests (test_x.py, 0)`), and two such runs can read
// the same.
func ciRunOfLine(name string, words lineWords) string {
	fields := strings.Fields(name)
	if len(fields) == 0 {
		return "the CI run the check names"
	}
	for _, word := range fields {
		if words.drops(word) {
			return "the CI run the check names"
		}
	}
	return "CI run " + strings.Join(fields, " ")
}

// ciVerdictLine is the pull-request body line of a derived result: the recorded line's grammar,
// with the run that proved it (ciRunOfLine), where a recorded line names its recorder, and the
// check's own words where a recorded line carries the role's reading, since no role read anything.
// The words are kept by words and cut as checkResultLine keeps and cuts a reading; a check of whose
// words nothing is left after the cut ends the line at the run, as a check with no words does.
func ciVerdictLine(check model.CheckBlock, name, verdict, sha string, words lineWords) string {
	line := fmt.Sprintf("- Check %s (%s): %s at %s, from %s.", check.BlockID, check.When, verdict, sha, ciRunOfLine(name, words))
	tail := words.cut(words.keepThrough(check.Text, checkResultReadingRunes))
	if tail == "" {
		return line
	}
	return line + " " + tail
}

// ciObserved is what a derived result says was observed, one part a line: the run's conclusion,
// then its output title and summary together cut to ciObservedOutputRunes, then the run's URL. A
// part GitHub left empty is left out.
func ciObserved(run ciRun) string {
	parts := []string{"conclusion: " + run.conclusion}
	output := run.title
	if output != "" && run.summary != "" {
		output += "\n"
	}
	output += run.summary
	if output != "" {
		parts = append(parts, text.HeadRunes(output, ciObservedOutputRunes))
	}
	if run.htmlURL != "" {
		parts = append(parts, run.htmlURL)
	}
	return strings.Join(parts, "\n")
}
