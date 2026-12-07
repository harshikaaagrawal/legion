package daemon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/githubrest"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/phase"
	"github.com/sjawhar/legion/daemon/internal/record"
	"github.com/sjawhar/legion/daemon/internal/store"
	"github.com/sjawhar/legion/daemon/internal/store/storetext"
	"github.com/sjawhar/legion/daemon/internal/workflow"
)

// followHead is the per-issue read's check of pr's head against pull, GitHub's own read of it.
// The daemon otherwise moves a recorded head only on the pull_request synchronize webhook, and a
// webhook lost, or waiting behind hours of the GitHub
// consumer's backlog, leaves reviews and the CI verdict judged against an old head. When
// GitHub shows the pull request open at another head than the record holds now (the read looked
// its record up before it asked GitHub, and a webhook may have moved it since), it applies the
// intake.PullRequestSynchronized that webhook would have carried, with GitHub's updated_at as its
// clock, so the workflow decides it as it decides the webhook's (workflow's
// pullRequestSynchronized), behind the same fence: a read older than the record's clock moves
// nothing, and a webhook arriving later that is older than this read moves nothing either. The
// fence orders by GitHub's whole seconds, so a clock equal to the record's is not late. A record a
// webhook moved since the read looked it up is kept when this read is no newer than its clock: the
// read may predate that push within the same second, and following it would move the head back. A
// webhook of the same second arriving later runs as a redelivery does, and one applied between this
// function's read of the record and its apply is still undone by it - the record moves back to the
// head read here, judging it again, until the next read of the issue moves it forward.
//
// Before the synchronize it applies, oldest first, the pushes that took the branch to the new head,
// as their push webhooks would have carried them (headPushes): those webhooks wait in the same
// backlog, or were lost, and the workflow judges a move by the chain of its pushes
// (classify.AdvancePullRequestHead). When a recorded push already ends at the new head it applies
// none, and when no recorded push does they are the pushes GitHub's activity of the branch shows
// (lostPushes); a push that activity cannot be followed for is left to its webhook, as when a
// synchronize beats its push: a head with no known push is judged as such, and the push's own
// handler settles what only the push says, replaying the head run the head opened
// (classify.ApplyPush).
//
// It returns the record as the read goes on with it: as it stands when the head did not move, and
// otherwise as the synchronize left it, so the mergeability and review reads after it judge the
// head GitHub shows. On an error, or a record no longer open, it returns the record as it last
// read it, and the reads after it judge the pull request at that head; the next read of the issue
// follows it.
//
// GitHub's head is compared with the record's as the store would keep it (storetext.Text), since
// the record holds what the store kept of the head the synchronize named: compared as GitHub sent
// it, a head the store had to change would read as a move at every read.
func (w *workflowRuntime) followHead(ctx context.Context, github githubrest.Client, pr record.PullRequest, pull githubPullRequest) (record.PullRequest, error) {
	head := storetext.Text(pull.Head.SHA)
	if pull.State != "open" || head == "" || head == pr.HeadSHA {
		return pr, nil
	}
	current, err := w.openRecord(ctx, pr)
	if err != nil || current.HeadSHA == head {
		return current, err
	}
	if current.HeadSHA != pr.HeadSHA && !pull.UpdatedAt.After(current.HeadUpdatedAt) {
		return current, nil
	}
	pr = current
	pushes, err := w.headPushes(ctx, github, pr, head)
	if err != nil {
		return pr, err
	}
	w.log.Warn("workflow: GitHub shows a pull request at a head the daemon has not recorded; applying the synchronize its webhook would",
		"repo", pr.Repo, "pullRequest", pr.Number, "issue", pr.Issue, "recorded", pr.HeadSHA, "head", head, "updated_at", pull.UpdatedAt, "pushes", len(pushes))
	for _, push := range pushes {
		if _, err := intake.ApplyFact(ctx, w.pool, "github", push.eventID, push.fact, w.handlers...); err != nil {
			return pr, fmt.Errorf("apply the push to %s: %w", push.fact.After, err)
		}
	}
	eventID := fmt.Sprintf("head-read:%s:%s:%s#%d:%d", w.dispatchProject, w.bootID, pr.Repo, pr.Number, time.Now().UnixNano())
	fact := intake.PullRequestSynchronized{Repo: pr.Repo, Number: pr.Number, Branch: pr.Branch, HeadSHA: head, Body: pull.Body, UpdatedAt: pull.UpdatedAt}
	if _, err := intake.ApplyFact(ctx, w.pool, "github", eventID, fact, w.handlers...); err != nil {
		return pr, fmt.Errorf("apply the synchronize to %s: %w", head, err)
	}
	return w.openRecord(ctx, pr)
}

// openRecord is the record of pr's own row, the row of the branch it is on
// (record.Store.PullRequestRowOnBranch), which is its task's (record.PullRequest.Task), as it
// stands now, which must still be pr's and open. It is the row alone: the per-issue read builds
// facts from it and writes nothing of it.
func (w *workflowRuntime) openRecord(ctx context.Context, pr record.PullRequest) (record.PullRequest, error) {
	var current *record.PullRequest
	if err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		current, err = w.records.PullRequestRowOnBranch(ctx, tx, pr.Issue, pr.Branch)
		return err
	}); err != nil {
		return pr, fmt.Errorf("read the pull request record of %s: %w", pr.Issue, err)
	}
	if current == nil || current.State != record.PullRequestOpen || current.Number != pr.Number {
		return pr, fmt.Errorf("%s records pull request #%d open no longer", pr.Issue, pr.Number)
	}
	return *current, nil
}

// applyMergeability applies what GitHub's read of a pull request (pull: one GET /pulls/{number},
// or the same pull request as a base's batch query answers it by number, in the shape of that GET,
// graphQLPull.githubPullRequest) says about merging its head into its base, for every read of the
// pull request the daemon makes: the per-issue read (readIssuePullRequest), the merge-state ladder
// of one pull request (readMergeState), the reads of a base's batch (readChunk), and the outbox's
// two reads, the merge-queue read (mergeQueueRead) and the second read of a conflicting head
// (conflictConfirm), whose outbox attach hands this function. Every read that GitHub answers
// applies an intake.PullRequestMergeability fact: GitHub's lazily computed mergeability, its own
// merge state for the head, the base it names - this read is the one that records the base, both
// for a pull request whose record has none and as the answer to a push onto its base, which
// GitHub recomputed the mergeability for and sent no event about - the base commit it names, which
// the workflow logs with the read and records nowhere (intake.PullRequestMergeability.BaseSHA),
// and the moment the answer was in hand (intake.PullRequestMergeability.ReadAt).
//
// A read GitHub answered `mergeable: false` (record.MergeabilityConflicting) also reads the base's
// rules for its required status checks (readBaseRules), with github, the implement App's client
// of the repository the read of the pull request was made with (readPullRequest, or the query of
// a base's batch, queryChunk), and the fact carries them (intake.PullRequestMergeability.Rules): a
// conflict the workflow confirms is decided on them (dispatch://INFRA-4374 R0, workflow's
// mergeability). Any other answer reads no rules, and its fact carries none. The rules are read
// before the fact is applied, so no transaction waits on GitHub.
//
// A read that only confirms what is recorded applies the fact too, and then the read time is the
// only thing that moves, which is the point of applying it: a head read a minute ago and found
// `blocked` must read differently from a head nothing has read for a day, and the stamp
// is the only thing that tells them apart (record.PullRequest.StateReadAt). readAt is the moment
// the caller had GitHub's answer in hand, read by the caller straight after readPullRequest
// returned and before anything else it does with the answer: the per-issue read follows a head
// GitHub shows before it applies this (followHead), which makes more GitHub calls and waits on the
// fact lock, so a clock read here would date the answer to the end of that follow and make it
// look fresher than it is, which is the one thing the stamp exists not to do. eventID is the id
// the fact is applied under, the caller's: the per-issue read and the ladder name the read by the
// moment they had the REST answer (mergeabilityEventID), which makes each read a fact of its own;
// the stamp is that moment too unless a GraphQL answer replaced the REST one, when it is the
// GraphQL answer's own (readWholeAnswer), so the id and the stamp then differ by the second call.
// An outbox row names itself and its attempt, so a row run again after its finish was lost
// applies no answer twice. The confirming read is needed for its own sake as well: workflow's
// mergeability decides a CONFLICTING read of a head it holds conflicting every time it sees one,
// so a conflict recorded while the issue stood in a phase that did not need the merge is merged
// forward once the issue reaches one that does, with no change in GitHub's answer to key off.
//
// What a confirming read costs is one fact and one round settlement each time: each climb of the
// merge-state ladder makes at most mergeStateLadderReads reads, of one pull request or of a base's
// batch, a climb that ends on `unknown` is followed by reads of its base's batch at a wait that
// doubles to mergeStateFollowWaits of the ladder's waits (followBase), and each request for a read
// starts at most one more climb, whether it arrives during a climb or a follow (mergeStateEnds,
// baseLadderNext) or after the ladder has ended
// (readMergeStates); the review-stuck notice such a settlement would write is deduplicated by the
// round's own mark (record.ReviewDecision.ToldStuck); and a settlement that finds the round
// mergeable advances the issue, which is the right answer whenever it is true.
//
// A REST read GitHub answered `blocked` and MERGEABLE takes the whole of what the round decides
// such a head on (classify.MergeOutcomeOf) - the verdict (`mergeable`, `mergeStateStatus`, the
// base), the count of open review requests and the head's rollup - from one GraphQL answer, the
// query readWholeAnswer asks before the fact is applied, as a base's batch does in its own query:
// a push to the base or a review requested between two responses cannot then be missed by one
// and seen by the other. A conflicting REST answer at the head of a confirmed conflict, or of a
// first conflicting read that stands, takes it too wherever the decision on that conflict reads
// the head's checks (conflictReadsHeadChecks): a required check with no pass waits there while a
// check of the head runs.
//
// The fact names the head GitHub answered for (`head.sha` of the same answer), which the engine
// records the verdict against only while the record still stands at it: every read that applies
// this runs outside the record's transaction, so a push can land between GitHub's answer and the
// apply. Its read time is the moment the answer it carries arrived: readAt for the REST answer,
// the GraphQL answer's own when that replaced it, so a batch answer that landed between the two
// calls is not taken for newer. It answers the fact it applied, so a reader can tell an answer it
// must read again (classify.MergeAnswerIncomplete, answerIncomplete), and decide on what was
// applied rather than on the REST answer.
// An apply that fails is returned, not logged: each caller logs it once, in its own words, with
// what it does next. The per-issue read and the merge-state reads go on, and their next read of
// the pull request applies it again; an outbox row fails its attempt and is retried.
func (w *workflowRuntime) applyMergeability(ctx context.Context, github githubrest.Client, pr record.PullRequest, pull githubPullRequest, readAt time.Time, eventID string) (intake.PullRequestMergeability, error) {
	if pull.batch == nil {
		whole := pull.mergeState() == record.MergeStateBlocked && pull.mergeability() == record.MergeabilityMergeable
		if pull.mergeability() == record.MergeabilityConflicting && pull.Head.SHA == pr.HeadSHA &&
			(pr.ConflictingHead == pr.HeadSHA || pr.ConflictRead != nil) {
			var err error
			whole, err = w.conflictReadsHeadChecks(ctx, pr)
			if err != nil {
				w.log.Warn("read where the issue stands before checking the conflicting head's rollup", "issue", pr.Issue, "error", err)
			}
		}
		if whole {
			pull, readAt = w.readWholeAnswer(ctx, pr, pull, readAt)
		}
	}
	base, mergeable, state := pull.Base.Ref, pull.mergeability(), pull.mergeState()
	fact := intake.PullRequestMergeability{Repo: pr.Repo, Number: pr.Number, Base: base, BaseSHA: pull.Base.SHA, HeadSHA: pull.Head.SHA,
		Mergeable: mergeable, MergeState: state, ReviewsRequested: pull.reviewsRequested(), ReadAt: readAt}
	if pull.batch != nil {
		fact.HeadChecks = pull.batch.checks
	}
	if mergeable == record.MergeabilityConflicting {
		if base == "" {
			base = pr.Base
		}
		rules := w.readBaseRules(ctx, github, pr, base)
		fact.Rules = &rules
	}
	_, err := intake.ApplyFact(ctx, w.pool, "github", eventID, fact, w.handlers...)
	return fact, err
}

// conflictReadsHeadChecks says whether a read that finds pr's head conflicting with its base reads
// that head's checks too, in the whole GraphQL answer (readWholeAnswer), by the rule the decision
// on the conflict reads them by (classify.ConflictReadsHeadChecks): wherever the base's rules
// decide, and held from each, and in reviewing after a technical handoff at the head; not in
// testing, reviewing otherwise, retro, merging or an acceptance no step of the task follows, where
// an active round or the merger's merge needs no extra GitHub call. It reads, in one read-only
// transaction, the issue as it stands for pr's task and that task's line
// (workflow.StandingOfPullRequest), the scope the workflow decides the conflict on (workflow's
// mergeability), and in reviewing the reviewer's row now (record.PhaseRowOf), since a
// confirmation can find a reviewer already done; an issue with no reviewer's row reads the zero
// row, which reviewed no head. A pull request whose issue the record does not hold reads nothing.
func (w *workflowRuntime) conflictReadsHeadChecks(ctx context.Context, pr record.PullRequest) (bool, error) {
	var reads bool
	err := store.TransactWith(ctx, w.pool, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(ctx context.Context, tx pgx.Tx) error {
		issue, line, ok, err := workflow.StandingOfPullRequest(ctx, w.records, tx, pr)
		if err != nil || !ok {
			return err
		}
		var reviewer *record.PhaseRow
		if issue.Phase == phase.Reviewing {
			rows, err := w.records.Phases(ctx, tx, pr.Issue)
			if err != nil {
				return err
			}
			row := record.PhaseRowOf(rows, claim.RoleReviewer)
			reviewer = &row
		}
		reads = classify.ConflictReadsHeadChecks(issue, line, reviewer, pr)
		return nil
	})
	return reads, err
}

// readWholeAnswer is pr's pull request as GitHub's GraphQL API answers the query a base's batch
// asks (queryChunk, through the same gate of the installation), in place of rest, the REST answer
// read at readAt, with the moment the new answer arrived. The verdict, open review request
// count and head rollup come from that one answer. The REST answer
// of a pull request carries no rollup, and the combined status and the check suites are two more
// reads that still leave the suites' runs to page. A query that fails, a pull request it does not
// answer, and an answer at another head are logged, and rest is answered at readAt with no count -
// its two lists dropped - and no rollup, an answer the readers read again
// (classify.MergeAnswerIncomplete), rather than with a count of its own beside no rollup.
func (w *workflowRuntime) readWholeAnswer(ctx context.Context, pr record.PullRequest, rest githubPullRequest, readAt time.Time) (githubPullRequest, time.Time) {
	unread := rest
	unread.RequestedReviewers, unread.RequestedTeams = nil, nil
	recorded, err := ghrepo.Parse("the pull request's repository", pr.Repo)
	if err != nil {
		w.log.Warn("github: could not read the head's whole answer", "repo", pr.Repo, "pullRequest", pr.Number, "error", err)
		return unread, readAt
	}
	got, err := w.queryChunk(ctx, w.repositories.serving(recorded), []int{pr.Number})
	node, answered := got.answers[pr.Number]
	switch {
	case err != nil:
		w.log.Warn("github: could not read the head's whole answer", "repo", pr.Repo, "pullRequest", pr.Number, "head", rest.Head.SHA, "error", err)
		return unread, readAt
	case !answered || node.HeadRefOid != rest.Head.SHA:
		w.log.Warn("github: GitHub's GraphQL answer names no answer of the head the REST read found; it is read again",
			"repo", pr.Repo, "pullRequest", pr.Number, "head", rest.Head.SHA, "answeredHead", node.HeadRefOid, "unanswered", got.unanswered[pr.Number])
		return unread, readAt
	}
	return node.githubPullRequest(), got.readAt
}

// answerIncomplete says whether fact, an answer a read applied, is one the readers read again
// before they leave the pull request (classify.MergeAnswerIncomplete).
func answerIncomplete(fact intake.PullRequestMergeability) bool {
	return classify.MergeAnswerIncomplete(record.PullRequest{MergeState: fact.MergeState, Mergeability: fact.Mergeable,
		ReviewsRequested: fact.ReviewsRequested, HeadChecks: fact.HeadChecks})
}

// readFailed rechecks the deadline of an approved review whose last mergeability read was null.
// It does not supply an answer about a confirmed conflict.
func (w *workflowRuntime) readFailed(ctx context.Context, pr record.PullRequest) {
	if ctx.Err() != nil || !classify.NullMergeableStanding(pr) {
		return
	}
	at := time.Now().UTC()
	eventID := fmt.Sprintf("merge-state-unread:%s:%s:%s#%d:%d", w.dispatchProject, w.bootID, pr.Repo, pr.Number, at.UnixNano())
	if _, err := intake.ApplyFact(ctx, w.pool, "github", eventID,
		intake.PullRequestMergeStateUnread{Repo: pr.Repo, Number: pr.Number, HeadSHA: pr.HeadSHA}, w.handlers...); err != nil && ctx.Err() == nil {
		w.log.Warn("github: ask the review round again after a failed merge-state read; the next failed read asks again",
			"issue", pr.Issue, "repo", pr.Repo, "pullRequest", pr.Number, "head", pr.HeadSHA, "error", err)
	}
}

// mergeabilityEventID is the event id the per-issue read and the merge-state ladder apply a
// mergeability under (applyMergeability): the Dispatch project, this boot, the pull request and
// the moment GitHub's answer was in hand, so each read is a fact of its own, a confirming one
// included.
func (w *workflowRuntime) mergeabilityEventID(pr record.PullRequest, readAt time.Time) string {
	return fmt.Sprintf("mergeability:%s:%s:%s#%d:%d", w.dispatchProject, w.bootID, pr.Repo, pr.Number, readAt.UnixNano())
}

// readPush is a push the per-issue read rebuilt from its reads of GitHub, with the event id it is
// applied under.
type readPush struct {
	eventID string
	fact    intake.Push
}

// headPushes is the pushes followHead applies, oldest first, before the synchronize that moves pr
// from its recorded head to head. When a recorded push already ends at head
// (classify.HeadPushKnown) there are none: the record knows the move. When none does, its webhook
// lost or waiting behind the GitHub consumer's backlog, they are the pushes GitHub's activity of
// the branch shows took it there (lostPushes); when that activity cannot be followed, which it
// logs, there are none either, and the pushes are left to their webhooks. A rate-limit answer, or
// ctx ending, is an error.
func (w *workflowRuntime) headPushes(ctx context.Context, github githubrest.Client, pr record.PullRequest, head string) ([]readPush, error) {
	if classify.HeadPushKnown(pr, head) {
		return nil, nil
	}
	pushes, unfollowed, err := w.lostPushes(ctx, github, pr, head)
	if err != nil || unfollowed == "" {
		return pushes, err
	}
	w.log.Warn("workflow: the read cannot rebuild from GitHub's activity the pushes that moved a pull request's head; it applies none of them, and the synchronize",
		"repo", pr.Repo, "pullRequest", pr.Number, "issue", pr.Issue, "branch", pr.Branch, "recorded", pr.HeadSHA, "head", head, "reason", unfollowed)
	return nil, nil
}

// lostPushes is the pushes that took pr's branch from the recorded head to head, oldest first, as
// their push webhooks would have carried them, less those the record holds already (its pushes and
// the moves it made): GitHub's activity of the branch (githubrest.Client.BranchActivity, its newest
// hundred entries) followed back from head to the recorded head (followActivity). Each is GitHub's
// push, force push or branch creation, with Before and After its two commits and Pusher its
// actor's login - an App's <slug>[bot], the form of the push webhook's pusher.name, by which the
// workflow tells the review App's pushes. Repo and Branch are the record's, the names the webhook's
// push carries. The workflow judges a move by the chain of its pushes, so one push from the
// recorded head to head would judge it wrong. Each push's event id names the project, the pull
// request and the push's two commits (pushReadEventID), so a later read skips it before any
// transaction, and the push webhook arriving later is the same push recorded again, which the
// record keeps as its move's push or a repeat of it and which changes no judgement
// (classify.ApplyPush).
//
// unfollowed says why the pushes cannot be rebuilt, and then there are none: the page does not
// lead back from head to the recorded head, an entry on the way is no push, or GitHub answered the
// read with an error. A rate-limit answer, or ctx ending, is an error: the read ends there.
//
// The activity's commits are compared with the record's as the store would keep them
// (storetext.Strings), as followHead compares the head.
func (w *workflowRuntime) lostPushes(ctx context.Context, github githubrest.Client, pr record.PullRequest, head string) ([]readPush, string, error) {
	read, cancel := context.WithTimeout(ctx, issueRead)
	activity, err := github.BranchActivity(read, pr.Branch)
	cancel()
	if err != nil {
		if endsRead(ctx, err) {
			return nil, "", fmt.Errorf("read the activity of %s: %w", pr.Branch, err)
		}
		return nil, fmt.Sprintf("the read of the branch's activity failed: %v", err), nil
	}
	chain, unfollowed := followActivity(storetext.Strings(activity), pr.HeadSHA, head)
	if unfollowed != "" {
		return nil, unfollowed, nil
	}
	recorded := map[[2]string]bool{}
	for _, p := range pr.Pushes {
		recorded[[2]string{p.Before, p.SHA}] = true
	}
	for _, m := range pr.Moves {
		recorded[[2]string{m.Before, m.SHA}] = true
	}
	var pushes []readPush
	for _, entry := range chain {
		if recorded[[2]string{entry.Before, entry.After}] {
			continue
		}
		pushes = append(pushes, readPush{
			eventID: w.pushReadEventID(pr, entry.Before, entry.After),
			fact:    intake.Push{Repo: pr.Repo, Branch: pr.Branch, Before: entry.Before, After: entry.After, Pusher: entry.Actor.Login},
		})
	}
	return pushes, "", nil
}

// endsRead says whether err, a read of GitHub that failed, ends the whole per-issue read: GitHub's
// rate limit, which every later read on the installation meets, or ctx ending.
func endsRead(ctx context.Context, err error) bool {
	var answer *githubrest.Answer
	return ctx.Err() != nil || (errors.As(err, &answer) && answer.RateLimited)
}

// pushActivity is the kinds of GitHub's activity of a branch that are its pushes, whose push
// webhook carries the same two commits: a push, a force push, and the push that created the branch.
var pushActivity = map[string]bool{"push": true, "force_push": true, "branch_creation": true}

// followActivity is the entries of activity, GitHub's activity of a branch newest first, that took
// the branch from from to to, oldest first: from the newest entry that left the branch at to, each
// older entry in turn, each of which left the branch at the commit the newer one replaced, until one
// replaced from. Every entry on the way must be a push (pushActivity). unfollowed says why the page
// holds no such chain: no entry left the branch at to, the entries break off, one is no push, or the
// page ends before from.
func followActivity(activity []githubrest.Activity, from, to string) ([]githubrest.Activity, string) {
	start := slices.IndexFunc(activity, func(entry githubrest.Activity) bool { return entry.After == to })
	if start < 0 {
		return nil, fmt.Sprintf("none of the %d newest entries of the branch's activity left it at %s", len(activity), to)
	}
	var chain []githubrest.Activity
	at := to
	for _, entry := range activity[start:] {
		switch {
		case entry.After != at:
			return nil, fmt.Sprintf("the branch's activity before it reached %s left it at %s", at, entry.After)
		case !pushActivity[entry.Type]:
			return nil, fmt.Sprintf("the branch's activity reached %s by a %s, not a push", at, entry.Type)
		}
		chain = append(chain, entry)
		if entry.Before == from {
			slices.Reverse(chain)
			return chain, ""
		}
		at = entry.Before
	}
	return nil, fmt.Sprintf("the %d newest entries of the branch's activity do not lead back from %s to the recorded head %s", len(activity), to, from)
}

// pushReadEventID is the event id of a push from before to after on pr's branch that a read of
// GitHub rebuilt (readEventID): it names the two commits and nothing of the read that rebuilt
// them, so the same push rebuilt by a later read is one fact.
func (w *workflowRuntime) pushReadEventID(pr record.PullRequest, before, after string) string {
	return readEventID("push-read", w.dispatchProject, pr.Repo, pr.Number, before+"..."+after)
}

// heardSpelling is repo, the GitHub spelling a record keeps (record.Issue.GitHubRepo), as GitHub
// intake hears it, the spelling a webhook's fact names it by and a pull request is recorded and
// looked up under: as the held heard set names it (heard, heardRepositories), and repo itself, the
// record's own GitHub spelling, where the set does not name it yet.
func (w *workflowRuntime) heardSpelling(repo string) string {
	if held := w.heard.Load(); held != nil {
		for _, heard := range *held {
			if strings.EqualFold(heard.String(), repo) {
				return heard.String()
			}
		}
	}
	return repo
}

// openPullRequestOn is the open pull request of repo on branch, and whether there is one, as
// githubrest.Client.OpenPullRequestOn reads it: a listed pull request counts only when its head is
// the issue's branch in the pull request's own base repository.
//
// The repository GitHub serves the recorded one under is what this reads, addresses and filters
// on (repositories.serving): after a transfer the record keeps the old name, and the head filter
// names an owner, so a listing made under the recorded name would ask the wrong installation for
// heads of an owner that holds none and find no pull request at all — which the caller reports as
// a pull request that has gone missing.
func (w *workflowRuntime) openPullRequestOn(ctx context.Context, repo, branch string) (githubrest.PullRequest, bool, error) {
	recorded, err := ghrepo.Parse("the issue's repository", repo)
	if err != nil {
		return githubrest.PullRequest{}, false, err
	}
	repository := w.repositories.serving(recorded)
	github, err := implementClient(ctx, w.tokens, w.githubAPI, repository)
	if err != nil {
		return githubrest.PullRequest{}, false, fmt.Errorf("mint the implement App token for %s: %w", repository.Owner(), err)
	}
	return github.OpenPullRequestOn(ctx, repository.Owner(), branch)
}
