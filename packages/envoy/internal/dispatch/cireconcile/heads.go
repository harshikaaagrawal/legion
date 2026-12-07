package cireconcile

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/cistore"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
)

// maxPages bounds one listing's pages, so a read can never go on for ever: an answer GitHub keeps
// reporting full past this many pages is read as a failed listing. A hundred pages is ten thousand
// objects of one listing, far past any head's check runs.
const maxPages = 100

// Writer is the CI record store a read writes through: the listener's bucket bound by
// cistore.OpenWriter, which creates nothing. It is an interface rather than the writer itself so
// that a caller may put its own writer in the read's way, as every other collaborator of a
// Reconciler is its caller's to choose; *cistore.Writer satisfies it. Its three record calls
// answer whether what they wrote changed the head's record, which is how a pass knows a record to
// count, and RecordRuns writes every check run of one head in one compare-and-swap (recordRuns).
// CarriesHead is what the pass asks before it reads a head and after, and ReadMarks what it asks
// as it begins, to tell the listener it runs beside (Pass). VerifyRequests,
// MarkVerified and DoneVerifying are the verify loop's answer to a listener holding a settlement
// until a GitHub read, and ReadRequests and DoneReading its answer to a listener holding a head on
// a run whose end may be lost or a workflow run waiting for approval (Reconciler.Verify).
type Writer interface {
	RecordRuns(context.Context, []contracts.CIObservation) (bool, error)
	RecordSuite(context.Context, contracts.CIObservation) (bool, error)
	RecordStatus(context.Context, contracts.StatusObservation) (bool, error)
	CarriesHead(owner, repo, number, sha string) (cistore.Carriage, error)
	ReadMarks(ctx context.Context, now, since time.Time, cursor cistore.MarksCursor) (cistore.Marks, error)
	VerifyRequests(context.Context) ([]contracts.CIVerifyRequest, error)
	MarkVerified(context.Context, contracts.CIHead, uint64, int64) (bool, error)
	DoneVerifying(context.Context, contracts.CIHead, uint64) error
	ReadRequests(context.Context) ([]contracts.CIReadRequest, error)
	DoneReading(context.Context, contracts.CIHead, uint64) error
}

// object is one GitHub check run, check suite or commit status as its listing answers it, the
// shape contracts.GithubCIObservation or contracts.GithubStatusObservation maps.
type object = map[string]any

// pullHead is one pull request's head, as a read takes it: the installation token and the shared
// scope its reads are budgeted under, the owner and name GitHub itself gives the repository, and
// the pull request's number and head commit. statuses says the read takes the head's commit
// statuses, which it does where the token holds Commit statuses.
type pullHead struct {
	token    string
	scope    string
	owner    string
	repo     string
	number   string
	sha      string
	statuses bool
}

// key is what the verify loop remembers a head's failures under. It is the head's own identity,
// the same four parts cistore keys its record by.
func (h pullHead) key() string {
	return h.owner + "/" + h.repo + "#" + h.number + "@" + h.sha
}

// repository is the `owner/name` GitHub itself spells this head's repository, which every line
// a read writes about the head names it by.
func (h pullHead) repository() string {
	return h.owner + "/" + h.repo
}

// errTooManyPages ends a listing GitHub keeps reporting full (maxPages).
var errTooManyPages = fmt.Errorf("the listing did not end within %d pages", maxPages)

// readList reads one listing of a head whole: page 1, and while the last page read came back full,
// the page after it. It stops at the first page that is not full. Every read is unconditional: a
// head is read when an event or a listener says its record may be behind GitHub, which is the one
// thing an ETag kept from an earlier read could not say. It counts each request among the REST
// reads of c, which the pace is left between.
func readList(ctx context.Context, r *Reconciler, c *counts, read func(ctx context.Context, page int) (githubapp.ObjectPage, error)) ([]object, error) {
	var items []object
	for number := 1; number <= maxPages; number++ {
		r.pace(ctx, c)
		c.restRequests++
		answer, err := read(ctx, number)
		if err != nil {
			return nil, err
		}
		items = append(items, answer.Objects...)
		if !answer.Full {
			return items, nil
		}
	}
	return nil, errTooManyPages
}

// headAnswer is what GitHub answered for one head read whole: its check runs and check suites,
// and its commit statuses where the read took them and GitHub answered them.
type headAnswer struct {
	runs, suites, statuses []object
}

// readWhole reads head from GitHub whole -- every page of its check runs and its check suites,
// and of its commit statuses where its token holds Commit statuses -- and answers what GitHub
// said. A failure of the check listings is the read's; a status listing GitHub refuses costs the
// head its statuses alone, named at WARN (statusesUnread), since a commit status takes no part in
// whether a head is ready to settle. A rate limit or the caller's end is answered as the failure
// it is, for the caller to read (stopAt, ctx.Err).
func (r *Reconciler) readWhole(ctx context.Context, head pullHead, c *counts) (headAnswer, error) {
	var answer headAnswer
	var err error
	answer.runs, err = readList(ctx, r, c, func(ctx context.Context, page int) (githubapp.ObjectPage, error) {
		return r.GitHub.CommitCheckRuns(ctx, head.token, head.owner, head.repo, head.sha, page, "")
	})
	if err != nil {
		return headAnswer{}, err
	}
	answer.suites, err = readList(ctx, r, c, func(ctx context.Context, page int) (githubapp.ObjectPage, error) {
		return r.GitHub.CommitCheckSuites(ctx, head.token, head.owner, head.repo, head.sha, page, "")
	})
	if err != nil {
		return headAnswer{}, err
	}
	if !head.statuses {
		return answer, nil
	}
	answer.statuses, err = readList(ctx, r, c, func(ctx context.Context, page int) (githubapp.ObjectPage, error) {
		return r.GitHub.CommitStatuses(ctx, head.token, head.owner, head.repo, head.sha, page, "")
	})
	if err != nil {
		if r.stopAt(err, head.scope) != nil || ctx.Err() != nil {
			return headAnswer{}, err
		}
		r.statusesUnread(ctx, head, err)
		answer.statuses = nil
	}
	return answer, nil
}

// statusesUnread names at WARN a head whose commit statuses a read took none of, with cause, the
// error of the REST read of the listing. packages/envoy/cmd/dispatch/README.md ("CI reconcile")
// gives operators the line with these four fields; slog writes cause as its Error() text. It
// notes the failed read on the attempt ctx carries (githubreads): the statuses of a head whose
// token holds Commit statuses are part of the read the deployment configured, and the read gave
// them up.
func (r *Reconciler) statusesUnread(ctx context.Context, head pullHead, cause error) {
	r.Logger.Warn("ci reconcile read no commit status of a head",
		"repository", head.repository(), "pr", head.number, "sha", head.sha, "error", cause)
	githubreads.NoteFailuref(ctx, "ci reconcile read no commit status of %s#%s at %s: %w", head.repository(), head.number, head.sha, cause)
}

// record writes every observation the rules say to record from what GitHub answered for a head,
// under the pull request's number and the owner and name GitHub itself gave. changedRecord
// answers whether any of those writes changed this head's record, which is the one record of the
// head (cistore.Key) and so is what a pass counts once; a read of what the listener already holds
// changes none. ok is false when a write failed and a later read might make it land, which is
// every failure but a refusal (refused).
//
// A head whose runs did not land is written nothing more: a completed suite or a status written
// after it would re-arm a record that lacks the runs GitHub holds, and the listener would settle
// the head on what the record held before.
func (r *Reconciler) record(ctx context.Context, writer Writer, head pullHead, answer headAnswer) (changedRecord, ok bool) {
	changedRuns, runsOK := r.recordRuns(ctx, writer, head, answer.runs)
	if !runsOK {
		return changedRuns, false
	}
	changedSuites, suitesOK := r.recordSuites(ctx, writer, head, answer.suites)
	changedStatuses, statusesOK := r.recordStatuses(ctx, writer, head, answer.statuses)
	return changedRuns || changedSuites || changedStatuses, suitesOK && statusesOK
}

// recordStatuses writes each commit status GitHub answered whose state the record keeps. A pending
// status maps to no observation (contracts.GithubStatusObservation) and is not recorded, so a
// context that stays pending holds no head back. A status named legion-verdict is an
// ordinary status, not a verdict check run. The store reports refused statuses as no
// change and no error, so a write error here is one a later read can retry.
func (r *Reconciler) recordStatuses(ctx context.Context, writer Writer, head pullHead, items []object) (changedRecord, ok bool) {
	ok = true
	for _, raw := range items {
		observation, mapped := contracts.GithubStatusObservation(raw, head.owner, head.repo, head.number, head.sha)
		if !mapped {
			continue
		}
		changed, err := writer.RecordStatus(ctx, observation)
		if err != nil {
			ok = false
			r.Logger.Warn("ci reconcile did not record a commit status",
				"context", observation.Context, "repository", head.repository(),
				"pr", head.number, "sha", head.sha, "error", err)
			continue
		}
		changedRecord = changedRecord || changed
	}
	return changedRecord, ok
}

// recordRuns writes every check run GitHub answered, finished or not, in one write of the head's
// record (cistore.Writer.RecordRuns).
//
// A run GitHub has not finished is recorded, as the webhook that announced it would have recorded
// it. A read that wrote only a head's finished runs, after the listener had missed the webhooks of
// the others, would leave a record of finished checks alone, and the listener would settle a head
// whose CI GitHub is still running: a settlement that claims the head done. The record's own
// ordering keeps such a write from taking a head back from what it holds: a queued or running run
// never replaces the same run finished, nor a newer run of its name (cistore's applyCheckRun), so a
// read re-arms a settled head only for a run GitHub holds unfinished as the newest of its name.
//
// The runs are one write, so they land together or not at all: a write that fails never leaves
// the record holding some of the head's runs without the rest -- a passed run without the failed
// one beside it, or the finished runs without the unfinished ones -- which the listener would
// settle as a head greener, or further along, than GitHub holds it. A write past the record's
// bound is refused whole, and cistore writes the record marked Overflowed, so the head never
// settles (refused).
func (r *Reconciler) recordRuns(ctx context.Context, writer Writer, head pullHead, items []object) (changedRecord, ok bool) {
	runs := make([]contracts.CIObservation, 0, len(items))
	for _, raw := range items {
		observation, mapped := contracts.GithubCIObservation("check_run", raw, head.owner, head.repo, head.number)
		if !mapped || !r.recordVerdict(observation, head) {
			continue
		}
		runs = append(runs, observation)
	}
	if len(runs) == 0 {
		return false, true
	}
	changed, err := writer.RecordRuns(ctx, runs)
	if err != nil {
		r.Logger.Warn("ci reconcile did not record the check runs of a head",
			"runs", len(runs), "repository", head.repository(),
			"pr", head.number, "sha", head.sha, "error", err)
		return false, refused(err)
	}
	return changed, true
}

// recordSuites writes completed suites whose App can hold a head. An unfinished suite already
// holds the head (suiteHolds). Suites of other Apps add no CI result, and recording one on
// completion would re-arm a settled head. Check runs themselves still come from every App.
func (r *Reconciler) recordSuites(ctx context.Context, writer Writer, head pullHead, items []object) (changedRecord, ok bool) {
	ok = true
	for _, raw := range items {
		observation, mapped := contracts.GithubCIObservation("check_suite", raw, head.owner, head.repo, head.number)
		if !mapped || observation.Status != "completed" ||
			!contracts.GithubSuiteCanHold(observation.AppID) || contracts.VerdictAppsOwnSuite(observation, r.VerdictAppID) {
			continue
		}
		changed, err := writer.RecordSuite(ctx, observation)
		if err != nil {
			if !refused(err) {
				ok = false
			}
			r.Logger.Warn("ci reconcile did not record a check suite",
				"suite", observation.SuiteID, "repository", head.repository(),
				"pr", head.number, "sha", head.sha, "error", err)
			continue
		}
		changedRecord = changedRecord || changed
	}
	return changedRecord, ok
}

// recordVerdict applies the App rule to check runs, not commit statuses.
// Warn when a verdict run is untrusted or the App is unset.
// The daemon's own legion-verdict run is expected output, so log its exclusion at DEBUG.
func (r *Reconciler) recordVerdict(observation contracts.CIObservation, head pullHead) bool {
	switch contracts.ReviewerVerdictDecision(observation.CheckName, observation.AppID, r.VerdictAppID) {
	case contracts.VerdictNoVerdictApp:
		r.Logger.Warn("ci reconcile dropped a verdict check: DISPATCH_VERDICT_APP_ID is not set",
			"check", observation.CheckName, "app_id", observation.AppID,
			"repository", head.repository(), "pr", head.number)
		return false
	case contracts.VerdictUntrusted:
		r.Logger.Warn("ci reconcile ignored a verdict check another App created",
			"check", observation.CheckName, "app_id", observation.AppID,
			"expected_app_id", r.VerdictAppID, "repository", head.repository(), "pr", head.number)
		return false
	case contracts.VerdictAppsOwnRun:
		r.Logger.Debug("ci: left out the verdict App's own legion-verdict run",
			"check_run", observation.CheckRunID, "app_id", observation.AppID,
			"repository", head.repository(), "pr", head.number, "sha", head.sha)
		return false
	}
	return true
}

// refused reports whether a failed write is one every later read would meet again: cistore refuses
// a write of a head's check runs, or of a check suite, that would take the record or its settlement
// past its bound with bus.ErrTooLarge and writes the record marked Overflowed, so the head never
// settles on the checks it could not hold and the listener's own writes leave it exactly there. A
// commit status never meets this: cistore answers a status its bounds refuse with no change and
// no error, and records nothing of it.
func refused(err error) bool {
	return errors.Is(err, bus.ErrTooLarge)
}
