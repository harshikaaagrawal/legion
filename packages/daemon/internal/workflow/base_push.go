package workflow

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/legion/daemon/internal/classify"
	"github.com/sjawhar/legion/daemon/internal/intake"
	"github.com/sjawhar/legion/daemon/internal/store"
)

// basePush records that a pull request's base branch moved (intake.BasePush): the push Envoy
// publishes for a branch that is no issue's, which is the shape of a branch pull requests sit on.
// GitHub recomputes whether each head on that base still merges into it, and sends no event for the
// pull request itself while it does, so a head the record holds as clean can already be behind or
// dirty with nothing in the record saying so. Recording the commit the push left the base at says
// which base the recorded mergeability and merge state were read against, so the next read of the
// pull request is known to be needed rather than waited for; it decides nothing else, and the phase
// of every issue is left exactly where it is. The pull request's own facts - a head, a
// settlement, a review - are what move an issue, and a base that moved is none of them. So the
// write below is one of the two in this package that write a pull request row through the store
// rather than through the helper that marks the issue moved (putPullRequest): the one field it
// writes is no news of the pull request (pullRequestNews), the record of when the issue last
// moved is left where it stands, and the walk holds each row already, which a read apiece would
// only repeat. It writes that field alone (record.Store.SetPullRequestBaseMoved), on the row of the
// pull request's own branch, so the pull request of another task of the issue, on another base, is
// left as it was: the walk's records come from a list read, which loads none of what each pull
// request remembers of its settled heads, and a write of the whole record would delete that
// memory, which PutPullRequest refuses.
//
// One fact serves every pull request on the base, so the fact lock is taken once per (repo, base)
// push however many pull requests sit on it, rather than once per pull request. The first read is
// one indexed lookup of the open pull requests recorded on that base
// (record.Store.OpenPullRequestsOnBase), so a push to a branch Legion records no pull request on -
// every push of the other automation a heard repository carries - ends the transaction there,
// having written nothing. A pull request whose recorded base is still the empty one no read has
// filled matches no push: the daemon's next read of that pull request - at a handoff, at its
// start, or for a round waiting on the merge state - fills the base, and from then on its base's
// pushes find it.
//
// The same walk records the move and asks for a read of each active issue's open pull request.
// Only the walk still has the previous base commit that distinguishes a new push from a
// redelivery. It collects all the reads and queues them after the transaction commits so the
// daemon reads the pull requests in GraphQL batches instead of one REST call per pull request.
func (e *Engine) basePush(ctx context.Context, tx pgx.Tx, fact intake.BasePush) (intake.Result, error) {
	open, err := e.store.OpenPullRequestsOnBase(ctx, tx, fact.Repo, fact.Branch)
	if err != nil {
		return intake.Result{}, err
	}
	var owed []BaseRead
	for _, pr := range open {
		if pr.BaseMoved == fact.After {
			// The same push redelivered, or a push that returned the base to the commit the
			// pending read is already of: the record says what it would say, and the read it
			// calls for was asked for by the delivery that recorded it.
			continue
		}
		// A GitHub fact applies to an issue only when it names the issue's repository
		// (ownPullRequest), which a record written in a clone's spelling can differ from.
		own, err := e.ownPullRequest(ctx, tx, &pr, fact.Repo)
		if err != nil {
			return intake.Result{}, err
		}
		if own == nil {
			continue
		}
		if err := e.store.SetPullRequestBaseMoved(ctx, tx, own.Issue, own.Branch, fact.After); err != nil {
			return intake.Result{}, err
		}
		// A base that moved is what takes a head from clean to behind, which holds an approved
		// issue in reviewing, or to conflicting, which needs a merge forward once the issue's
		// review is over (dispatch://INFRA-4374 R0) and leaves a record in testing or reviewing
		// reading a state GitHub no longer answers (R4). So every pull request this push moved is
		// read for an active issue with an open pull request. An issue in merging is read once
		// rather than by a ladder (classify.MergeStateReadOnce).
		// Apply does not schedule a second read: the write
		// above has just overwritten what tells a redelivery from a first delivery: a second walk
		// after the handler would find every pull request on the base recorded at this push's
		// commit and ask for all of their reads again, however many times the push was delivered.
		if e.cfg.ReadBaseMergeStates == nil {
			continue
		}
		read, issue, err := e.mergeStateOwed(ctx, tx, own, causeMove)
		if err != nil {
			return intake.Result{}, err
		}
		if read {
			owed = append(owed, BaseRead{Issue: own.Issue, Once: classify.MergeStateReadOnce(*issue)})
		}
	}
	if len(owed) > 0 {
		repo, base := fact.Repo, fact.Branch
		store.OnCommit(ctx, func() { e.cfg.ReadBaseMergeStates(repo, base, owed) })
	}
	return intake.Result{}, nil
}

// BaseRead identifies a pull request by issue for a read of its merge state in its base's batch
// (Config.ReadBaseMergeStates). Once asks for a single read rather than a ladder of reads
// (classify.MergeStateReadOnce). GitHub answers unknown for a head in the merge queue, and that
// answer needs no follow-up when Once is set.
type BaseRead struct {
	Issue string
	Once  bool
}
