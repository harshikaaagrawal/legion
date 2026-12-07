package cireconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/githubrate"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/duty"
	"github.com/sjawhar/envoy/internal/dispatch/githubapp"
	"github.com/sjawhar/envoy/internal/dispatch/githubreads"
)

const (
	// VerifyInterval is how often the verify loop lists the CI store's verify requests: a head a
	// listener holds with ENVOY_CI_VERIFY on waits about this long, and the head's GitHub read,
	// before its settlement is published.
	VerifyInterval = 5 * time.Second

	// ReadRequestInterval is how often at most the verify loop lists the listener's read requests
	// (cistore.Writer.ReadRequests). A listing makes a watch of the read keys of its own, and the
	// server serves a new watch by walking the CI stream from its oldest read message, which an
	// answered request leaves as a delete marker for the bucket's seven days; the verify requests
	// are listed from one watch kept for the process's life (cistore.VerifyWatch) for that reason.
	// A read request is written only after ten minutes with no event and holds no settlement, so a
	// listing a minute costs one walk a minute in each process, and a head waits at most a minute
	// more for its read.
	ReadRequestInterval = time.Minute

	// VerifyLease names the lease a verify pass answers its requests under, apart from Lease, so a
	// reconcile pass that takes minutes never holds a verify back. Two processes answering one
	// request would both be safe -- every write is a compare-and-swap of what GitHub holds, and an
	// answer only raises VerifiedRev -- but each would read the head from GitHub. A pass that lists
	// no request takes no lease at all (Verify).
	VerifyLease = "ci-verify"

	// verifyRetry is how long the verify loop leaves a head after the first failed answer of an
	// episode before it reads the head again: a repository whose token or read fails fails again
	// at once, and every five seconds would spend the App's budget on it. A minute rides out a
	// GitHub error or a NATS reconnect at the cost of one more read.
	verifyRetry = time.Minute

	// verifyRetryMax is the longest the verify loop leaves a head it fails to read: the wait after
	// each failed answer of one episode doubles from verifyRetry up to it (verifyRetryAfter), and a
	// request of the episode written again does not cut it short, so a GitHub or NATS outage costs
	// a waiting head reads at 1, 3, 7 and 15 minutes after the first and every 8 minutes from then,
	// and the head is read at most 8 minutes after the outage ends, or at once in the listener's
	// next episode. The loop never gives an episode up for such a failure: the listener holds its
	// claim and its one request until an answer, a change of the head's record, or the head's last
	// observation turning the bucket's TTL old ends the episode.
	verifyRetryMax = 8 * time.Minute

	// verifyForget is how long the verify loop remembers a head it failed on after its last
	// failure: an hour, past the ten minutes a listener of an earlier release asked for one
	// episode, writing its request again every two minutes, so a request of an episode the loop
	// gave up (permanentVerifyFailure) that such a listener writes again is deleted unread rather
	// than read anew. A listener of this release writes no request again, and gives the episode up
	// once the request is gone.
	verifyForget = time.Hour
)

// verifyFailure is what the verify loop remembers of a head it could not answer: the settlement
// episode and the request revision it failed at, how many answers of that episode failed in a row,
// when it reads the head again, whether it gave the episode up, and when it last failed. A read
// request has no episode, and is remembered as episode zero in a map of its own (readFailed).
type verifyFailure struct {
	episode  uint64
	revision uint64
	failures int
	retryAt  time.Time
	gaveUp   bool
	at       time.Time
}

// errWriteNotLanded is the failure of a verify read whose write of what GitHub answered did not
// land: record logs the write's own error.
var errWriteNotLanded = errors.New("the CI store did not take a write of what GitHub answered")

// Verify is one pass of the verify loop (duty.WokenLoop.Pass), and answers when the next is due.
// It lists the verify requests the CI store holds, each at the revision it holds it (V0), and the
// read requests, with no lease: a pass that lists none takes no lease connection, logs nothing and
// is done, which is what nearly every pass is. A pass that lists some answers them under
// VerifyLease (VerifyLeases; a Reconciler with none, a test's, answers them with no lease), the
// verify requests first, since a listener holds a settlement on each.
//
// A verify request: the answer reads the head from GitHub whole -- every page of its check runs
// and its check suites, and of its commit statuses where the token holds Commit statuses,
// unconditionally (readWhole) -- writes what it read by the record's own rules (record), and then
// writes V0 as the record's VerifiedRev (cistore.Writer.MarkVerified). V0 is read before the GitHub
// read and is never read again after it, whatever the request's key holds by then, so an answer
// reaches only requests written before the read began. A read that fails, a listing that does not
// end within maxPages, and a write that does not land leave VerifiedRev as it was: only a complete
// answer counts, an empty one included. A status listing GitHub refuses costs the answer the
// head's statuses alone. A head GitHub still runs a check suite of with runs in it is written but
// not answered (runningSuite). An answered request is deleted only where the key still holds it
// at V0 (cistore.Writer.DoneVerifying), so a newer request written meanwhile stays for the next
// pass.
//
// A read request (cistore's read requests): the listener holds the head on a run or a suite that
// has not finished, quiet long enough that the webhook of its end may be lost. Where Dispatch's own
// row of the pull request says it closed, merged or moved on to another head commit, nothing waits
// on the head, and the request is deleted with no GitHub read (openHead). Otherwise the answer
// reads the head whole and writes what it read, as a verify answer does, and deletes the request
// where the key still holds it at the revision listed (cistore.Writer.DoneReading). A run GitHub
// has finished then reaches the record and the head settles; one GitHub still runs leaves the
// record as it was, and the listener asks again later.
//
// A limit in force on the App's budget ends the pass with the requests it has not reached left in
// place; a limit on one installation's budget costs that installation's heads alone. A head the
// loop cannot answer is read again after verifyRetryAfter, a wait that doubles at each failed
// answer up to verifyRetryMax; a new settlement episode of the head is read at once. The loop gives
// a request up only for a failure no later read mends (permanentVerifyFailure), at once: it logs one
// ERROR naming the head and why, deletes the request at the revision it read, and deletes every
// later request of that episode, or every later read request of the head within verifyForget, unread.
//
// Verify touches nothing a reconcile pass takes up: it reads GitHub with the Reconciler's
// collaborators alone, so it runs beside a pass. Only its own record of failed requests is kept
// between its passes, and one Verify runs at a time.
func (r *Reconciler) Verify(ctx context.Context) time.Time {
	next := time.Now().Add(VerifyInterval)
	writer, err := r.Open()
	if err != nil {
		// NATS is not connected, or the listener has not made the bucket: no request can be
		// read, and the next pass binds the writer again.
		return next
	}
	requests, err := writer.VerifyRequests(ctx)
	if err != nil {
		r.Logger.Warn("ci verify did not list the verify requests", "error", err)
		return next
	}
	// The read requests, at most once each ReadRequestInterval (readsListedAt).
	var reads []contracts.CIReadRequest
	if now := r.clock(); r.readsListedAt.IsZero() || now.Sub(r.readsListedAt) >= ReadRequestInterval {
		r.readsListedAt = now
		reads, err = writer.ReadRequests(ctx)
		if err != nil {
			// The verify requests are answered all the same: a listener holds a settlement on each.
			r.Logger.Warn("ci verify did not list the read requests", "error", err)
			reads = nil
		}
	}
	r.forgetVerifyFailures()
	if len(requests) == 0 && len(reads) == 0 {
		return next
	}
	answer := func(ctx context.Context) { r.answer(ctx, writer, requests, reads) }
	if r.VerifyLeases == nil {
		answer(ctx)
		return next
	}
	duty.Exclusive(ctx, nil, r.VerifyLeases, VerifyLease, time.Time{}, 0, answer)
	return next
}

// forgetVerifyFailures drops every failed head whose last failure is verifyForget old.
func (r *Reconciler) forgetVerifyFailures() {
	cutoff := r.clock().Add(-verifyForget)
	for _, failures := range []map[string]verifyFailure{r.verifyFailed, r.readFailed} {
		for key, failed := range failures {
			if failed.at.Before(cutoff) {
				delete(failures, key)
			}
		}
	}
}

// answer answers the verify requests and then the read requests in turn (verify, read), until the
// pass's end or a limit on the App's budget.
func (r *Reconciler) answer(ctx context.Context, writer Writer, requests []contracts.CIVerifyRequest, reads []contracts.CIReadRequest) {
	goOn := func() bool {
		return ctx.Err() == nil && r.limited(ctx, githubapp.AppScope) == nil
	}
	for _, request := range requests {
		if !goOn() || !r.verify(ctx, writer, request) {
			return
		}
	}
	for _, request := range reads {
		if !goOn() || !r.read(ctx, writer, request) {
			return
		}
	}
}

// verifyHeadKey is the key the loop remembers head's failures under (pullHead.key).
func verifyHeadKey(head contracts.CIHead) string {
	return pullHead{owner: head.Owner, repo: head.Repo, number: head.Number, sha: head.SHA}.key()
}

// readRequested reads the head a request names from GitHub whole (readWhole) and records what it
// read (record), and answers what GitHub answered. A read that did not complete answers what
// failed and its error, for the caller to back off or give up on (verifyFailure). stopped says a
// rate limit or the pass's own end stopped the read, which is no failure of the head's, and goOn
// then whether the pass goes on to the next request: a limit on one installation's budget costs
// that installation's heads alone, and a limit on the App's ends the pass.
func (r *Reconciler) readRequested(ctx context.Context, writer Writer, head contracts.CIHead, c *counts) (answer headAnswer, what string, err error, stopped, goOn bool) {
	token, statuses, err := r.GitHub.RepositoryTokenWithStatuses(ctx, head.Owner, head.Repo)
	if at := r.stopAt(err, githubapp.AppScope); at != nil {
		return headAnswer{}, "", nil, true, at.scope != githubapp.AppScope
	}
	if err != nil {
		return headAnswer{}, "no token for the repository", err, false, true
	}
	scope := r.GitHub.TokenScope(token)
	if at := r.limited(ctx, scopes(scope)...); at != nil {
		return headAnswer{}, "", nil, true, at.scope != githubapp.AppScope
	}
	pull := pullHead{token: token, scope: scope, owner: head.Owner, repo: head.Repo, number: head.Number, sha: head.SHA, statuses: statuses}
	// The count is the caller's own: the pass's pace and its line are no part of it, and an
	// unpaced count leaves no gap between requests (pace).
	answer, err = r.readWhole(ctx, pull, c)
	if err != nil {
		if at := r.stopAt(err, scope); at != nil {
			return headAnswer{}, "", nil, true, at.scope != githubapp.AppScope
		}
		if ctx.Err() != nil {
			return headAnswer{}, "", nil, true, false
		}
		return headAnswer{}, "GitHub's answer for the head was not read whole", err, false, true
	}
	// The answer of a verify request is two writes in this order, never one: what GitHub answered
	// (record, the runs in one compare-and-swap), and then V0 as the record's verified_rev
	// (MarkVerified), written only once the first landed whole. Two ordered writes are as safe as
	// one: the listener judges readiness on the merged record, the observations of a complete read
	// are durable before the stamp, any write between or after only adds observations (which
	// re-arm the record and take the claim's snapshot away when they change it), and a new
	// settlement episode writes a new request, which V0 is below. One compare-and-swap conditioned
	// on the record's revision before the GitHub read would lose to every write of a waiting head,
	// its own claim's refresh included, and a busy head could wait for ever.
	if _, ok := r.record(ctx, writer, pull, answer); !ok {
		return headAnswer{}, "a write of what GitHub answered did not land", errWriteNotLanded, false, true
	}
	return answer, "", nil, false, true
}

// failure records one failed answer of a request at now in failures, keyed by key, and answers it
// with whether the request is given up (permanentVerifyFailure) and how long the next read waits.
func failure(failures *map[string]verifyFailure, key string, failed verifyFailure, episode, revision uint64, now time.Time, err error) (verifyFailure, time.Duration) {
	failed.episode, failed.revision, failed.at = episode, revision, now
	failed.failures++
	var retry time.Duration
	if permanentVerifyFailure(err) {
		failed.gaveUp = true
	} else {
		retry = verifyRetryAfter(failed.failures)
		failed.retryAt = now.Add(retry)
	}
	remember(failures, key, failed)
	return failed, retry
}

// verify answers one verify request (Verify), and reports whether the pass goes on to the next:
// false when a limit on the App's budget stopped it, or the pass ended.
func (r *Reconciler) verify(ctx context.Context, writer Writer, request contracts.CIVerifyRequest) bool {
	head, key := request.Head, verifyHeadKey(request.Head)
	now := r.clock()
	failed, held := r.verifyFailed[key]
	if held && failed.episode != request.Episode {
		// A new settlement episode of the head is asked afresh, whatever the last one met.
		held, failed = false, verifyFailure{}
	}
	if held && failed.gaveUp {
		r.doneVerifying(ctx, writer, request)
		return true
	}
	if held && now.Before(failed.retryAt) && (failed.failures > 0 || failed.revision == request.Revision) {
		// A failed head waits out its backoff, whichever request of the episode asks; a head whose
		// answer was held (runningSuite) is read at once when its request is written again.
		return true
	}
	fields := []any{"repository", head.Owner + "/" + head.Repo, "pr", head.Number, "sha", head.SHA, "request", request.Revision}
	fail := func(what string, err error) {
		failed, retry := failure(&r.verifyFailed, key, failed, request.Episode, request.Revision, now, err)
		if failed.gaveUp {
			r.Logger.Error("ci verify gave up an episode: no later read of the head mends its failure",
				append(fields, "reason", what, "failures", failed.failures, "error", err)...)
			r.doneVerifying(ctx, writer, request)
			return
		}
		r.Logger.Warn("ci verify did not answer a verify request: "+what,
			append(fields, "failures", failed.failures, "retry_in", retry.String(), "error", err)...)
	}
	var c counts
	answer, what, err, stopped, goOn := r.readRequested(ctx, writer, head, &c)
	if stopped {
		return goOn
	}
	if err != nil {
		fail(what, err)
		return true
	}
	if suite := runningSuite(answer.suites); suite != "" {
		// GitHub is still filling the head: a suite with runs in it has not completed, as an
		// Actions workflow between one job's end and its dependants' runs, which GitHub creates a
		// moment later. The runs read are written, and no answer is, so the head is not announced
		// on runs GitHub is about to add to. This is no failure of the read; the head is read
		// again after verifyRetry, or at once when its request is written again.
		failed.episode, failed.revision, failed.at = request.Episode, request.Revision, now
		failed.failures = 0
		failed.retryAt = now.Add(verifyRetry)
		remember(&r.verifyFailed, key, failed)
		r.Logger.Info("ci verify held its answer: GitHub still runs a check suite of the head", append(fields, "suite", suite)...)
		return true
	}
	if _, err := writer.MarkVerified(ctx, head, request.Revision, request.Stream); err != nil {
		fail("the answer was not written", err)
		return true
	}
	delete(r.verifyFailed, key)
	r.doneVerifying(ctx, writer, request)
	return true
}

// read answers one read request (Verify), and reports whether the pass goes on to the next: false
// when a limit on the App's budget stopped it, or the pass ended.
//
// Its calls to GitHub count under the CI reconcile's caller kind (githubreads.CIReconcile), the
// kind the pass's own calls count under: a read request stands in for the read of a held head the
// open pull request listing made, so the rate reading's ci_reconcile count is what both cost. The
// verify loop's answers to verify requests are left untagged and count as githubrate.Other, as
// they did before read requests.
func (r *Reconciler) read(ctx context.Context, writer Writer, request contracts.CIReadRequest) bool {
	ctx = githubrate.WithCaller(ctx, string(githubreads.CIReconcile))
	head, key := request.Head, verifyHeadKey(request.Head)
	now := r.clock()
	failed, held := r.readFailed[key]
	if held && failed.gaveUp {
		r.doneReading(ctx, writer, request)
		return true
	}
	if held && now.Before(failed.retryAt) {
		return true
	}
	fields := []any{"repository", head.Owner + "/" + head.Repo, "pr", head.Number, "sha", head.SHA, "request", request.Revision}
	open, err := r.openHead(ctx, request)
	if err != nil {
		r.Logger.Warn("ci verify did not read whether a held head is still open; it reads the head at its next pass", append(fields, "error", err)...)
		return true
	}
	if !open {
		// The pull request closed or merged, or moved on to a head the row learned after the
		// listener asked: no settlement of this head is waited on, and a read would buy nothing.
		r.doneReading(ctx, writer, request)
		return true
	}
	var c counts
	_, what, err, stopped, goOn := r.readRequested(ctx, writer, head, &c)
	r.readRequestCalls.Add(int64(c.restRequests))
	if stopped {
		return goOn
	}
	if err != nil {
		failed, retry := failure(&r.readFailed, key, failed, 0, request.Revision, now, err)
		if failed.gaveUp {
			r.Logger.Error("ci verify gave up a read request: no later read of the head mends its failure",
				append(fields, "reason", what, "failures", failed.failures, "error", err)...)
			r.doneReading(ctx, writer, request)
			return true
		}
		r.Logger.Warn("ci verify did not answer a read request: "+what,
			append(fields, "failures", failed.failures, "retry_in", retry.String(), "error", err)...)
		return true
	}
	delete(r.readFailed, key)
	r.readRequestsRead.Add(1)
	r.doneReading(ctx, writer, request)
	// Its requests are on this line too: a process that answers read requests and runs no pass
	// writes no pass line to count them on.
	r.Logger.Info("ci verify read a held head from GitHub", append(fields, "requests", c.restRequests)...)
	return true
}

// openHead reports whether a read request's head may still be the head of an open pull request by
// Dispatch's own row of it. It is false where the row says the pull request closed or merged, and
// where the row holds another head that it learned after the listener wrote the request
// (event_at after the request's own time): the pull request moved on. It is true where the row
// holds this head, where it holds another head it learned before the request -- the row may be the
// older, as when the `synchronize` delivery of this head was lost, so the head is read -- and where
// Dispatch holds no row of it, a pull request no event of has reached Dispatch. The repository is
// compared without case, as every row is keyed. A Reconciler with no Pool, a test's, reads every
// head.
func (r *Reconciler) openHead(ctx context.Context, request contracts.CIReadRequest) (bool, error) {
	if r.Pool == nil {
		return true, nil
	}
	head := request.Head
	number, err := strconv.Atoi(head.Number)
	if err != nil {
		return true, nil
	}
	var state, sha string
	var eventAt *time.Time
	err = r.Pool.QueryRow(ctx, `
		select state, coalesce(head_sha, ''), event_at from pull_request_heads
		where lower(repo) = lower($1) and number = $2
	`, head.Owner+"/"+head.Repo, number).Scan(&state, &sha, &eventAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if state != "open" {
		return false, nil
	}
	if sha == head.SHA {
		return true, nil
	}
	newer := eventAt != nil && !request.Created.IsZero() && eventAt.After(request.Created)
	return !newer, nil
}

// doneVerifying deletes request where the key still holds it at its revision.
func (r *Reconciler) doneVerifying(ctx context.Context, writer Writer, request contracts.CIVerifyRequest) {
	head := request.Head
	if err := writer.DoneVerifying(ctx, head, request.Revision); err != nil {
		r.Logger.Warn("ci verify did not delete a verify request",
			"repository", head.Owner+"/"+head.Repo, "pr", head.Number, "sha", head.SHA, "request", request.Revision, "error", err)
	}
}

// doneReading deletes request where the key still holds it at its revision.
func (r *Reconciler) doneReading(ctx context.Context, writer Writer, request contracts.CIReadRequest) {
	head := request.Head
	if err := writer.DoneReading(ctx, head, request.Revision); err != nil {
		r.Logger.Warn("ci verify did not delete a read request",
			"repository", head.Owner+"/"+head.Repo, "pr", head.Number, "sha", head.SHA, "request", request.Revision, "error", err)
	}
}

// verifyRetryAfter is how long the verify loop leaves a head after the failures-th failed answer in
// a row of one episode: verifyRetry, doubled at each failure after the first, up to verifyRetryMax.
func verifyRetryAfter(failures int) time.Duration {
	retry := verifyRetry
	for i := 1; i < failures && retry < verifyRetryMax; i++ {
		retry *= 2
	}
	return min(retry, verifyRetryMax)
}

// permanentVerifyFailure reports whether err is a failure every later read of the head would
// meet again: the App is not installed on the repository (deleted, or left by the App, after its
// webhooks), GitHub answers a read of the repository or the commit 404, or 403 with no rate limit
// behind it (githubapp.ErrRepositoryUnreadable, which githubapp.CheckRepositoryResponse makes of
// both, so no *githubapp.StatusError carries them), or 410, a page past githubapp's response
// limit, a listing that does not end within maxPages, or the bound's refusal of the answer's own
// write (bus.ErrTooLarge from MarkVerified, where the stamp alone would take the record past its
// bound, and the store writes it marked Overflowed). A write of what GitHub answered past the
// record's bound never reaches here: record takes it as written (refused), the store writes the
// record marked Overflowed, and what ends that episode is the listener letting its claim go on an
// Overflowed record (cistore's checkVerify).
func permanentVerifyFailure(err error) bool {
	var tooLarge *githubapp.ResponseTooLargeError
	var status *githubapp.StatusError
	switch {
	case errors.Is(err, githubapp.ErrNoInstallation), errors.Is(err, githubapp.ErrRepositoryUnreadable), errors.Is(err, errTooManyPages), errors.Is(err, bus.ErrTooLarge), errors.As(err, &tooLarge):
		return true
	case errors.As(err, &status):
		return status.Status == http.StatusNotFound || status.Status == http.StatusGone
	}
	return false
}

// runningSuite names a check suite that has not completed and has runs in it
// (latest_check_runs_count above zero), and answers "" when there is none. A suite another App
// leaves queued with no run of its own holds nothing, as it holds nothing in the record.
func runningSuite(suites []object) string {
	for _, raw := range suites {
		if status, _ := raw["status"].(string); status == "" || status == "completed" {
			continue
		}
		if count, ok := jsonCount(raw["latest_check_runs_count"]); ok && count > 0 {
			return fmt.Sprint(raw["id"])
		}
	}
	return ""
}

// jsonCount is a JSON number as a decoded object carries it.
func jsonCount(value any) (float64, bool) {
	switch n := value.(type) {
	case float64:
		return n, true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	}
	return 0, false
}
