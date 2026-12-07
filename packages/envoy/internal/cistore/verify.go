package cistore

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/logging"
)

// Verify-before-announce (ENVOY_CI_VERIFY=on, WithVerify).
//
// A head's record cannot tell "no more checks" from "their webhooks never reached me": the listener
// answers GitHub 503 for a webhook it could not write, it misses every delivery made while it was
// down, and GitHub does not redeliver on its own. So with verify on, the summary loop does not
// publish a settlement the moment it holds the claim. It writes one verify request for the claim
// (verifyKey) and keeps the revision that write got (verifyWait.requested). Dispatch's CI
// reconcile lists the requests (Writer.VerifyRequests), and for each one, after reading the
// request's revision, reads the head from GitHub whole, writes what it read into the record by the
// record's own rules, and then writes that revision as the record's VerifiedRev
// (Writer.MarkVerified). The loop publishes once the record shows a VerifiedRev at or past the
// claim's request, the record is still ready to settle on the merged runs, and its claim is still
// exactly the one it wrote the request for (ClaimStillHeld, the authorization point). A run GitHub
// held before the claim's request is then in the record, whichever listener or webhook lost it:
// Dispatch read the request's revision before it read GitHub, so an answer at or past it read
// GitHub after a request written after the claim was taken, and anything that read brought that
// changed the record took the claim away.
//
// A claim has that one request, however long Dispatch takes to answer it: the loop never writes it
// again, so no answer is left below a newer request of the same claim. The listener adds no GitHub
// reads by rewriting a waiting request; Dispatch keeps its own retries after failures and while
// check suites run. Generation, never the snapshot, says the claim still stands: rearm moves it at
// the first change of the record while a claim of that generation is held, and it never returns to
// an earlier value, so a record whose runs or statuses change and come back, even within one
// millisecond, carries the claim no more, though its snapshot and LastEventAt are what they were.
//
// Revisions order everything, never clocks: within one stream of the bucket a KV revision only
// grows, an expired or deleted key never gets an old one back, and a revision read before the
// request is below it. A revision compares only with revisions of its own stream: a bucket deleted
// and created again numbers from 1 again, so an answer carries the identity of the stream it read
// its request in (VerifiedStream), and an answer of another stream answers nothing. An answer for
// a claim that has gone authorizes nothing: a new claim writes a new request, whose revision no
// earlier answer reaches. Two listeners asking for one head share a read: an answer at a newer
// request's revision is past every older one.
//
// A wait ends in one of the ways below, and until one comes the loop holds its claim: at each
// verifyTimeout it refreshes the claim and logs a WARN, and at each verifyTimeoutsPerError of them,
// ten minutes, an ERROR naming the head and how long it has waited. An answer that authorizes
// publishes. An observation that changes the record takes the claim away, and the record's next
// claim asks again. A record that overflowed under the claim never settles, since the overflow
// moves no snapshot: the wait is dropped and the claim let go (ReleaseClaim). A wait whose record
// is gone from the cache, expired or deleted, is dropped and publishes nothing. A wait whose claim
// has run out its life, or is within claimMargin of it (claimLive), as after a failed refresh, is
// dropped whether or not a replica has reclaimed the claim yet, and the record's next claim asks
// again. A request the bucket no longer holds, which no answer reached, is one Dispatch deleted
// when it gave its read up: the loop gives the episode up (giveUp), logs one ERROR naming the head,
// lets the claim go and marks the record (VerifyStopped, VerifyStops, VerifyRetryAt). No listener
// claims the head again until the give-up's backoff runs out (verifyBackoffAfter: 5 minutes,
// doubled at each give-up of the same snapshot up to 30) or a new observation moves its snapshot,
// and then a new episode asks again (verifyStopped). And a head whose last observation is the
// bucket's TTL old is given up for good, so its record expires. Dispatch backs off its own reads
// of a head it fails to read, doubling, and gives an episode up only for a failure no later read
// mends (cireconcile's verifyRetryAfter and permanentVerifyFailure).
const (
	// verifyKeyPrefix begins every verify request's key: verifyKeyPrefix, then the head's record
	// key. A record key always has four tokens (Key), so a request key has five, and no record of
	// an owner named "verify" is ever taken for one (isRequestKey, verifyRequestKeys).
	verifyKeyPrefix = "verify"
	// verifyRequestKeys is the watch filter of every verify request and of nothing else.
	verifyRequestKeys = verifyKeyPrefix + ".*.*.*.*"

	// verifyTimeout is how long the summary loop waits for an answer before it looks at its
	// request again: it refreshes its claim, logs a WARN, and reads whether the bucket still holds
	// the request (requestHeld). It never writes the request again: Dispatch answers a request at
	// the revision it listed, however long its read takes, and that answer counts. Two minutes is
	// many times what an answer takes while Dispatch serves (the reconcile lists the requests every
	// cireconcile.VerifyInterval, five seconds, and reads a head in a few requests), so a request
	// unanswered by then is worth a WARN.
	verifyTimeout = 2 * time.Minute
	// verifyTimeoutsPerError is how many verifyTimeouts a wait goes unanswered between two of its
	// ERROR lines: five, ten minutes, which is Dispatch's reconcile down or far behind. The loop
	// keeps the claim through each, so the head settles once Dispatch answers.
	verifyTimeoutsPerError = 5
	// verifyBackoff is how long no listener claims a head after the first give-up of its snapshot:
	// an episode is given up when Dispatch deleted its request unanswered, having given its read
	// up for a failure it judged no later read mends, so the head is asked again 5 minutes on, in
	// case that failure was mended after all. Each give-up costs the head one episode: a claim,
	// one request, Dispatch's read of it, a claim refresh and a WARN at each verifyTimeout it
	// waited, one ERROR and the stop.
	verifyBackoff = 5 * time.Minute
	// verifyBackoffMax is the longest backoff, reached at the fourth give-up in a row (5, 10, 20,
	// then 30 minutes): it bounds how long a head waits to be asked again once what made Dispatch
	// give its read up is mended, and holds a head Dispatch gives up at every read to about one
	// episode each half hour, until its last observation is the bucket's TTL old (stopVerify).
	verifyBackoffMax = 30 * time.Minute
	// verifyClaimWindow is how long a claim marked Verify lives before another replica may reclaim
	// it (claimWindow): two verifyTimeouts, so a holder that refreshes its claim at each
	// verifyTimeout keeps it while it lives, and one that died gives it up within four minutes.
	verifyClaimWindow = 2 * verifyTimeout
	// claimMargin is how much of its life a verify claim must have left for its answer to
	// authorize anything (claimLive): a publication that passed the authorization point
	// (ClaimStillHeld) is made well before any replica may reclaim the claim. Thirty seconds is
	// far longer than the read and the publish take, and far shorter than the two minutes a live
	// holder's claim always has left, since it refreshes the claim at every verifyTimeout of its
	// four-minute window.
	claimMargin = 30 * time.Second
	// authorizationRetry is how soon the summary loop looks again at a wait whose authorization
	// read or publication failed, with its claim still held: a NATS that did not answer one read
	// answers the next, or the claim runs out and the wait ends (claimLive).
	authorizationRetry = time.Second
)

// verifyKey is the key of the verify request of one head.
func verifyKey(owner, repo, number, sha string) string {
	return verifyKeyPrefix + "." + Key(owner, repo, number, sha)
}

// claimWindow is how long claim lives before another replica may reclaim it: twice the debounce,
// as every claim always had, and verifyClaimWindow for a claim that waits for a GitHub read.
func claimWindow(claim *SettlementClaim, debounce time.Duration) time.Duration {
	window := 2 * debounce
	if claim.Verify {
		window = max(window, verifyClaimWindow)
	}
	return window
}

// claimLive reports whether claim, a claim waiting for a GitHub read, has more than claimMargin of
// its life (claimWindow) left at now.
func claimLive(claim *SettlementClaim, now int64, debounce time.Duration) bool {
	return claim != nil && claim.ClaimedAt+(claimWindow(claim, debounce)-claimMargin).Milliseconds() > now
}

// verifyStopped reports whether r's head is given up at now (giveUp): the record still holds the
// snapshot the summary loop gave up (VerifyStopped, which the row keeps as stopped), no
// observation having changed it since, and the give-up's backoff has not run out (VerifyRetryAt),
// or the give-up is for good (VerifyRetryAt zero).
func verifyStopped(r cachedRecord, now int64) bool {
	return r.stopped && (r.VerifyRetryAt == 0 || now < r.VerifyRetryAt)
}

// verifyBackoffAfter is how long no listener claims a head after the stops-th give-up in a row of
// one snapshot: verifyBackoff, doubled at each give-up after the first, up to verifyBackoffMax.
func verifyBackoffAfter(stops int) time.Duration {
	backoff := verifyBackoff
	for i := 1; i < stops && backoff < verifyBackoffMax; i++ {
		backoff *= 2
	}
	return min(backoff, verifyBackoffMax)
}

// verifyRequest is the value of a verify request: the head to read, under the owner and name
// GitHub gives the repository, which is what the record is keyed by, and the settlement episode it
// asks for, the generation of the claim it was written for. Kind names it, so a value read alone
// says what it is; a listener of an earlier release decodes it as a record stored under another
// key than its own, and keeps none of it (decodeState).
type verifyRequest struct {
	Kind       string `json:"kind"`
	Owner      string `json:"owner"`
	Repo       string `json:"repo"`
	Number     string `json:"number"`
	SHA        string `json:"sha"`
	Generation uint64 `json:"generation"`
}

// requestVerify writes the verify request of head for the episode of generation and answers the
// revision the write got. It is a put, never a compare-and-swap: every write gets a revision past
// every earlier one, which is all a request needs, and a request another listener wrote for the
// head is served by the same read.
func (s *Store) requestVerify(ctx context.Context, head contracts.CIHead, generation uint64) (uint64, error) {
	buf, err := json.Marshal(verifyRequest{Kind: verifyKeyPrefix, Owner: head.Owner, Repo: head.Repo, Number: head.Number, SHA: head.SHA, Generation: generation})
	if err != nil {
		return 0, err
	}
	kv := s.kv()
	key := verifyKey(head.Owner, head.Repo, head.Number, head.SHA)
	return kvCall(ctx, s.logger, s.nextRewatch(), func() (uint64, error) { return kv.Put(key, buf) })
}

// dropRequest deletes the verify request of the record under key where the bucket still holds it
// at revision, the summary loop's own: a request written since is another listener's, or a later
// one, and stays.
func (s *Store) dropRequest(key string, revision uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), RecordWait)
	defer cancel()
	kv := s.kv()
	_, err := kvCall(ctx, s.logger, s.nextRewatch(), func() (struct{}, error) {
		return struct{}{}, kv.Delete(verifyKeyPrefix+"."+key, nats.LastRevision(revision))
	})
	if err != nil && !bus.IsCASConflict(err) && !errors.Is(err, nats.ErrKeyNotFound) {
		s.logger.Warn("checks verify request not deleted", slog.String("key", key), slog.Uint64("request", revision), slog.String("error", err.Error()))
	}
}

// requestHeld reports whether the bucket still holds a verify request of the record under key, as
// the stream's leader answers (bus.KeyValue.GetFromLeader): the summary loop gives an episode up
// on a request gone, and a copy of the bucket behind the request's write could answer it gone. A
// request another listener wrote since is held too, and an answer to it reaches the older one; a
// request Dispatch deleted, or one the bucket's MaxAge expired, is not.
func (s *Store) requestHeld(key string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), RecordWait)
	defer cancel()
	kv := s.kv()
	_, err := kvCall(ctx, s.logger, s.nextRewatch(), func() (nats.KeyValueEntry, error) {
		return kv.GetFromLeader(ctx, verifyKeyPrefix+"."+key)
	})
	if errors.Is(err, nats.ErrKeyNotFound) {
		return false, nil
	}
	return err == nil, err
}

// refreshClaim moves the claim of generation and hash to now, so no replica reclaims a claim whose
// holder is alive and still waiting for its answer (claimWindow). It answers false when the record
// no longer carries that claim.
func (s *Store) refreshClaim(key string, generation uint64, hash string) (bool, error) {
	_, refreshed, err := s.casState(key, func(state *State) (bool, error) {
		if state.Claim == nil || state.Claim.Generation != generation || state.Claim.Hash != hash || state.Generation != generation {
			return false, nil
		}
		state.Claim.ClaimedAt = s.clock.Now().UnixMilli()
		return true, nil
	})
	return refreshed, err
}

// stopVerify gives up, at now, the settlement episode of the claim of generation and hash: it lets
// the claim go and marks the record with the snapshot given up (VerifyStopped), how many episodes of
// that snapshot have been given up in a row (VerifyStops), and when its backoff runs out
// (VerifyRetryAt, verifyBackoffAfter), so no replica claims the head again before then unless an
// observation changes it (verifyStopped). Where the head's last observation is the store's TTL old
// at now, the give-up is for good (VerifyRetryAt zero): restarts would keep writing a record no one
// observes, which the bucket would otherwise have expired. It answers the record as written, and
// false when the record no longer carries that claim.
func (s *Store) stopVerify(key string, generation uint64, hash string, now int64) (State, bool, error) {
	return s.casState(key, func(state *State) (bool, error) {
		if state.Claim == nil || state.Claim.Generation != generation || state.Claim.Hash != hash || state.Generation != generation {
			return false, nil
		}
		state.Claim = nil
		bumpGeneration(state)
		if state.VerifyStopped == hash {
			state.VerifyStops++
		} else {
			state.VerifyStopped, state.VerifyStops = hash, 1
		}
		state.VerifyRetryAt = 0
		if s.ttl <= 0 || now-state.LastEventAt < s.ttl.Milliseconds() {
			state.VerifyRetryAt = now + verifyBackoffAfter(state.VerifyStops).Milliseconds()
		}
		return true, nil
	})
}

// streamIdentity is the identity of the stream kv's bucket is held in: its creation time in Unix
// nanoseconds, which a bucket deleted and created again does not keep (kvwatch compares streams
// the same way).
func streamIdentity(ctx context.Context, kv bus.KeyValue) (int64, error) {
	state, err := kv.ReadStreamState(ctx)
	if err != nil {
		return 0, err
	}
	return state.Created.UnixNano(), nil
}

// VerifyRequests lists every verify request the bucket holds, oldest first, each with the revision
// it holds it at, the episode it asks for, and the identity of the stream it was read in: what an
// answer to it carries (MarkVerified). It lists them from the process's one watch of them
// (VerifyWatch), which the first listing makes and every later one reads, within ctx and
// RecordWait. A listing waits, within both, for any read of the bucket whole under way to follow
// it: the watch's first read, or one a repair or a re-read began. If the listing cannot read a
// copy that follows the stream within those bounds, it returns an error, not a partial list.
// The watch follows the bucket a moment behind its writes, so a request written as a listing
// runs may be listed only by the next one.
func (w *Writer) VerifyRequests(ctx context.Context) ([]contracts.CIVerifyRequest, error) {
	ctx, cancel := context.WithTimeout(ctx, RecordWait)
	defer cancel()
	return w.requests.list(ctx, w.store.kv())
}

// errStreamChanged is MarkVerified's refusal of an answer read in a stream the bucket is no longer
// held in.
var errStreamChanged = errors.New("cistore: the CI bucket was created again since the verify request was read")

// MarkVerified writes revision, read in the stream stream (VerifyRequests), as the VerifiedRev and
// VerifiedStream of head's record: the answer to the verify request the caller read at that
// revision, once it has read the head from GitHub whole and written what it read. revision is the
// caller's, read before its GitHub read, and stays the same through every compare-and-swap the
// write retries, whatever the request's key holds by then: a request written after the caller read
// it is past revision, and this answer does not reach it.
//
// It refuses (errStreamChanged) when the bucket is held in another stream than stream: the bucket
// was deleted and created again since the request was read, and revision is of the old numbering.
// Within one stream the record's VerifiedRev only grows; an answer of another stream than the one
// the record's VerifiedStream names replaces it whatever its revision, since the two do not
// compare, and the listener takes only an answer of the stream it reads (ClaimStillHeld). A record
// the bucket no longer holds is not made again for it. It answers whether the write changed the
// record.
func (w *Writer) MarkVerified(ctx context.Context, head contracts.CIHead, revision uint64, stream int64) (bool, error) {
	read, cancel := context.WithTimeout(ctx, RecordWait)
	current, err := streamIdentity(read, w.store.kv())
	cancel()
	if err != nil {
		return false, err
	}
	if current != stream {
		return false, errStreamChanged
	}
	return w.store.update(ctx, head.Owner, head.Repo, head.Number, head.SHA, "", func(st *State) bool {
		if len(st.Checks) == 0 && len(st.Suites) == 0 && len(st.Statuses) == 0 {
			// The bucket holds no record of the head (write hands a missing one over as its
			// identity alone), so no claim waits on this answer.
			return false
		}
		if st.VerifiedStream == stream && revision <= st.VerifiedRev {
			return false
		}
		st.VerifiedRev, st.VerifiedStream = revision, stream
		return true
	})
}

// DoneVerifying deletes head's verify request if the bucket still holds it at revision, the one
// the caller answered or gave up. A request written since is a newer one, which the delete leaves
// for the next read, and a request already gone is no error. A request it deleted, or found gone,
// leaves the process's watch of the requests at once (VerifyWatch.drop): one gone with no delete
// marker brings the watch nothing that would take it out.
func (w *Writer) DoneVerifying(ctx context.Context, head contracts.CIHead, revision uint64) error {
	kv := w.store.kv()
	key := verifyKey(head.Owner, head.Repo, head.Number, head.SHA)
	_, err := kvCall(ctx, w.store.logger, w.store.nextRewatch(), func() (struct{}, error) {
		return struct{}{}, kv.Delete(key, nats.LastRevision(revision))
	})
	if err != nil && !bus.IsCASConflict(err) && !errors.Is(err, nats.ErrKeyNotFound) {
		return err
	}
	w.requests.drop(key, revision)
	return nil
}

// verifyWait is a settlement the summary loop has claimed and asked Dispatch to verify: the claim's
// generation and snapshot, which must still be the record's claim at the authorization point; the
// revision of the claim's one request, which an answer must reach, zero until its write lands;
// when its request write was made or last tried, or its last unanswered timeout check ran,
// which the next timeout goes by; when the claim was taken, which says how long the head has
// waited; how many verifyTimeouts the request has gone unanswered (verifyTimeoutsPerError); and,
// after an authorization read or a publication that failed, when it looks again
// (authorizationRetry), zero otherwise.
type verifyWait struct {
	generation uint64
	hash       string
	requested  uint64
	askedAt    int64
	since      int64
	timeouts   int
	retryAt    int64
}

// due reports whether the summary loop has to look at the wait at now with nothing changed: its
// request is not written yet, a failed authorization is to be tried again, or the request has gone
// unanswered for verifyTimeout since the wait last looked at it.
func (w verifyWait) due(now int64) bool {
	return w.requested == 0 || now >= w.dueAt()
}

// dueAt is the millisecond the wait is next due with nothing changed.
func (w verifyWait) dueAt() int64 {
	if w.requested == 0 {
		return w.askedAt + 1
	}
	at := w.askedAt + verifyTimeout.Milliseconds()
	if w.retryAt != 0 && w.retryAt < at {
		at = w.retryAt
	}
	return at
}

// claimHeldFor reports whether r carries exactly the claim wait was asked for, unsettled.
func claimHeldFor(r cachedRecord, wait verifyWait) bool {
	return !r.SettledEmitted &&
		r.Generation == wait.generation &&
		r.Claim != nil &&
		r.Claim.Generation == wait.generation &&
		r.Claim.Hash == wait.hash &&
		r.Hash() == wait.hash
}

// ask writes the one verify request of the claim wait stands for, of head, and keeps the wait with
// the revision the write got, the one an answer must reach. A write that fails keeps the wait
// unwritten, and the next pass writes it; the claim holds the head meanwhile. A request that
// landed is never written again under its claim (checkVerify).
func (z *summarizer) ask(logger *logging.Logger, key string, head contracts.CIHead, now int64, wait verifyWait) {
	ctx, cancel := context.WithTimeout(context.Background(), RecordWait)
	defer cancel()
	revision, err := z.store.requestVerify(ctx, head, wait.generation)
	if err != nil {
		logger.Warn("checks verify request not written",
			slog.String("sha", head.SHA), slog.String("number", head.Number), slog.String("error", err.Error()))
		revision = 0
	}
	wait.requested, wait.askedAt, wait.retryAt = revision, now, 0
	z.keepWait(key, wait)
}

// checkVerify looks at one wait at now. A wait whose claim the record no longer carries is
// dropped: the answer to it authorizes nothing, and the change that took the claim files the record
// afresh, whose next claim asks again. So is a wait whose claim has run out its life, or is within
// claimMargin of it (claimLive), whether or not a replica has reclaimed it yet: an answer reaches
// only a claim that is live, and the record's next claim asks again. A wait whose request is not
// written yet writes it. A wait the cached row answers -- VerifiedRev at or past the claim's
// request, however long after it Dispatch answered, the record still ready on what the answer
// merged -- publishes (authorize); one the authorization point's fresh read refuses waits on as for
// no answer.
//
// A wait unanswered for verifyTimeout never writes its request again. It gives the episode up
// (giveUp) when the head's last observation is the bucket's TTL old, which is for good
// (stopVerify), and when the bucket no longer holds its request (requestHeld): Dispatch writes its
// answer before it deletes the request it answered, so a request gone is first taken as answered,
// on the authorization point's fresh read of the record (authorize), and the episode is given up
// only when that read finds no answer that authorizes, which is a request Dispatch deleted when it
// gave its read up. Otherwise the wait holds its claim: it refreshes the claim, logs a WARN, and at
// each verifyTimeoutsPerError timeouts an ERROR, and looks again a verifyTimeout on. A read of the
// request that fails is taken as the request held, and the next timeout reads it again. A dropped
// wait deletes its own request (dropWait).
func (z *summarizer) checkVerify(pub Publisher, logger *logging.Logger, key string, wait verifyWait, now int64) {
	st, cached := z.store.cached(key)
	if !cached || !claimHeldFor(st, wait) || !claimLive(st.Claim, now, z.debounce) {
		z.dropWait(key, wait)
		return
	}
	if wait.requested == 0 {
		z.ask(logger, key, st.CIHead, now, wait)
		return
	}
	if !st.ready {
		// The record overflowed under the claim, which moves no snapshot: it never settles, so
		// the claim is let go rather than asked about for ever.
		z.dropWait(key, wait)
		if _, err := z.store.ReleaseClaim(key, wait.generation); err != nil {
			logger.Warn("checks release failed", slog.String("error", err.Error()), slog.String("sha", st.SHA))
		}
		return
	}
	wait.retryAt = 0
	if st.VerifiedRev >= wait.requested && z.authorize(pub, logger, key, st.SHA, wait, now) {
		return
	}
	// No answer yet, or one the bucket refuses whatever the cache said (an answer of another stream
	// of the bucket, or a claim gone since the row): the wait goes on, and a change of the record
	// files it afresh.
	if now < wait.dueAt() {
		z.keepWait(key, wait)
		return
	}
	if ttl := z.store.ttl; ttl > 0 && now-st.LastEventAt >= ttl.Milliseconds() {
		z.giveUp(logger, key, st, wait, now, "the head's last observation is the bucket's TTL old")
		return
	}
	held, err := z.store.requestHeld(key)
	if err != nil {
		logger.Warn("checks verify request not read",
			slog.String("sha", st.SHA), slog.Uint64("request", wait.requested), slog.String("error", err.Error()))
	} else if !held {
		if !z.authorize(pub, logger, key, st.SHA, wait, now) {
			z.giveUp(logger, key, st, wait, now, "Dispatch deleted the verify request unanswered")
		}
		return
	}
	wait.timeouts++
	fields := []slog.Attr{
		slog.String("owner", st.Owner),
		slog.String("repo", st.Repo),
		slog.String("number", st.Number),
		slog.String("sha", st.SHA),
		slog.Uint64("request", wait.requested),
		slog.Uint64("verified", st.VerifiedRev),
		slog.String("waited", (time.Duration(now-wait.since) * time.Millisecond).String()),
	}
	logger.Warn("checks verify request unanswered; the head is not announced until Dispatch answers", fields...)
	if wait.timeouts%verifyTimeoutsPerError == 0 {
		logger.Error("checks verify still unanswered; the listener keeps the head's claim until Dispatch answers", fields...)
	}
	refreshed, err := z.store.refreshClaim(key, wait.generation, wait.hash)
	if err != nil {
		logger.Warn("checks verify claim not refreshed", slog.String("sha", st.SHA), slog.String("error", err.Error()))
	} else if !refreshed {
		z.dropWait(key, wait)
		return
	}
	wait.askedAt = now
	z.keepWait(key, wait)
}

// authorize publishes the settlement of wait's claim at now (publish): the record as the stream
// leader holds it, read once, and only while it carries the claim waited on, its generation and
// hash, and an answer at or past the claim's request (ClaimStillHeld). It answers whether that
// ended the look at the wait: a publication made, or one that failed and let the claim go or
// marked the record overflowed, drops the wait (dropWait), and a read of the record that failed
// keeps it, due again after authorizationRetry with its claim held. It answers false when the
// authorization point refused the settlement, and leaves the wait to its caller.
func (z *summarizer) authorize(pub Publisher, logger *logging.Logger, key, sha string, wait verifyWait, now int64) bool {
	switch z.publish(pub, logger, key, sha, wait.generation, wait.hash, wait.requested, now) {
	case publishEnded:
		z.dropWait(key, wait)
	case publishUnread:
		wait.retryAt = now + authorizationRetry.Milliseconds()
		z.keepWait(key, wait)
	default:
		return false
	}
	return true
}

// giveUp ends the settlement episode of wait for reason: Dispatch deleted its request unanswered,
// or the head's last observation is the bucket's TTL old. It lets the claim go and marks the record
// (stopVerify), deletes the wait's request where the bucket still holds it, and logs one ERROR
// naming the head, why, how long it waited, how many episodes of the snapshot are given up in a
// row and when the next one asks. The head is claimed again once the backoff runs out, or at once
// when a new observation of it changes the record; a give-up at the TTL waits for that
// observation. A mark that did not land is tried again after authorizationRetry, with the claim
// held.
func (z *summarizer) giveUp(logger *logging.Logger, key string, st cachedRecord, wait verifyWait, now int64, reason string) {
	stopped, marked, err := z.store.stopVerify(key, wait.generation, wait.hash, now)
	if err != nil {
		logger.Warn("checks verify give-up not written", slog.String("sha", st.SHA), slog.String("error", err.Error()))
		wait.retryAt = now + authorizationRetry.Milliseconds()
		z.keepWait(key, wait)
		return
	}
	z.dropWait(key, wait)
	if !marked {
		return
	}
	next := "at its next observation"
	if stopped.VerifyRetryAt != 0 {
		next = "in " + (time.Duration(stopped.VerifyRetryAt-now) * time.Millisecond).String() + " or at its next observation"
	}
	logger.Error("checks verify gave up; the head is not announced until Dispatch answers a later episode",
		slog.String("owner", st.Owner),
		slog.String("repo", st.Repo),
		slog.String("number", st.Number),
		slog.String("sha", st.SHA),
		slog.String("reason", reason),
		slog.Uint64("request", wait.requested),
		slog.Uint64("verified", st.VerifiedRev),
		slog.String("waited", (time.Duration(now-wait.since)*time.Millisecond).String()),
		slog.Int("given_up", stopped.VerifyStops),
		slog.String("next_episode", next))
}

// keepWait stores wait as key's wait.
func (z *summarizer) keepWait(key string, wait verifyWait) {
	z.mu.Lock()
	defer z.mu.Unlock()
	z.verifying[key] = wait
}

// dropWait forgets key's wait, unless a wait of another claim has taken its place, and deletes the
// wait's own request where the bucket still holds it at that revision (dropRequest): a request
// left behind would be read for nothing until its TTL.
func (z *summarizer) dropWait(key string, wait verifyWait) {
	z.mu.Lock()
	if current, held := z.verifying[key]; held && current.generation == wait.generation && current.hash == wait.hash {
		delete(z.verifying, key)
	}
	z.mu.Unlock()
	if wait.requested != 0 {
		z.store.dropRequest(key, wait.requested)
	}
}
