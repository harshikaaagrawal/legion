// The role paths' reads of a session: the record a role-holder resolution judges its holder by
// (roleHolderSessions, the session side of internal/roles' one resolution), the reads a soft
// claim weighs the holder it found by, and the 404 that names a role whose holder is not
// answering. Nothing here, and nothing in internal/roles, releases a claim: a holder that
// stopped answering keeps its role until the role reaper finds it gone (session.Gone), which is
// the one place a claim is taken away.

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/listenerwire"
)

// roleHolderSessions is the session side of a role-holder resolution (roles.SessionLookup): this
// listener's session registry, which judges a record on its own windows (EntryState) and
// remembers a departed session's last registration (LastSeen) already, with the one read a
// resolution adds, its bound timed on clock.
type roleHolderSessions struct {
	*session.SessionRegistry
	clock clock.Timeouts
}

// Holder is the claim holder's record for a resolution, whatever state that record is in: the
// cached one while it reads live, and otherwise the session bucket itself (Refresh), because the
// cache follows the bucket through a watcher and so trails it - a session another listener
// registered a moment ago, or one this listener has not re-read since its bus connection came
// back, is in the bucket before it is here, and a holder that re-registered while its cached
// record stood stalled must be found. The bucket read is bounded by roleHolderReadTimeout within
// ctx, timed on s.clock, as every role path's session read is, so a route answers inside the
// budget its own caller holds.
//
// nats.ErrKeyNotFound is the registry's word that no record stands, a key no session can register
// under among them (session.SessionRegistry.Refresh, bus.ErrRefused); the resolution reads it as
// a holder with nothing to date it, and takes nothing from it either way. Any other error is a
// read that did not answer.
func (s roleHolderSessions) Holder(ctx context.Context, sessionID string) (session.SessionEntry, error) {
	return holderRecord(ctx, s.clock, s.SessionRegistry, sessionID, s.Refresh)
}

// cachedThenLeaderHolderSessions is roleHolderSessions with its bucket read, made after the cache,
// from the session bucket stream's leader (session.SessionRegistry.RefreshFromLeader) instead of
// by a direct get, for the one resolution that reads through it: the kept lane handover's
// (handOverKeptRole), which reads the claim from the role bucket stream's leader too
// (leaderRoleClaims) and, for a holder it reads as not live, walks the lane with no holder and
// leaves the copy on it until the next handover, a sweep minutes later where nothing else starts
// one.
//
// A direct get of a replicated bucket is answered by any copy near enough to current, and a copy
// that has not applied the registration of a session that took the role a moment ago answers that
// it holds no record: the holder reads lapsed, and the session holding the role live is passed
// over.
//
// Like Holder, it answers the cached record while that reads live, so only a holder this
// listener's cache does not show live costs the leader a read. What the leader answers is applied
// to the cache (RefreshFromLeader), so the next resolution of that holder finds it there. A cached
// record read live can pass its live deadline before the resolution judges it, and the handover
// then walks with no holder; that takes nothing away, since the copy waits on the lane for the
// next handover, so the handover keeps the cache's answer. The resolutions whose miss refuses a
// send or hands its message off, which no read takes back, read every holder from the leader
// instead (leaderHolderSessions). Its bucket read is bounded by roleHolderReadTimeout, timed on
// clock.
type cachedThenLeaderHolderSessions struct {
	*session.SessionRegistry
	clock clock.Timeouts
}

func (s cachedThenLeaderHolderSessions) Holder(ctx context.Context, sessionID string) (session.SessionEntry, error) {
	return holderRecord(ctx, s.clock, s.SessionRegistry, sessionID, s.RefreshFromLeader)
}

// holderRecord is a resolution's read of the record of its claim's holder (roles.SessionLookup's
// Holder): the cached record while it reads live, and otherwise read's answer from the session
// bucket, bounded by roleHolderReadTimeout within ctx (sendRequestBound's share of it in a test
// build's shorter budget), timed on clk.
func holderRecord(ctx context.Context, clk clock.Timeouts, sessions *session.SessionRegistry, sessionID string, read func(context.Context, string) (session.SessionEntry, error)) (session.SessionEntry, error) {
	if entry, state := sessions.Lookup(sessionID); state == session.Live {
		return entry, nil
	}
	readCtx, cancel := clock.WithShownTimeout(clk, ctx, sendRequestBound(roleHolderReadTimeout))
	defer cancel()
	return read(readCtx, sessionID)
}

// leaderHolderSessions is roleHolderSessions for the resolutions that read their holder from the
// leader whatever the cache holds (resolveRoleHolderFromLeaders). Its holder is always read from
// the session bucket stream's leader (bucketSessionEntry), never from the cache, as
// cachedThenLeaderHolderSessions reads one the cache shows live, and never by a direct get. A
// cached record read live can pass its live deadline before the resolution judges it
// (roles.ResolveHolder reads the holder's state again), and on a replicated bucket a copy that has
// not applied a registration made a moment ago answers that the session has no record; either
// would refuse a send, or hand its message off, for a holder that can take it.
// nats.ErrKeyNotFound is the leader's word that no record stands, as it is Holder's. The read is
// bounded by roleHolderReadTimeout, timed on clock.
type leaderHolderSessions struct {
	*session.SessionRegistry
	clock clock.Timeouts
}

func (s leaderHolderSessions) Holder(ctx context.Context, sessionID string) (session.SessionEntry, error) {
	return bucketSessionEntry(ctx, s.clock, s.SessionRegistry, sessionID, sendRequestBound(roleHolderReadTimeout))
}

// resolveRoleHolderFromLeaders resolves role's holder within ctx (roles.ResolveHolder) from the
// buckets' stream leaders alone: its claim from the role bucket stream's leader (leaderRoleClaims)
// and its holder's session record from the session bucket stream's leader (leaderHolderSessions).
// It is the resolution of every decision on a miss that no later read takes back: the publish
// route's refusal, with nothing kept, of a send whose keep would tell nobody
// (roleSend.keepTellsNobody), the route's confirmation of any other send's miss before its message
// is handed to the daemon of the role's stopped Legion agent (roleSend.missConfirmed), and the
// marked send's resolution before it hands the send off or keeps it (handOffOrKeepRoleSend). A
// copy of either bucket that is behind answers a live holder as not live, and the cache can pass
// a live deadline before the resolution judges it, so any other read would refuse a message a
// live holder can take, or give it to the daemon of a stopped agent while the holder never
// receives it.
func resolveRoleHolderFromLeaders(ctx context.Context, d *listenerDeps, role string) (roles.Resolution, error) {
	return roles.ResolveHolder(ctx, leaderRoleClaims{d.registry}, leaderHolderSessions{d.sessions, d.clk()}, role)
}

// writeRoleHolderError writes the 404 of a role whose claim has no live holder
// (roleHolderRefusal).
func writeRoleHolderError(w http.ResponseWriter, role string, result roles.Resolution) {
	writeJSON(w, http.StatusNotFound, roleHolderRefusal(role, result))
}

// roleHolderRefusal is the body of the 404 of a role whose claim has no live holder
// (listenerwire.RoleRefusal), naming the holder and its state where a claim names one.
func roleHolderRefusal(role string, result roles.Resolution) listenerwire.RoleRefusal {
	response := listenerwire.RoleRefusal{
		Reason:        result.State,
		ClaimRevision: result.ClaimRevision,
	}
	switch result.State {
	case roles.Unclaimed:
		response.Error = fmt.Sprintf("no holder for role %s", role)
	case roles.Lapsed:
		response.Holder = result.Holder
		response.HolderState = result.HolderState
		response.ClientInstanceID = result.HolderClientInstanceID
		response.HandedBack = result.HolderHandedBack
		lastSeen := " (last seen unavailable)"
		if result.LastSeen != 0 {
			response.LastSeen = &result.LastSeen
			lastSeen = fmt.Sprintf(" (last seen %d)", result.LastSeen)
		}
		claimReleased := false
		response.ClaimReleased = &claimReleased
		response.Error = fmt.Sprintf(
			"role %s holder %s lapsed; claim retained%s",
			role,
			result.Holder,
			lastSeen,
		)
	}
	return response
}

// writeRoleClaimUnreadable answers a role-holder resolution that read a claim record it cannot
// decode (store.ErrMalformedRoleClaim), for both routes that resolve one. The bus answered, and
// will answer the same record again, so this is not the bus-unavailable 503: it is a 500 with no
// Retry-After, naming the role and the record. It returns the status it wrote, for the publish
// route's record (refuseRoleClaimUnreadable).
func writeRoleClaimUnreadable(w http.ResponseWriter, role string, err error) int {
	writeJSONError(w, listenerwire.FaultStatus, fmt.Sprintf(
		"envoy: the claim record of role %s is unreadable: %s", role, err,
	))
	return listenerwire.FaultStatus
}

// liveSessionEntry is sessionID's record and the state that record puts its session in, for a
// decision that turns on whether that session is still answering: a soft claim, the reapers, a
// session lookup, a session-addressed send, an agent delivery, a pass of a handover record and
// the Legion hand-off. accept is the caller's rule about that state, and read the caller's read
// of the session bucket.
//
// A caller that may act on a session which merely stopped answering passes notGone: the send
// route, whose message is stored for such a session; the agent delivery path; both reapers
// (sessionMayBeLive); the Legion hand-off's read of the agent's session
// (legionHandoff.handOffToLegion); and GET /v1/registry/<id> asked with include=unresponsive. The
// three that may act only on a session answering now pass sessionIsLive: that same lookup asked
// without include, a soft claim weighing the holder it found (roleSupersessionVerdict), and a
// pass of a handover record weighing the session the claimant replaced (sessionLiveNow). A
// role-holder resolution reads its holder through a roles.SessionLookup of this file
// (roleHolderSessions, cachedThenLeaderHolderSessions, leaderHolderSessions) instead, which asks
// the same reads in the order its freshness needs and leaves the judgement to internal/roles.
// The claim route's read of its claimant turns on no state, so it does not read through here: it
// takes the claimant's record in any state while the bucket would still hold it (roleSetHandler).
//
// The cache answers when it holds a record accept takes (session.SessionRegistry.Lookup, which
// judges the record's own age and never its membership of the cache); otherwise the session is
// read from the session bucket itself (read), because the cache follows the bucket through a
// watcher and so trails it: a session another listener registered a moment ago, or one this
// listener has not re-read since its bus connection came back, is in the bucket before it is
// here. A role claim is read from the role bucket itself, so during a rolling deploy the old task
// resolves the claims the replacement accepts; a send asks the same question for the same reason,
// since a sender told its destination is gone acts on that answer - it routes around the pane,
// reports it, or stops - and the cache alone cannot tell a session that ended from one it has not
// caught up with.
//
// read is session.SessionRegistry.RefreshFromLeader for a caller that takes something away from
// the session on a miss, and Refresh, a direct get, for one that only answers or waits on it. On
// a replicated bucket a copy that has not applied a registration made a moment ago answers that
// the session has no record, and a caller that acts on that miss would act on a live session as
// if it were gone.
//
// nats.ErrKeyNotFound is the answer for a session the bucket holds no record of and for one whose
// record accept refuses, and the state returned with it says which: session.Gone for the first,
// and the state the record really carries for the second, so a caller can report what it refused
// on rather than call every such session gone. Any other error is a read that did not answer, on
// which nothing is taken from a holder and no send is refused as unaddressed. The bucket read gets
// bound, derived from ctx and timed on clk, the caller's clock, so a lookup, a soft claim, a role
// send through the publish route and a send that cannot read the bucket answer their 503 inside
// the deadline their own caller holds.
func liveSessionEntry(
	ctx context.Context,
	clk clock.Timeouts,
	sessions *session.SessionRegistry,
	sessionID string,
	bound time.Duration,
	accept func(session.State) bool,
	read func(context.Context, string) (session.SessionEntry, error),
) (session.SessionEntry, session.State, error) {
	if entry, state := sessions.Lookup(sessionID); accept(state) {
		return entry, state, nil
	}
	readCtx, cancel := clock.WithShownTimeout(clk, ctx, bound)
	defer cancel()
	entry, err := read(readCtx, sessionID)
	if err != nil {
		return session.SessionEntry{}, session.Gone, err
	}
	state := sessions.EntryState(entry)
	if !accept(state) {
		return entry, state, nats.ErrKeyNotFound
	}
	return entry, state, nil
}

// bucketSessionEntry is sessionID's entry read from the session bucket stream's leader
// (session.SessionRegistry.RefreshFromLeader) and from nowhere else, for the decisions that must
// not be made on a cached entry or a copy's because they turn on the entry's client instance id: a
// soft claim naming a predecessor, which reads that predecessor's id to decide whether the role
// passes to the claimant (POST /v1/roles/set, roleSupersessionVerdict), and the registration view
// of GET /v1/registry/<session_id> (writeSessionRegistration), whose caller names that id in the
// delete that follows. It asks the cache nothing, not even as a first answer the way
// liveSessionEntry does, because the cache follows the bucket through a watcher and so trails it:
// the entry it still holds can carry an instance id that session has since replaced, or no id at
// all where the bucket has one, and a stale entry would then decide who keeps a role - handing it
// to a client instance the predecessor no longer belongs to, which is the whole point of reading
// the id. A direct get trails the leader the same way on a replicated bucket: a copy that has not
// applied the predecessor's registration answers that it has no record, and the soft claim would
// take a live predecessor's role out of the instance that still runs it.
//
// A role's holder is read through it too where a resolution's miss is acted on and no later read
// takes it back (resolveRoleHolderFromLeaders).
//
// nats.ErrKeyNotFound is the leader's word that the session is gone, and the caller acts on it;
// any other error is a read that did not answer, on which nothing is taken from a holder. The read
// gets bound, derived from ctx and timed on clk, the caller's clock, so a route answers its 503
// inside the deadline its own caller holds.
func bucketSessionEntry(ctx context.Context, clk clock.Timeouts, sessions *session.SessionRegistry, sessionID string, bound time.Duration) (session.SessionEntry, error) {
	readCtx, cancel := clock.WithShownTimeout(clk, ctx, bound)
	defer cancel()
	return sessions.RefreshFromLeader(readCtx, sessionID)
}

// roleSupersession is what a soft claim may do to the role holder it found (POST /v1/roles/set,
// the issue's R6): take the role from that holder, leave it where it is, or neither, because a
// read did not answer or the grant guard cannot vouch for the holder's renewals. One of two
// functions answers it - roleSupersessionVerdict for a holder that is another session,
// roleOwnSessionVerdict for the role held under the claimant's own session id - so the route
// states the rule that decides a holder nowhere and words only the answers.
type roleSupersession uint8

const (
	// roleStaysWithHolder: nothing is taken. A live holder the claimant did not name as its
	// predecessor keeps the role, and so does a named predecessor still live inside another
	// client instance; store.Registry.SetRoleWithPrevious then answers the 409 that names it.
	roleStaysWithHolder roleSupersession = iota
	// roleTakenFromHolder: the holder gives the role up, because it is not live - stalled past
	// the live window, or with no record at all - or because it is the claimant's named
	// predecessor and its entry carries the claimant's own client instance id, the same
	// conversation continuing inside the instance that held the role. The role held under the
	// claimant's own session id is taken on this verdict too, where the standing claim names
	// the claimant's own process, or nobody renewed it inside the live window while this
	// listener can say the renewal was the holder's to make (roleOwnSessionVerdict).
	roleTakenFromHolder
	// roleTakenFromUnidentifiedPredecessor is roleTakenFromHolder for the one case
	// session.InstanceMatches accepts without two ids to compare: a live named predecessor
	// where its entry or the claimant carries no client instance id, a client predating the
	// field. It is a verdict of its own only so the route can log that takeover without
	// restating the rule that reached it.
	roleTakenFromUnidentifiedPredecessor
	// roleHeldByAnotherProcess: the role is held under the claimant's own session id by a
	// process that still answers for its claim, so nothing is taken and
	// store.Registry.SetRoleWithPrevious answers the 409 naming that session id
	// (roleOwnSessionVerdict). It is roleStaysWithHolder's refusal told apart from it only so
	// the route can log the second process being held off, which a bare 409 naming the
	// claimant's own session id does not show an operator.
	roleHeldByAnotherProcess
	// roleHolderUnread: nothing is taken from anyone, because what the verdict would rest on
	// cannot be read now - a read that did not answer (the holder's session record), or, for the
	// role held under the claimant's own session id, a role claim view that cannot be served
	// (roleOwnSessionVerdict). It comes with the error the route answers (writeBusUnavailable),
	// already worded for the read or the view that refused.
	roleHolderUnread
	// roleGrantGuarded: nothing is taken from the role held under the claimant's own session id,
	// because the grant guard cannot tell a holder that stopped renewing its claim from a
	// renewal of it that did not land, though every read it made answered: the role claim copy's
	// last whole read is past the repair bound or none has completed, or this listener's own
	// renewal of that claim failed inside the live window (roleOwnSessionVerdict). It comes with
	// the error that names the arm. The route answers it as it answers roleHeldByAnotherProcess -
	// the 409 naming the claimant's own session id as the holder, which the claimant waits out
	// as it waits out a standing claim of another process - with that error under
	// grantGuardPrefix (writeGrantGuardRefusal), and logs the refusal with the arm.
	roleGrantGuarded
	// roleUnclaimed: no claim stands for the role, so there is no holder to supersede and
	// nothing to log. Only the route's own read of the claim answers it (roleSetHandler),
	// never the two verdict functions, which are asked about a holder.
	roleUnclaimed
)

// roleOwnSessionVerdict decides a soft claim of role whose standing claim is held under the
// claimant's own session id, which is no reason to hand the role over: a second process can
// resume a live session's id, and the session record names whichever process registered that id
// last, not the one holding the role. So this verdict is made on the standing claim alone -
// claim, as the route read it - and reads no session record at all, which is what tells it apart
// from roleSupersessionVerdict. claimantInstanceID is the client instance the claimant's request
// stated, with no fallback to the registration: an absent instance names no process and matches
// no claim, so a request that states none reaches the renewal test rather than a case of its own.
// role is the role claimed: this listener's record of the renewals that failed is kept by role
// and holder session, so the verdict reads it by the two.
//
// A claim naming the claimant's very process is the holder re-claiming its own role
// (store.RoleClaim.HeldByProcess), granted at once however recently it was renewed: it rests on
// no renewal, and refusing it would strand the holder's own process after a listener restart.
//
// Otherwise the claim goes to the claimant only once nobody has answered for it inside liveWindow
// (store.Registry.ClaimRenewedWithin, over the registry's own clock). A claim an earlier build
// wrote names no process and is weighed at the moment it was claimed
// (store.RoleClaim.LastAnsweredAt), so it is kept while it is newer than the window and granted
// once it is older - the same rule, not a case of its own.
//
// That reading is only worth anything while a renewal older than the window means the holder
// stopped, and the claim record alone cannot say so: it reads the same whether the holder stopped
// registering or this listener failed to renew the claim of a holder that goes on registering.
// What moves a renewal is a registration (POST /v1/interests/subscribe), which renews each claim
// of the roles named by the interest row its own write returned and by the role claim copy, each
// as that claim's own record says (store.Registry.RenewRoleClaims). So, once the claim's renewal
// is older than the window, three states of this listener refuse the claim, each with an error
// that names it, nothing claimed and nothing written. None of the three makes a bucket call. The
// first answers roleHolderUnread, which the route answers as the bus-unavailable 503, as the
// session routes (GET /v1/sessions, GET /v1/registry/<session_id>) answer a role claim view that
// cannot be served, and on which a relaunched Legion pane's claim boot makes the claim again after
// a growing wait (claimRoleAgainOnBusy, packages/pi-shared/src/legion-claim-core.ts); the other
// two are the grant guard's own and answer roleGrantGuarded, which the route answers as it answers
// roleHeldByAnotherProcess, with the 409 naming the claimant's own session id as the holder, and
// with an error under grantGuardPrefix, since the bus answered every read they rest on. The
// claimant waits that 409 out as it waits out a standing claim of another process
// (writeGrantGuardRefusal, which says why it is no 503).
//
//   - The role claim view cannot be served (store.Registry.RoleViewErr): there is no watcher, its
//     watcher ended terminally, or its copy is refilling - the state a listener restart leaves for
//     as long as its first read of the bucket takes - or has not followed the bucket for longer
//     than the stale bound. A renewal then weighs the row's roles alone, so a role only the copy
//     would have named goes unrenewed, and no other arm covers the window after the watcher ends
//     terminally.
//   - The copy's last whole read of the role bucket completed longer ago than
//     store.RoleClaimRepairBound, or none has completed (store.RoleClaimRepairReport.Err). The
//     repair is what puts back a claim the copy lost when the interest row does not name it
//     either, so past the bound such a claim may have gone unrenewed for as long as the live
//     window leaves its holder.
//   - This listener's own renewal of role's claim for the holder failed inside liveWindow
//     (store.Registry.RenewalFailedWithin, which says what clears that record and how long it
//     stands): a claim read or write that did not answer or failed, or a registration that
//     failed before its renewal could run, at its store work or at a consumer call that met a
//     NATS reconnect (store.Registry.RecordRenewalFailures, from subscribeHandler). The record
//     is this listener's own and is lost at a restart, and a claim may reach another listener,
//     so the repair's bound and not this record is what bounds the harm.
func roleOwnSessionVerdict(registry *store.Registry, role string, claim store.RoleClaim, claimantInstanceID string, liveWindow time.Duration) (roleSupersession, error) {
	if claim.HeldByProcess(claimantInstanceID) {
		return roleTakenFromHolder, nil
	}
	if registry.ClaimRenewedWithin(claim, liveWindow) {
		return roleHeldByAnotherProcess, nil
	}
	if viewErr := registry.RoleViewErr(); viewErr != nil {
		return roleHolderUnread, fmt.Errorf("read role claim view: %w", viewErr)
	}
	if repairErr := registry.RoleClaimRepair().Err(); repairErr != nil {
		return roleGrantGuarded, fmt.Errorf("role claim repair: %w", repairErr)
	}
	if failure, failed := registry.RenewalFailedWithin(role, claim.HolderSessionID, liveWindow); failed {
		return roleGrantGuarded, fmt.Errorf("role %s's renewal for %s failed on this listener at %s, inside the %s live window: %v",
			role, claim.HolderSessionID, failure.At.UTC().Format(time.RFC3339), liveWindow, failure.Err)
	}
	return roleTakenFromHolder, nil
}

// roleSupersessionVerdict decides whether a soft claim takes the role from the holder it found,
// for the one route that asks (roleSetHandler). holder is the session the role's claim names,
// neither empty nor the claimant itself; previous is the predecessor the claimant declared,
// already trimmed; claimantInstanceID is the client instance the claimant's request stated, and
// where it stated none the one its own registration carries - the route's single fallback to
// that record, which keeps a client that sends no instance deciding here exactly as it did
// before requests carried one.
//
// A holder the claimant did not name as its predecessor is weighed on its state alone
// (liveSessionEntry with sessionIsLive, its bucket read the stream leader's): anything but live -
// unresponsive past the live window, or gone - and the role is the claimant's to take, which is
// how a relaunched Legion role recovers its own role once its predecessor stopped answering;
// live, it keeps the role.
//
// The declared predecessor is weighed on that same state and on the client instance it belongs
// to, and is read from the bucket stream's leader (bucketSessionEntry, which says why neither a
// cached entry nor a copy's can decide this). Not live, it gives the role up whatever instance it
// ran in. Live, it gives it up only to a claimant session.InstanceMatches accepts, which is its
// own client instance, or a side that carries no id at all - the one of those two arms the route
// logs, and the only reason this function tells them apart. So knowing a live predecessor's
// session id is not enough to take its role out of the client instance that still runs it.
//
// The error is non-nil only with roleHolderUnread, a holderSessionUnread naming the read that
// failed and the session it read. A key the bucket does not hold is that bucket's word that the
// session is gone, not a failure; every other read failure takes nothing from a holder. Both
// reads are bounded by roleHolderReadTimeout within ctx, timed on clk, so the route answers inside
// the budget its own caller holds.
func roleSupersessionVerdict(ctx context.Context, clk clock.Timeouts, sessions *session.SessionRegistry, holder, previous, claimantInstanceID string) (roleSupersession, error) {
	if previous == "" || holder != previous {
		_, _, err := liveSessionEntry(ctx, clk, sessions, holder, sendRequestBound(roleHolderReadTimeout), sessionIsLive, sessions.RefreshFromLeader)
		switch {
		case errors.Is(err, nats.ErrKeyNotFound):
			return roleTakenFromHolder, nil
		case err != nil:
			return roleHolderUnread, &holderSessionUnread{read: "read role holder liveness", holder: holder, err: err}
		default:
			return roleStaysWithHolder, nil
		}
	}
	predecessor, err := bucketSessionEntry(ctx, clk, sessions, holder, sendRequestBound(roleHolderReadTimeout))
	switch {
	case errors.Is(err, nats.ErrKeyNotFound):
		return roleTakenFromHolder, nil
	case err != nil:
		return roleHolderUnread, &holderSessionUnread{read: "read role predecessor registration", holder: holder, err: err}
	case !sessionIsLive(sessions.EntryState(predecessor)):
		return roleTakenFromHolder, nil
	case !session.InstanceMatches(predecessor.ClientInstanceID, claimantInstanceID):
		return roleStaysWithHolder, nil
	case predecessor.ClientInstanceID == "" || claimantInstanceID == "":
		return roleTakenFromUnidentifiedPredecessor, nil
	default:
		return roleTakenFromHolder, nil
	}
}

// holderSessionUnread is a soft claim's read of the session its standing claim names that did not
// answer (roleSupersessionVerdict): the holder's liveness, or the declared predecessor's
// registration. Its text is read's words and the read's own error, which names holder, the
// session read, so an edge answer gives it in the listener's own words (edgeScope.unresolved).
type holderSessionUnread struct {
	read   string
	holder string
	err    error
}

func (e *holderSessionUnread) Error() string { return e.read + ": " + e.err.Error() }

func (e *holderSessionUnread) Unwrap() error { return e.err }

// notGone is the state test of every caller that may act on a session that stopped answering as
// it acts on one that answers: a session-addressed send, an agent delivery, both reapers
// (sessionMayBeLive) and a session lookup asked for the unresponsive ones
// (include=unresponsive). A session within the gone horizon of its last registration is
// unresponsive, not dead: it keeps its claims, its messages are stored for it, and no
// replacement is started for it, so only session.Gone is an absence these callers may act on.
func notGone(state session.State) bool { return state != session.Gone }

// sessionIsLive is the state test of the decisions that may act only on a session that is
// answering now, because each of them waits for that session to answer or moves its role: a soft
// claim weighing the holder it found and the predecessor it was given (roleSupersessionVerdict);
// a role send's test of whether its first resolution's holder still needs resolving again
// (sendToRole); and GET /v1/registry/<id> asked without include=unresponsive, which answers for
// the live sessions alone. A role-holder resolution asks the same question of its holder, and
// asks it of internal/roles, which reads the holder's state itself (roles.ResolveHolder):
// what says a role reached its holder is the stream's acknowledgement that it stored the forward
// on that holder's agent subject, which the holder reads from its session consumer
// (forwardAndWait), so a role whose holder stopped answering is forwarded nothing. Its message is
// kept on the role's kept lane instead, for the next session that holds the role live within the
// hour - that holder answering again, or a successor - and its claim is kept (roleKeepable); a
// publish with keep: false is refused 404 holder_lapsed with nothing stored.
func sessionIsLive(state session.State) bool { return state == session.Live }

// roleHolderReadTimeout bounds each of the role paths' session-bucket reads, well inside the
// listener's 10 s HTTP write timeout (main.go) and the 10 s JetStream MaxWait the read would
// otherwise wait out, and, as listenerClaimReadTimeout in every build that does not set
// claimReadTimeoutBuild, each claim read the role lane and the kept lane make outside any request
// (roleLaneClaims, readRoleClaimHolder). A resolution's read (roleHolderSessions.Holder,
// roleLaneClaims) is bounded by its caller's context as well, and so ends at the earlier of the
// two; the role lane's resolution holds no deadline of its own, so each of its two reads has the
// whole of its bound.
//
// A role path's read times this bound on the clock of the code that makes it
// (clock.WithShownTimeout, in liveSessionEntry, bucketSessionEntry and each read of its own), so a
// test that asserts the bound moves a clocktest.Fake past it rather than waiting it out:
//   - a route's on listenerDeps.clock: the session routes' reads (sessionEntryHandler,
//     writeSessionRegistration), the claim route's (roleSetHandler's read of its claimant on a
//     cache miss, roleSupersessionVerdict), the role lookup's (roleGetHandler) and a role send's
//     resolutions and confirmations (roleSend, resolveRoleHolderFromLeaders);
//   - the delivery paths' on listenerDeliveryHandlerConfig.clock: the role lane's resolution
//     (roleLaneClaims, roleHolderSessions), a kept-lane handover's resolution and claim read
//     (cachedThenLeaderHolderSessions, readRoleClaimHolder), the takeover passes' session read
//     (sessionLiveNow) and a pass fence's read of the principal each session last registered as
//     (handoverStands, recordedPrincipal);
//   - a Legion hand-off's on legionHandoff.clock: its session read (handOffToLegion);
//   - a reaper's on the clock its caller passes (sessionMayBeLive, roleHolderMayBeLive), which
//     main.go passes as clock.Real.
//
// The claim and successors routes read the principal a session last registered as on
// listenerDeps.clock too (handoverRefusal, handoverSuccessors, recordedPrincipal, under
// handoverReadBound). One read under this bound stays on the real clock, and no fake a test sets
// reaches it: the session list route's, one context.WithTimeout around every read the list makes
// (sessionsHandler).
const roleHolderReadTimeout = 2 * time.Second

// roleHolderReadBound is the bound of a read under roleHolderReadTimeout that no route wraps, so
// sendRequestBound does not scale it: a reaper's session read (sessionMayBeLive), a Legion
// hand-off's (handOffToLegion), a takeover pass's (sessionLiveNow), and, unless a test build set
// claimReadTimeoutBuild, the claim reads of the role lane (roleLaneClaims.RoleClaim) and of the
// kept lane (readRoleClaimHolder), through listenerClaimReadTimeout. It is roleHolderReadTimeout,
// or storeRequestWait in a test build that set storeRequestWaitBuild (storeRequestWaitOr), so a
// listener process a row starts does not end such a read at 2 s of a loaded machine.
func roleHolderReadBound() time.Duration {
	return storeRequestWaitOr(roleHolderReadTimeout)
}

// claimReadTimeoutBuild is a test build's bound of a read of a role's claim, as time.ParseDuration
// reads it: the reads from the role bucket stream's leader that readRoleClaimHolder makes, the
// session relay's and a kept-lane handover's among them, and the direct gets of the role bucket
// through roleLaneClaims.RoleClaim, the role lane's and the task relay's. The SIGTERM test
// (TestListenerSIGTERMIsAnOrderedShutdown) sets it with -ldflags
// "-X main.claimReadTimeoutBuild=1000h" (heldWindowsListenerBinary), so the session relay's claim
// read that test holds across the signal ends when the shutdown stops the relay and not 2 s into a
// step the test holds, and the role lane's claim reads of the messages the test sends do not end
// 2 s into a step it waits on, however slowly a loaded machine runs the listener; no verdict reads
// the value. It is empty in every other build, and a build that set it to no positive duration
// stops at the start.
var claimReadTimeoutBuild string

// listenerClaimReadTimeout is the bound of a read of a role's claim this binary runs with, through
// readRoleClaimHolder and through roleLaneClaims.RoleClaim: claimReadTimeoutBuild in a test build
// that set it, and otherwise roleHolderReadBound, which is roleHolderReadTimeout in every deployed
// build. No other read takes it.
var listenerClaimReadTimeout = listenerBuildDuration("claimReadTimeoutBuild", claimReadTimeoutBuild, roleHolderReadBound())
