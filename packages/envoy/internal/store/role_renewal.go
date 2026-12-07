// A role claim's renewal: the heartbeat that says its holder's process is still answering for
// the claim, written by the registration every client repeats while it runs (RenewRoleClaims,
// renewRoleClaim), the one test of it every decision that turns on a renewal reads
// (Registry.ClaimRenewedWithin), and this listener's record of the renewals that failed
// (RecordRenewalFailures, RenewalFailedWithin). It is a concern of its own, split from roles.go
// the way interest_writes.go and reaper.go are: nothing here takes a role or gives one away, and
// nothing here reads a session record - a claim's renewal is the holder's own word, and a role
// moves on the claim alone.
//
// The roles a registration renews are the role topics of the interest record its own write
// returned and the roles the role claim copy names for its session, and each is renewed only as
// its own claim record, read for that renewal, says. Neither the record nor the copy decides a
// renewal: a claim the copy lost is renewed from the record, and a claim the copy names that the
// store gives another session, or nobody, is left as the store holds it.

package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
)

// RoleRenewal is what one registration's renewal of its role claims weighed and what it wrote
// (RenewRoleClaims), which the registration route logs at DEBUG and the tests read to tell where
// a renewal took a role from.
type RoleRenewal struct {
	// Set is every role whose claim record the renewal read to renew it, sorted and without
	// repeats: the role topics of the interest record it was given (rolesOfTopics) and the roles
	// the role claim copy names for the session (RolesHeldBy) while that copy can be served
	// (weighedRoles), less the roles its hold refused (RenewRoleClaims' holds).
	Set []string
	// Renewed is the roles of Set whose claim the renewal wrote, sorted. A role of Set it did
	// not renew is one whose claim record names another session, a process this registration is
	// not or a hand-back, one with no claim record at all, one whose write lost its
	// compare-and-swap, and one whose read or write failed, which the error RenewRoleClaims
	// returns beside it names.
	Renewed []string
}

// RenewRoleClaims stamps the moment clientInstanceID's process last answered on every claim
// sessionID holds that names that process (RoleClaim.RenewedAt), which is what makes a claim's
// renewal its holder's heartbeat rather than the instant the role was taken: the listener calls
// it from POST /v1/interests/subscribe, the registration every client repeats while it runs. A
// claim of sessionID that names no process is adopted by the first such registration that
// states a process, and by no registration after its holder has renewed it stating none
// (renewRoleClaim).
//
// The roles it weighs (RoleRenewal.Set) are the role topics of record and the roles the role
// claim copy names for sessionID (RolesHeldBy), sorted and without repeats, and each is renewed
// only as its own claim record, read here, says (renewRoleClaim). record is the interest row the
// registration's own write returned (UpsertPlanned, UpsertWithin), which that write read from
// the bucket and merged with the registration's plan, so this call makes no interest-record read
// of its own and its set does not wait on a cache that has not yet followed the bucket. The
// record is what renews a claim the copy lost, since a grant writes the role's lane topic into
// its holder's record beside the claim (SetRoleWithPrevious). The copy is what renews a claim the
// record does not name: a record this build could not decode, which the registration's write
// replaced with its own topics, or one an earlier build stored without the lane topic. While the
// copy cannot be served (ErrRoleViewNotReady) the set is the record's roles alone, and that is
// no error and no failure: every role there is still decided on its claim record.
//
// A registration that states no process (an empty clientInstanceID) renews the claims of its own
// session that name no process, and adopts none: an absent instance names no process, so it
// matches no claim that names one. Such a renewal also notes on the claim that it was renewed
// by a registration that states no process (RoleClaim.RenewedWithoutProcess), and from then on
// no registration that states a process adopts it: the claim's holder is answering for it, and
// a process that states its instance under the same session id may be a second process that
// resumed that id. A claim nothing has renewed so is adopted by the first registration of its
// session that states a process: a claim standing at a deploy, whose holder's next heartbeat
// adopts it, and a session pod's claim of its launch role, which the pod's role claimer writes
// naming no process for the session the pod's agent registered. That is the one heartbeat in
// which such a claim is open to any process of its session. The renewal that states no process
// is what keeps a claim of an older client renewed while that client runs: without it that renewal
// would age out while the holder is still registering, and POST /v1/roles/set would hand the
// role to a second process claiming it under the same session id, since that route decides a
// claim held under the claimant's own session id on the renewal alone and reads no session
// record (roleOwnSessionVerdict, through Registry.ClaimRenewedWithin).
//
// A hand-back is read off the claim and not out of this registration. A release that hands one
// role back and may not free it marks the claim instead (RoleClaim.HandedBack, written by
// Registry.Remove's release path), and renewRoleClaim renews no marked claim, so that claim's
// renewal lapses and the role claim reaper frees the role at its first pass past the live
// window: one live window plus up to one reap interval, about ten minutes with the shipped
// defaults. The mark is what says the hand-back happened, so the record's topics say only which
// claims to read: a lane topic the hand-back left on the record renews nothing, a registration
// carrying no topic list is no case of its own, and a holder the copy names is renewed whatever
// topics it registers.
//
// Every failure is returned, not raised: a claim read or write that did not answer or failed, a
// record this build cannot read, a key the bus refuses. Each role is attempted whatever the roles
// before it did, and the errors are joined, one per role and each naming its role, so one
// unreadable claim does not cost the session its other renewals. Each failure is also recorded
// against its role and sessionID (RenewalFailedWithin), until a renewal of that role for that
// session writes. The caller is a heartbeat and must not fail over any of them (subscribeHandler
// logs and goes on).
//
// Each bucket call waits no longer than ctx (bus.BoundedOn): the route passes its request's own
// context. A write ctx abandoned may still land after this answer, which is safe - it is
// conditional on the revision it read and renews that claim alone.
//
// holds holds the renewal to a rule of the caller's own, nil for none: cmd/listener's edge
// listener holds a session to the projects of the broker token that registered it, and so holds
// its roles as it holds a new claim (edgeRoleRefusal). A role of the weighed set that holds
// refuses is not renewed. Freeing such a claim is ReleaseRefusedRoleClaims', which the edge asks
// before it registers the session.
func (r *Registry) RenewRoleClaims(ctx context.Context, sessionID, clientInstanceID string, record Interest, holds func(role string) bool) (RoleRenewal, error) {
	// A view that cannot be served leaves the record's roles alone and is no failure of the renewal.
	set, _ := r.weighedRoles(sessionID, record.Topics)
	var renewal RoleRenewal
	var failures []error
	for _, role := range set {
		if holds != nil && !holds(role) {
			continue
		}
		renewal.Set = append(renewal.Set, role)
		renewed, err := r.renewRoleClaim(ctx, role, sessionID, clientInstanceID)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if renewed {
			renewal.Renewed = append(renewal.Renewed, role)
		}
	}
	return renewal, errors.Join(failures...)
}

// ReleaseRefusedRoleClaims frees each claim sessionID holds of a role holds refuses, whatever
// process the claim names (releaseHeldRoleClaim), and answers the roles it freed, sorted; a nil
// holds refuses none, as a nil holds renews every role (RenewRoleClaims). The roles it weighs are
// the role topics of the session's interest row as this registry's copy holds it (Cached) and the
// roles the role claim copy names for the session (weighedRoles), as a renewal's are, so the
// caller hands it nothing of the registry's own. cmd/listener's edge listener asks it at each
// registration, before it registers the session, for the roles of no project of the session's
// token: a role another listener granted the session, or one it held under a token that listed
// more, ends with the registration that may not keep it. Each release is forced and frees the
// claim it read (releaseReadRoleClaim): a claim granted to the session again after that read is
// left standing, as one granted a moment after the delete is, and the next registration's release,
// which reads it, frees it.
//
// A role claim copy that cannot be served (ErrRoleViewNotReady) names no roles, which is not the
// answer that the session holds none, and a claim whose lane topic the row does not carry is then
// in neither source. So a refusal of the copy is answered as a deregistration answers it
// (releaseAllRoleClaims): the roles of the row are released, and then the role bucket itself is
// read (releaseRefusedRoleClaimsByScan) for the roles the row does not name. A role the row named
// was read once already, so the scan leaves it alone, whatever that release did: a grant made
// since that read is the next registration's, as it is where the copy names the role, and a
// release that failed is already the error.
//
// Every release that failed is the error, joined and each naming its role: a claim that could
// not be read or deleted stands, and nothing else frees it while its holder is live (the role
// claim reaper keeps an unmarked claim of a live holder), so the caller refuses the
// registration rather than serve a session that still holds another project's role. A claim of
// another session and a role no record claims are none of its business, and neither is an error.
// Each bucket call waits no longer than ctx (bus.BoundedOn; bus.Bounded for the fallback scan).
func (r *Registry) ReleaseRefusedRoleClaims(ctx context.Context, sessionID string, holds func(role string) bool) ([]string, error) {
	if holds == nil {
		return nil, nil
	}
	var topics []string
	if row, ok := r.Cached(sessionID); ok {
		topics = row.Topics
	}
	set, viewErr := r.weighedRoles(sessionID, topics)
	var weighed, released []string
	var failures []error
	for _, role := range set {
		if holds(role) {
			continue
		}
		weighed = append(weighed, role)
		freed, err := r.releaseHeldRoleClaim(ctx, sessionID, role)
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if freed {
			released = append(released, role)
		}
	}
	// weighedRoles returns only RolesHeldBy's refusal, so any refusal is the copy that could not
	// say which roles the session holds, and the scan is its answer.
	if viewErr != nil {
		scanned, err := r.releaseRefusedRoleClaimsByScan(ctx, sessionID, holds, weighed, viewErr)
		released = append(released, scanned...)
		failures = append(failures, err)
		slices.Sort(released)
		released = slices.Compact(released)
	}
	return released, errors.Join(failures...)
}

// releaseRefusedRoleClaimsByScan is ReleaseRefusedRoleClaims' fallback while the role claim copy
// cannot be served (viewErr, which the one INFO line it writes carries, as
// releaseAllRoleClaimsByScan's does): every claim of sessionID the role bucket holds of a role
// holds refuses, read from one scan of the bucket (roleClaimsUntil, bounded by ctx), is freed from
// the record the scan delivered (releaseReadRoleClaim, forced as releaseHeldRoleClaim forces it),
// and the roles freed are answered. A role of weighed, which the caller's release of the row's
// roles read already, is left alone: reading it again here would take a grant made since that
// read for the claim this release read, and free it. A key the bus refuses and a record no build
// can decode name no holder, and are left as they stand: the copy decodes each record it holds,
// so neither is a claim a servable copy would have named either. A listing that did not answer
// and a release that failed are the error, each naming what failed, and the caller refuses the
// registration.
func (r *Registry) releaseRefusedRoleClaimsByScan(ctx context.Context, sessionID string, holds func(role string) bool, weighed []string, viewErr error) ([]string, error) {
	r.logger().Info("role registry fell back to a scan of the role bucket to release a session's claims of roles it may not hold; its claim view cannot be served",
		slog.String("session_id", sessionID),
		slog.String("reason", viewErr.Error()),
	)
	claims, answered, err := bus.Bounded(ctx, r.roles().Conn(), func() ([]scannedRoleClaim, error) { return r.roleClaimsUntil(ctx) })
	if !answered || err != nil {
		return nil, fmt.Errorf("list the role bucket's keys to release %s's claims of roles it may not hold: %w", sessionID, err)
	}
	var released []string
	var failures []error
	for _, scanned := range claims {
		if scanned.Err != nil || scanned.Claim.HolderSessionID != sessionID || holds(scanned.Role) || slices.Contains(weighed, scanned.Role) || r.roles().RefusesRead(scanned.Role) != nil {
			continue
		}
		stands, err := r.releaseReadRoleClaim(ctx, sessionID, scanned.Role, scanned.Claim, RoleReleaseAuthority{Force: true})
		if err != nil {
			failures = append(failures, err)
			continue
		}
		if !stands {
			released = append(released, scanned.Role)
		}
	}
	return released, errors.Join(failures...)
}

// releaseHeldRoleClaim frees role's claim when it names sessionID, whatever process it names, and
// reports whether it freed it: the release of a refused role (ReleaseRefusedRoleClaims), which
// the registration of that very session asks for, so the process a claim names does not decide
// it as it decides a hand-back (RoleReleaseAuthority.Force). A claim of another session, a role no
// record claims and a claim granted since the read, to another or to this session again
// (RoleClaim.sameGrant), are none of its business, and none is an error. A claim it could not
// read is: nothing can say it is not the session's.
func (r *Registry) releaseHeldRoleClaim(ctx context.Context, sessionID, role string) (bool, error) {
	claim, err := r.RoleClaim(ctx, role)
	if err != nil {
		return false, fmt.Errorf("read role %s's claim to release it from %s: %w", role, sessionID, err)
	}
	if claim.Revision == 0 || claim.HolderSessionID != sessionID {
		return false, nil
	}
	stands, err := r.releaseReadRoleClaim(ctx, sessionID, role, claim, RoleReleaseAuthority{Force: true})
	if err != nil {
		return false, err
	}
	return !stands, nil
}

// weighedRoles is the roles an act on sessionID's claims weighs: the role topics of topics, an
// interest record's (rolesOfTopics), and the roles the role claim view names for sessionID
// (RolesHeldBy), sorted and without repeats. It reads nothing from either bucket. Each source only
// names a claim to read, and the claim records decide every role of the set.
//
// A view that cannot be served (ErrRoleViewNotReady) names no roles, so the set is the record's
// roles alone, and the view's refusal is returned beside it. A renewal weighs that set and reads
// the refusal as no error (RenewRoleClaims, RecordRenewalFailures). A deregistration releases
// that set and then falls back to the scan of the bucket the refusal calls for
// (releaseAllRoleClaims), since a set without the view's roles is not every claim the session
// holds.
func (r *Registry) weighedRoles(sessionID string, topics []string) ([]string, error) {
	roles := rolesOfTopics(topics)
	held, err := r.RolesHeldBy(sessionID)
	if err != nil {
		return roles, err
	}
	roles = append(roles, held...)
	slices.Sort(roles)
	return slices.Compact(roles), nil
}

// rolesOfTopics is the roles whose lane topics topics names (roleOfTopic), sorted and without
// repeats: the roles an interest record says its session was given, since a grant writes the
// role's lane topic into its holder's record beside the claim (SetRoleWithPrevious). It is the
// one reading of a record's roles, so every act that takes roles from an interest record reads
// them the same way.
func rolesOfTopics(topics []string) []string {
	var roles []string
	for _, topic := range topics {
		if role, ok := roleOfTopic(topic); ok {
			roles = append(roles, role)
		}
	}
	slices.Sort(roles)
	return slices.Compact(roles)
}

// roleOfTopic is the claim key of the role whose lane topic (contracts.RoleTopicPrefix) topic is,
// and false for a topic that is not a role lane's. The lane is read in either form: the new form
// names a project before the role (contracts.RoleSubject) and is keyed as a claim of that name is
// (RoleClaimKeyOf), so a free-form role under a project key reads as that project's own claim;
// its old form (contracts.LegacyTwin) is the role's lane as a record of the old form holds it,
// which is also how a lane under every project (`*`) reads. A lane topic whose role is empty, or
// holds a subscription wildcard (* or >), names no one role and answers false too. It is the one
// reading of a topic's role, so a release of named topics (releaseRoleClaims) and a record's roles
// (rolesOfTopics) read a topic the same way.
func roleOfTopic(topic string) (string, bool) {
	if lane, found := strings.CutPrefix(topic, contracts.RoleTopicPrefix); found && !strings.ContainsAny(lane, "*>") {
		if _, _, legacy := contracts.CanonicalRole(lane); !legacy {
			return RoleClaimKeyOf(lane), true
		}
	}
	if twin, ok := contracts.LegacyTwin(topic); ok {
		topic = twin
	}
	role, ok := strings.CutPrefix(topic, contracts.RoleTopicPrefix)
	if !ok || role == "" || strings.ContainsAny(role, "*>") {
		return "", false
	}
	return role, true
}

// renewRoleClaim writes role's claim back with its renewal moved to now, conditional on the very
// revision this call read it at, and only while the stored claim still names sessionID as its
// holder and the process it names answers to clientInstanceID. It reports whether it wrote. Which
// roles it is asked about is RenewRoleClaims' set, from the registration's interest record and
// the role claim copy; whether one is renewed is this read of its record alone. A registration
// that states a process renews the claim naming that very process (RoleClaim.HeldByProcess), and
// adopts one naming none by writing its instance in, while no registration that states no
// process has renewed it (RoleClaim.RenewedWithoutProcess): the first registration of its
// session after it was written, after which every renewal takes the first arm. A registration
// that states no process renews the claims of its session that name none, leaving them naming
// none and noting that renewal, and matches no claim that names one - an absent instance names
// no process, so it can neither be a holder's heartbeat nor adopt what another process holds.
// Once its holder has renewed a claim that names no process so, a registration that states a
// process is no longer the claim's first heartbeat: it may be a second process that resumed the
// session's id while the holder still answers, and it leaves the claim as it stands.
//
// A claim marked handed back (RoleClaim.HandedBack) is renewed by nobody, its own process
// included: the mark is the release's word that the holder gave the role up, so the claim ages
// out and the role claim reaper frees the role one live window and up to one reap interval
// later. A claim naming another session or another process is left exactly as it stands - the
// renewal is the holder's own heartbeat, and no other process's heartbeat may move it - and so
// is a role with no claim record at all, which the read answers as a zero claim and so a zero
// revision (RoleClaim).
//
// Only RenewedAt, on adoption ClientInstanceID, and on a renewal that states no process
// RenewedWithoutProcess, are written: HolderSessionID, ClaimedAt, PreviousSessionID and GrantID
// are the claim's own provenance and are carried over untouched, so a renewal never re-dates a
// claim, rewrites who took it from whom, or reads as a grant of its own to a hand-back that read
// the claim before it (Registry.markRoleClaimHandedBack). A claim with no grant id, which an
// earlier build wrote, keeps none.
//
// A lost compare-and-swap (bus.IsCASConflict for the wrong last sequence, nats.ErrKeyNotFound for
// a claim deleted in between) means another claim landed after this call read the record. The
// renewal is dropped and logged, never read again and retried: the record is now another
// claimant's, and a renewal retried into it would stamp this process's heartbeat on a claim it
// does not hold. The next registration renews the claim that stands, if it is still this
// session's. That is what this write says by allowing one attempt of writeRoleClaim, the loop
// the release's delete and the hand-back's mark send their writes through, where each of those
// reads a lost race as a record to weigh again.
//
// A read of the claim that did not answer or failed - ErrMalformedRoleClaim and a key the bus
// refuses included - and a write that did not answer or failed are this renewal's failures: each
// is returned naming role and recorded against role and sessionID (renewalFailures.record),
// since such a claim may be sessionID's and is then not renewed. A lost compare-and-swap, a claim
// of another session or process, a handed-back claim and a role with no claim record are none:
// the record said what stands, and nothing of sessionID's went unrenewed. A write that landed
// clears the record of role for sessionID (renewalFailures.clear).
func (r *Registry) renewRoleClaim(ctx context.Context, role, sessionID, clientInstanceID string) (bool, error) {
	key := renewalFailureKey{role: role, sessionID: sessionID}
	claim, err := r.RoleClaim(ctx, role)
	if err != nil {
		err = fmt.Errorf("renew role %s's claim held by %s: %w", role, sessionID, err)
		r.renewalFailures.record(r.now(), key, err)
		return false, err
	}
	outcome, _, err := r.writeRoleClaim(ctx, claim, roleClaimWrite{
		role:     role,
		attempts: 1,
		writes: func(claim RoleClaim) bool {
			if claim.HolderSessionID != sessionID || claim.HandedBack {
				return false
			}
			if claim.ClientInstanceID == "" {
				return clientInstanceID == "" || !claim.RenewedWithoutProcess
			}
			return claim.HeldByProcess(clientInstanceID)
		},
		send: func(claim RoleClaim) (uint64, error) {
			renewed := claim
			renewed.ClientInstanceID = clientInstanceID
			renewed.RenewedWithoutProcess = clientInstanceID == ""
			renewed.RenewedAt = r.now().UnixMilli()
			data, err := encodeRoleClaim(renewed)
			if err != nil {
				return 0, err
			}
			return r.roles().Update(role, data, claim.Revision)
		},
		landed: func(_ RoleClaim, revision, epoch uint64) { r.setOwnRoleHolder(role, sessionID, revision, epoch) },
	})
	switch {
	case err != nil:
		err = fmt.Errorf("renew role %s's claim held by %s: %w", role, sessionID, err)
		r.renewalFailures.record(r.now(), key, err)
		return false, err
	case outcome == roleClaimWriteLanded:
		r.renewalFailures.clear(key)
		return true, nil
	case outcome == roleClaimWriteRaced, outcome == roleClaimWriteMissing:
		r.logger().Info("registry dropped a role claim renewal a claim landed under",
			slog.String("role", role),
			slog.String("session_id", sessionID),
			slog.String("client_instance_id", clientInstanceID),
			slog.Uint64("read_revision", claim.Revision),
		)
	}
	return false, nil
}

// ClaimRenewedWithin reports whether claim's holder answered for it less than liveWindow ago
// (RoleClaim.LastAnsweredAt), as of this registry's clock. It is the one test of a claim's
// renewal, and every decision that turns on one reads it through this method - this registry's
// own role claim reaper (ReapRoleClaims) and POST /v1/roles/set weighing a claim held under the
// claimant's own session id - so the sweep and the route can never disagree over which claims a
// holder still renews, nor over the instant they weigh them at: there is one clock, this
// registry's, which a test moves (WithClock) and both readings then move with.
//
// A liveWindow of zero is a caller that configured no live window, and keeps nothing; so is a
// claim that carries neither a renewal nor a claim time, whose renewal is older than any window.
// A claim an earlier build wrote carries no renewal and is weighed at the moment it was claimed,
// which LastAnsweredAt says: it is renewed while that moment is inside the window, and stale
// once it is older.
func (r *Registry) ClaimRenewedWithin(claim RoleClaim, liveWindow time.Duration) bool {
	return liveWindow > 0 && r.now().Sub(time.UnixMilli(claim.LastAnsweredAt())) < liveWindow
}

// RenewalFailure is one renewal of a role's claim for one holder session that failed, as this
// registry recorded it (RenewalFailedWithin).
type RenewalFailure struct {
	// At is when the failure was recorded, on the registry's clock (WithClock).
	At time.Time
	// Err is the failure, naming the role and the session: the renewal's own read or write
	// (renewRoleClaim), or the registration's store work that failed before its renewal could
	// run (RecordRenewalFailures).
	Err error
}

// renewalFailureKey names the renewal a failure is recorded against: one role's claim, for one
// holder session.
type renewalFailureKey struct {
	role      string
	sessionID string
}

// renewalFailures is this registry's record of the renewals that failed, keyed by role and
// holder session: the one place that says a claim this listener should have renewed may have
// gone unrenewed, since the claim record itself cannot say a heartbeat was missed. It is in
// memory and this listener's own: another listener's failures are not in it, and a restart
// forgets them, as it forgets the registrations behind them. Its mutex is its own and not
// holdersMu, since nothing in it is the claim copy's, and every caller reads the copy before it
// takes this lock and never under it.
type renewalFailures struct {
	mu      sync.Mutex
	entries map[renewalFailureKey]RenewalFailure
}

// record records err against key at now, in place of any earlier failure of that key.
func (f *renewalFailures) record(now time.Time, key renewalFailureKey, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.entries == nil {
		f.entries = map[renewalFailureKey]RenewalFailure{}
	}
	f.entries[key] = RenewalFailure{At: now, Err: err}
}

// clear removes key's failure.
func (f *renewalFailures) clear(key renewalFailureKey) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, key)
}

// get answers key's failure, if one is recorded.
func (f *renewalFailures) get(key renewalFailureKey) (RenewalFailure, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	failure, ok := f.entries[key]
	return failure, ok
}

// prune removes every entry window old or older as of now: such an entry is outside the window
// RenewalFailedWithin reads it in, so no reader at that window can be answered with it. The role
// claim reaper's pass calls it (ReapRoleClaims), the one caller handed the deployment's live
// window. An entry that passes the window between two passes only takes memory until the next,
// since RenewalFailedWithin answers none older than the window it is asked about.
func (f *renewalFailures) prune(now time.Time, window time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	maps.DeleteFunc(f.entries, func(_ renewalFailureKey, failure RenewalFailure) bool {
		return now.Sub(failure.At) >= window
	})
}

// RecordRenewalFailures records cause as a renewal failure of every role sessionID may hold, for a
// registration that failed before its renewal could run: at its store work (the interest record's
// read or write, or the session entry's write), or at a consumer call that failed because NATS is
// reconnecting (cmd/listener's deliveryRefusal.unanswered). Such a registration renews nothing, so
// every claim it would have renewed goes unrenewed as surely as one whose own read failed. The
// roles are the ones the renewal would have weighed but for the record it never got
// (weighedRoles): the role claim copy's for sessionID while it can be served, and the role topics
// of the session's cached interest row (Cached), so a role the copy lost still gets its record
// when the registration's own read of the interest record is what failed. It reads nothing from
// either bucket, since the bus it would read is the one that just failed the registration.
func (r *Registry) RecordRenewalFailures(sessionID string, cause error) {
	var topics []string
	if row, ok := r.Cached(sessionID); ok {
		topics = row.Topics
	}
	roles, _ := r.weighedRoles(sessionID, topics)
	for _, role := range roles {
		r.renewalFailures.record(r.now(), renewalFailureKey{role: role, sessionID: sessionID},
			fmt.Errorf("renew role %s's claim held by %s: the registration failed before its renewal: %w", role, sessionID, cause))
	}
}

// RenewalFailedWithin answers the failure this registry recorded of a renewal of role's claim for
// sessionID, when it was recorded less than window ago on the registry's clock, and false when no
// failure was or the last one is older. A renewal of that claim for that session that wrote clears
// it, so a true answer is a claim this listener should have renewed and has not renewed since.
// POST /v1/roles/set's grant guard reads it (cmd/listener's roleOwnSessionVerdict), and refuses a
// second process of the session the role for as long as it answers true.
//
// This is the one place that says how long the record stands, and every reader points here. The
// record is kept by role and session, not by process, so only a renewal that writes the claim
// clears it. A failure of the process the claim names is cleared by that process's next
// registration that renews the claim. A failure another process of the session recorded is under
// the same key, though: a restarted process whose registration or claim read failed while the
// claim still names the process before it, which has stopped. No renewal of that claim can land -
// its own process no longer registers, and no other process's renewal writes it - so nothing
// clears that record, and it answers until window has passed since the last failure, whatever
// the session's later registrations do. A window of zero answers false, as ClaimRenewedWithin
// keeps nothing at a zero window.
func (r *Registry) RenewalFailedWithin(role, sessionID string, window time.Duration) (RenewalFailure, bool) {
	failure, ok := r.renewalFailures.get(renewalFailureKey{role: role, sessionID: sessionID})
	if !ok || r.now().Sub(failure.At) >= window {
		return RenewalFailure{}, false
	}
	return failure, true
}
