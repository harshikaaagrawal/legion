package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/id"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/logging"
	"github.com/sjawhar/envoy/internal/roles"
	"github.com/sjawhar/envoy/internal/session"
	"github.com/sjawhar/envoy/internal/store"
	"github.com/sjawhar/envoy/listenerwire"
)

type streamInfoLookup interface {
	StreamInfo(stream string, opts ...nats.JSOpt) (*nats.StreamInfo, error)
}

// optedOutOfHandoff reports whether body carried "handoff": false
// (listenerwire.MessageBody.Handoff), which keeps its message from being handed to a stopped
// Legion agent's daemon (handOffToLegion).
func optedOutOfHandoff(body listenerwire.MessageBody) bool {
	return body.Handoff != nil && !*body.Handoff
}

// noLiveSession is the refusal body for sessionID in state, with the last registration the
// registry can still name for it (lastSeenOf). When it can name none the text says so after the
// kept prefix, because the two cases call for different acts and a missing field names neither:
// a session this listener watched reach the gone horizon is dead, while one it has no record and
// no remembered registration for — the state a restart leaves, and the state of an id that never
// registered here — may be alive on another listener (dispatch://INFRA-392, A6).
func noLiveSession(sessions *session.SessionRegistry, sessionID string, entry session.SessionEntry, state session.State) listenerwire.NoLiveSessionRefusal {
	refusal := listenerwire.NoLiveSessionRefusal{
		Error:    contracts.NoLiveSession + " " + sessionID,
		State:    state,
		LastSeen: lastSeenOf(sessions, sessionID, entry),
	}
	if refusal.LastSeen == 0 {
		refusal.Error += "; this listener does not know when it last registered"
	}
	return refusal
}

// lastSeenOf is the last registration this listener can still name for sessionID: the record's
// own when one stands, else the final heartbeat the registry remembers for a session whose
// record has gone (session.SessionRegistry.LastSeen), else zero, which every caller reads as
// "not known". Both a refused send and a role whose holder lapsed report it, so a caller told a
// session is not answering can say how long it has been so.
func lastSeenOf(sessions *session.SessionRegistry, sessionID string, entry session.SessionEntry) int64 {
	if entry.UpdatedAt != 0 {
		return entry.UpdatedAt
	}
	return sessions.LastSeen(sessionID)
}

// roleSetResponse is POST /v1/roles/set's answer to a claim that landed: the claimant's interest
// record, and a warning when the claim named its role in the old form, its name alone, which names
// the new form, the project first (store.Registry.ClaimedRole).
type roleSetResponse struct {
	store.Interest
	Warnings []string `json:"warnings,omitempty"`
}

const unwiredRepositoryWarningTimeout = 750 * time.Millisecond

// hasCapability reports whether capabilities includes value. The Dispatch
// server (packages/envoy/internal/dispatch/api) has its own copy of this
// same check; the two packages communicate over HTTP, not a shared Go
// import, so there is one definition per side of that boundary rather than
// one shared helper.
func hasCapability(capabilities []string, value string) bool {
	for _, capability := range capabilities {
		if capability == value {
			return true
		}
	}
	return false
}

// frameDeliveryMode reads the canonical delivery mode from a targeted Dispatch frame's
// payload the same way the receiving client reads it: an exact, case-sensitive "delivery" key
// at the top level and an exact, case-sensitive "mode" key inside it. The receiving client
// (packages/envoy-client/src/delivery.ts's parseDispatchFrame) gets there via JSON.parse plus
// plain object property access, which is exact and case-sensitive in JavaScript; the wire key
// is fixed lower-case ("delivery") in packages/contracts/src/dispatch-api.ts. Decoding straight
// into a Go struct would be a *second, more lenient* reader of the same bytes:
// encoding/json matches JSON object keys case-insensitively when no exact match exists, so a
// payload carrying both the receiver's exact "delivery" key and a same-key-different-case
// sibling like "Delivery" could make that lenient decode read the sibling's mode while the
// receiver executes the exact key's -- guard and receiver disagreeing about what is being
// sent. This function never resolves that disagreement; it refuses to guess.
//
// The return is a genuine tri-state, distinguished by type, not by string emptiness (an empty
// mode string can never again mean two different things):
//
//   - No "delivery" key at all (nil payload, unparseable JSON, or a parsed object missing the
//     exact key): mode="", err=nil. This is an ordinary, untagged send -- exactly like an
//     interest-topic publish or role forward -- and stays unguarded, because there is no
//     "delivery" key for the receiver to see either.
//   - "delivery" is present (the exact key exists) but its mode cannot be determined
//     unambiguously as a single non-empty string -- delivery is not an object, has no "mode"
//     key, "mode" is not a JSON string, "mode" is an empty string, or a same-key-different-
//     case sibling exists for "delivery" or "mode": mode="", err!=nil. The caller must refuse
//     the send outright. A malformed or unreadable targeted frame is never treated as if it
//     were untagged: presence of the exact "delivery" key is itself a claim that this send is
//     targeted, and an unreadable claim is refused, not waved through.
//   - "delivery" is present and its mode reads unambiguously as one of the three delivery
//     modes: mode=<that string>, err=nil.
//   - "delivery" is present and its mode reads unambiguously as something else: mode="",
//     err!=nil, refused like any other unreadable claim. Waving it through on the grounds that
//     the capability check behind it would refuse a mode no session advertises does not hold:
//     `capabilities` is an open list from the registry, so a session that advertises a
//     bogus string is exactly what makes that argument fail. The Dispatch server's
//     `validDelivery` already refuses the same set at its own boundary; this is the listener's.
func frameDeliveryMode(payload *string) (mode string, err error) {
	if payload == nil {
		return "", nil
	}
	var top map[string]json.RawMessage
	if unmarshalErr := json.Unmarshal([]byte(*payload), &top); unmarshalErr != nil {
		return "", nil
	}
	deliveryRaw, hasDelivery := top["delivery"]
	if !hasDelivery {
		return "", nil
	}
	if hasCaseVariantSibling(top, "delivery") {
		return "", fmt.Errorf("delivery key has an ambiguous case-variant sibling")
	}
	var delivery map[string]json.RawMessage
	if unmarshalErr := json.Unmarshal(deliveryRaw, &delivery); unmarshalErr != nil {
		return "", fmt.Errorf("delivery is present but not a JSON object: %w", unmarshalErr)
	}
	if hasCaseVariantSibling(delivery, "mode") {
		return "", fmt.Errorf("delivery.mode key has an ambiguous case-variant sibling")
	}
	modeRaw, hasMode := delivery["mode"]
	if !hasMode {
		return "", fmt.Errorf("delivery is present but has no mode")
	}
	if unmarshalErr := json.Unmarshal(modeRaw, &mode); unmarshalErr != nil {
		return "", fmt.Errorf("delivery.mode is present but not a JSON string: %w", unmarshalErr)
	}
	if mode == "" {
		return "", fmt.Errorf("delivery.mode is present but empty")
	}
	if !isDeliveryMode(mode) {
		return "", fmt.Errorf("delivery.mode %q is not a delivery mode", mode)
	}
	return mode, nil
}

// payloadDeliveryMode is frameDeliveryMode of payload, none when it is empty.
func payloadDeliveryMode(payload string) (mode string, err error) {
	var framed *string
	if payload != "" {
		framed = &payload
	}
	return frameDeliveryMode(framed)
}

// isDeliveryMode reports whether value is one of the three targeted-delivery modes. The list is
// DELIVERY_CAPABILITIES in packages/contracts/src/dispatch-api.ts, spelled here as the Dispatch
// server spells it in its own `validDelivery`: the two sides talk over HTTP, not a shared Go
// import.
func isDeliveryMode(value string) bool {
	return value == "aside" || value == "btw" || value == "steer"
}

// hasCaseVariantSibling reports whether keys contains some key that case-insensitively, but
// not exactly, matches exact -- a same-field claim under a different spelling that an
// exact-match reader (this guard, or the JavaScript receiver's plain property access) would
// never see, but a case-insensitive one (Go's struct unmarshal, if used here) could.
func hasCaseVariantSibling(keys map[string]json.RawMessage, exact string) bool {
	for key := range keys {
		if key != exact && strings.EqualFold(key, exact) {
			return true
		}
	}
	return false
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeJSONError(w http.ResponseWriter, status int, message string, expected ...string) {
	writeJSON(w, status, listenerwire.APIError{Error: message, Expected: expected})
}

// listRefillingCode, listRefillingMessage and listRefillingRetryAfter are the refilling answer of
// the two list routes (writeListRefilling).
const (
	listRefillingCode       = "refilling"
	listRefillingMessage    = "envoy: the agent list is refilling; try again in a moment"
	listRefillingRetryAfter = "5"
)

// writeListRefilling answers a list read (GET /v1/sessions, GET /v1/interests/) whose cache copy
// cannot be served (kvwatch.ErrRefilling): it has not completed a read of its bucket yet, or has
// not followed the bucket for longer than the stale bound. A 503 with Retry-After and the
// refilling code, never a list: a list from that copy could be missing a live agent, and a caller
// would take the missing row for an absent agent. The /v1 start gate answers the same while no
// copy has been read at all.
func writeListRefilling(w http.ResponseWriter) {
	w.Header().Set("Retry-After", listRefillingRetryAfter)
	writeJSON(w, http.StatusServiceUnavailable, listenerwire.APIError{Error: listRefillingMessage, Code: listRefillingCode})
}

// writeNATSError answers a request NATS did not serve. What NATS refuses however often it is sent
// (bus.ErrRefused) is the caller's own input, so it is answered naming why: a message too large to
// take whole, or a session id or role whose KV key would make a subject too long (bus.ErrTooLarge),
// is a 413, and any other refusal, a topic or key NATS does not accept in a subject
// (bus.ErrInvalidSubject) or a key outside nats.go's key alphabet (bus.ErrInvalidKey: `ses:bad`), a
// 400. A write that lost its compare-and-set to other listeners' writes on every attempt and ends
// as session.ErrWriteConflict, or as the interest writer's own give-up,
// store.ErrInterestTopicsNotMerged or store.ErrInterestTopicsNotRemoved, wrote nothing and is a
// 503 with Retry-After: 1, whatever status the caller names, whose message is busUnansweredPrefix
// followed by err. Deployed envoy-client reads a 503 as the bus not answering only when its error
// opens with that prefix (isBusUnanswered, packages/envoy-client/src/transport.ts), and any other
// 503 of a registration, but the edge's repositories_unknown (github_withheld), as a refusal that
// left the session no consumer (refusalKind, packages/envoy-client/src/inbound-outage.ts), which a
// write another writer beat is not. A message the caller already opened with busUnansweredPrefix
// (writeBusUnavailable) is kept whole. Any other failure is status with message. It returns the
// status it wrote: a caller that also records the answer (requestRecord, request_record.go) reads
// this one classification back instead of repeating it, so no record can disagree with the
// response that was sent.
func writeNATSError(w http.ResponseWriter, err error, status int, message string) int {
	switch {
	case errors.Is(err, bus.ErrTooLarge):
		status, message = http.StatusRequestEntityTooLarge, err.Error()
	case errors.Is(err, bus.ErrRefused):
		status, message = http.StatusBadRequest, err.Error()
	case errors.Is(err, session.ErrWriteConflict), errors.Is(err, store.ErrInterestTopicsNotMerged),
		errors.Is(err, store.ErrInterestTopicsNotRemoved):
		w.Header().Set("Retry-After", "1")
		status = http.StatusServiceUnavailable
		if !strings.HasPrefix(message, busUnansweredPrefix) {
			message = fmt.Sprintf("%s: %s", busUnansweredPrefix, err)
		}
	}
	writeJSONError(w, status, message)
	return status
}

// busUnansweredPrefix opens the body of every answer this listener gives a request the message bus
// did not answer, so one string matches in a test and in a deployed log filter. It is deliberately
// distinct from the starting gate's "service starting" 503 (main.go): that one says this listener
// is not ready yet and the same request will be served here in a moment, this one says the bus
// itself did not answer, and the two ask the caller for different actions. The literal is
// packages/contracts's BUS_UNANSWERED_PREFIX, generated into Go as contracts.BusUnansweredPrefix,
// which envoy-client's isBusUnanswered reads to tell this 503 from any other.
const busUnansweredPrefix = contracts.BusUnansweredPrefix

// publishDeniedPrefix opens the body of every answer this listener gives a publish the NATS server
// refused under its connection's own publish permissions, so one string matches in a test, in a
// deployed log filter and in the Legion daemon, whose notify.HTTPPublisher finishes a notice on a
// 403 whose error opens with its copy of this string (publishDeniedPrefix,
// packages/daemon/internal/notify/notify.go). Rewording it turns that denial back into a notice the
// daemon retries without a cap, holding the architect's later notices behind it. It is
// deliberately not busUnansweredPrefix: the bus answered this publish, and answered it with a
// denial, so "the message bus did not answer" would be false of it, and the operator reading it
// would go looking for an outage instead of for the grant that forbids the subject.
const publishDeniedPrefix = "envoy: the message bus denied the publish under this listener's own permissions"

// streamFullPrefix opens the body of every answer this listener gives a send or publish the stream
// refused because it holds its byte limit (bus.ErrStreamFull: ENVOY_STREAM_MAX_BYTES with
// DiscardNew), so one string matches in a test and in a deployed log filter. It is deliberately not
// busUnansweredPrefix: the bus answered, that the stream is full, so "the message bus did not
// answer" would send an operator looking for an outage instead of at the stream's size. Unlike a
// denial it is worth retrying: the stream takes the same message once age or an operator has made
// room.
const streamFullPrefix = "envoy: the message bus refused the message because its stream is full"

// storedCopyUnreadablePrefix opens the body of the 503 a send, a topic publish or a role send is
// answered when the stream already knows the message's id and the listener read no stored copy to
// answer (errStoredCopyUnread names the cases). One string, so it matches in a test and in a
// deployed log filter. It says only what was seen: the copy may be stored yet, or gone, deleted or
// aged out while the stream still remembers its id. It is deliberately not busUnansweredPrefix:
// the bus answered the publish, and the read may have been answered too, with a denial or a
// message that is not the copy. The route answers no envelope and asks for the same request
// again, which gets the copy once it can be read.
const storedCopyUnreadablePrefix = "envoy: the stream already knows this message's id, and no stored copy of it was read"

// lateFrameUnsettledPrefix starts a retryable 503 when the listener cannot confirm delivery
// of a late role forward. The reason names the failed operation or the conflicting message.
const lateFrameUnsettledPrefix = "envoy: delivery of the late role forward could not be confirmed"

// earlierAttemptInProcessPrefix opens the body of the 503 a send or publish gets when its request
// ended while the stream was still storing an earlier publish under the same message id
// (errEarlierAttemptInProcess): an earlier attempt of the same message, this sender's or another
// listener's. It is deliberately not busUnansweredPrefix: the bus answered, that the earlier
// attempt is in process, and the stream may store it yet, so the answer carries
// listenerwire.CodeMaybeStored and the sender reads it as a send that may have landed.
const earlierAttemptInProcessPrefix = "envoy: an earlier attempt of this message is still being stored"

// notSentPrefix opens the body of the 503 a send or publish gets when the bus refused its message
// before it sent anything, because the deployed stream does not capture a topic this build stores,
// as a read of its subjects made for the publish confirms (bus.ErrSubjectNotDeployed): a hub
// move's quiesce, or an operator's edit of the subjects. It is deliberately not
// busUnansweredPrefix: the bus was never asked, so "the message bus did not answer" would send an
// operator looking for an outage, and a sender could not tell it from a 5xx after which the
// message may have arrived. It is contracts.MessageNotSentPrefix, which envoy-client's transport
// reads as a message nothing stored, so its sender may send it again once the stream captures the
// topic.
const notSentPrefix = contracts.MessageNotSentPrefix

// grantGuardPrefix opens the error of the answer POST /v1/roles/set gives a soft claim the grant
// guard refused (roleGrantGuarded): a role held under the claimant's own session id whose renewal
// is older than the live window, while the role claim copy's last whole read is past its repair
// bound or none has completed, or while this listener's own renewal of that claim failed inside
// the window (roleOwnSessionVerdict). The error after it names which of the two refused. One
// string, so it matches in a test and in a deployed log filter. It is deliberately not
// busUnansweredPrefix: every read the guard rests on answered, so "the message bus did not
// answer" would send an operator looking for an outage instead of at the repair's age or at the
// renewal that failed. It rides the 409 that names the claimant's own session id as the holder
// (writeGrantGuardRefusal), which the claimant waits out as it waits out a standing claim of
// another process: the guard stops refusing once a whole read completes inside the bound and the
// record of the failure is cleared or older than the live window.
const grantGuardPrefix = "envoy: the role grant guard refused the claim because this listener cannot vouch that its holder stopped renewing it"

// writeBusUnavailable answers a send, a publish, a role lookup or a session or interest read the
// bus did not serve, in the one place that writes that 503, so the body's prefix and the hint never
// drift apart. Retry-After is set only where retrying can help: every member of bus.ErrRefused -
// a refusal NATS repeats however often the same bytes are sent - is answered by writeNATSError as
// what it is, bus.ErrTooLarge as the 413 and every other member as the 400, so this one guard
// keeps the header off every bus.ErrRefused and off nothing else. The status writeNATSError
// settled on is passed back for the record's sake, as that function's own comment explains.
//
// A publish the server denied (bus.ErrPublishDenied) is answered ahead of both, because it is
// neither. bus.ErrRefused's members (internal/bus/nats.go) are each a refusal of the caller's bytes
// that the same bytes meet at every attempt: this client's own, decided before anything is sent -
// bus.ErrInvalidSubject, bus.ErrInvalidKey, bus.ErrNoForwardMsgID, kvchunk.ReservedKey, and
// bus.ErrTooLarge for a message past the max payload - or the stream's refusal of a value past its
// bucket's largest value (JetStream's 10054, sent after the write), which bus.ErrTooLarge names
// too. A denial is the opposite: the bytes are fine, and the publish reached a
// server that answered `-ERR 'Permissions Violation for Publish to "<subject>"'` and dropped it,
// which internal/bus names bus.ErrPublishDenied around nats.ErrPermissionViolation and the
// server's own text (confirmPublished for a core publish, deniedPublish for a JetStream one). So
// it is not an outage and not a malformed request, and retrying it can never succeed: the grant
// this listener connects with forbids the subject until an operator changes it. 403 says exactly
// that - the request was understood and the server refuses to authorise it - where 400 would
// blame the caller's bytes, which are fine, and where any 5xx would be retried:
// packages/envoy-client/src/transport.ts sends a request again on every 5xx and on a 408, and on
// no other status. No Retry-After rides it for the same reason.
//
// A message the stream refused because it is full (bus.ErrStreamFull) is answered ahead of the
// bus-unavailable 503 too, with a 503 and Retry-After of its own under streamFullPrefix: the bus
// answered, so the body must not say it did not, but the same message is taken once the stream
// has room, so the caller's retry is right. So is a message the bus refused before it sent
// anything (notSent), under notSentPrefix: the bus was never asked, and the same message is
// stored once the stream captures its topic again.
//
// A send or a bucket call made while NATS reconnects is the bus-unavailable 503 with
// Retry-After: 1, under busUnansweredPrefix, which a deployed filter matches for every bus outage
// but one: a stored copy's read (below). The error after the prefix wraps bus.ErrReconnecting and
// says `bus: NATS is reconnecting`, so the body names the reconnect: `envoy: the message bus did
// not answer: refresh role claimant registration: write session <id> to the bucket: bus: NATS is
// reconnecting: context deadline exceeded` for a write that waited for the connection until its
// request's deadline, and the same without the deadline for one the connection dropped under after
// its wait. Neither was sent, so the retry is safe, unless the error also says that the stream did
// not acknowledge the publish, so it may hold the message (bus.ErrUnacknowledged): a first send
// went out before the connection closed, and the message may have reached the stream, as
// envoy-client assumes of every 5xx but the not-sent 503 (EnvoyApiError.notSent). No body holds
// nats.go's own `nats: outbound buffer limit exceeded`, which internal/bus names away
// (bus.Reconnecting).
//
// A message the stream already held whose stored copy could not be read (errStoredCopyUnread) is
// answered ahead of the denial and the bus-unavailable answers, a 503 with Retry-After under
// storedCopyUnreadablePrefix, whatever the read met: its error names a read's cause in its text
// and wraps none of it, so a read the server denied is not the publish's 403, and the stored
// message is not lost to a refusal no retry gets past. The body carries the reason once, after the
// prefix, without the sentinel's own words. A read that met a NATS reconnect is this 503 too, and
// not the bus-unavailable one: its reason says `bus: NATS is reconnecting`, as the read's own
// error does (bus.Client.NextStoredMessage). A late role forward that cannot be confirmed
// (errLateFrameUnsettled) gets the same response under lateFrameUnsettledPrefix and always
// carries listenerwire.CodeMaybeStored.
//
// A publish that may have stored its message (mayHaveStored) is the 503 with
// listenerwire.CodeMaybeStored, whichever answer ended it - a full stream's, or a refusal of the
// resend after a send nothing answered - so a sender treats it as a send that may have landed
// rather than one that stored nothing. So is a publish whose request ended while an earlier
// publish under its message id was still in process (earlierAttemptInProcess), under
// earlierAttemptInProcessPrefix unless the stream also said it is full: the stream may still store
// that earlier attempt.
func writeBusUnavailable(w http.ResponseWriter, err error) int {
	switch {
	case errors.Is(err, errLateFrameUnsettled):
		return writeRetryableStoredError(w, err, errLateFrameUnsettled, lateFrameUnsettledPrefix, true)
	case errors.Is(err, errStoredCopyUnread):
		return writeRetryableStoredError(w, err, errStoredCopyUnread, storedCopyUnreadablePrefix, mayHaveStored(err))
	}
	if errors.Is(err, bus.ErrPublishDenied) {
		writeJSONError(w, http.StatusForbidden, fmt.Sprintf("%s: %s", publishDeniedPrefix, err))
		return http.StatusForbidden
	}
	stored, full, inProcess := mayHaveStored(err), errors.Is(err, bus.ErrStreamFull), earlierAttemptInProcess(err)
	prefix := busUnansweredPrefix
	switch {
	case full:
		prefix = streamFullPrefix
	case inProcess:
		prefix = earlierAttemptInProcessPrefix
	case notSent(err):
		prefix = notSentPrefix
	}
	if !stored && !full && !inProcess {
		if !errors.Is(err, bus.ErrRefused) {
			w.Header().Set("Retry-After", "1")
		}
		return writeNATSError(w, err, http.StatusServiceUnavailable, fmt.Sprintf("%s: %s", prefix, err))
	}
	w.Header().Set("Retry-After", "1")
	answer := listenerwire.APIError{Error: fmt.Sprintf("%s: %s", prefix, err)}
	if stored || inProcess {
		answer.Code = listenerwire.CodeMaybeStored
	}
	writeJSON(w, http.StatusServiceUnavailable, answer)
	return http.StatusServiceUnavailable
}

func writeRetryableStoredError(w http.ResponseWriter, err, kind error, prefix string, maybeStored bool) int {
	w.Header().Set("Retry-After", "1")
	reason := strings.TrimPrefix(err.Error(), kind.Error()+": ")
	answer := listenerwire.APIError{Error: fmt.Sprintf("%s: %s", prefix, reason)}
	if maybeStored {
		answer.Code = listenerwire.CodeMaybeStored
	}
	writeJSON(w, http.StatusServiceUnavailable, answer)
	return http.StatusServiceUnavailable
}

// mayHaveStored reports whether a publish that failed with err may still have stored its message:
// a send of it went out and nothing answered (bus.ErrUnacknowledged), whatever answer ended the
// publish after it - a full stream, or a refusal of a later send, since the first may have landed.
// It is the one rule the bus-unavailable answer (writeBusUnavailable), the sender's charge
// (senderCharge.published), a keep's failure (storeKeptRoleCopy) and a publish past an in-process
// refusal (publishPastInProcess) read.
func mayHaveStored(err error) bool {
	return errors.Is(err, bus.ErrUnacknowledged)
}

// notSent reports whether a send or publish that failed with err sent nothing: the bus refused its
// message before anything went out (bus.ErrSubjectNotDeployed) and no earlier send of it went out
// unanswered (mayHaveStored).
func notSent(err error) bool {
	return errors.Is(err, bus.ErrSubjectNotDeployed) && !mayHaveStored(err)
}

// writeGrantGuardRefusal answers a soft claim the grant guard refused (roleGrantGuarded) as the
// route answers the refusal of a role held under the claimant's own session id by another process
// (roleHeldByAnotherProcess, through store.ErrRoleHeld): a 409 whose body names role and, as
// holder, the session the standing claim is held under, which is the claimant's own. Its error
// opens with grantGuardPrefix and goes on to err, which names the arm that refused. No
// Retry-After rides it.
//
// The status and the body are that refusal's, and not the bus-unavailable 503's, for what the
// clients do with each. A relaunched Legion pane claims under the session id of the process it
// replaced, with a client instance of its own, while that process's claim still stands, and none
// of its registrations clears a record the guard reads against that claim. On a 503
// envoy-client's setRole makes its two attempts, 250 ms apart, and rejects
// (packages/envoy-client/src/transport.ts), and the Legion claim boot makes the claim again after
// a growing wait (claimRoleAgainOnBusy, packages/pi-shared/src/legion-claim-core.ts): a 503 asks
// for the claim again, while this refusal names the session that holds the role. setRole reads a
// 409 carrying error, role and holder as a claim not granted that names its holder, and both
// harnesses ask again on their own cadence for as long as that holder is their own session
// (packages/claude-envoy/src/legion-claim.ts, packages/pi-envoy/src/registration-state.ts): the
// wait a standing claim of another process gets. claude-envoy asks for no longer than
// ROLE_CLAIM_WAIT_MS, the live window and 10 s, so a refusal that outlasts that still stops its
// pane.
func writeGrantGuardRefusal(w http.ResponseWriter, role, holder string, err error) {
	writeJSON(w, http.StatusConflict, map[string]string{
		"error":  fmt.Sprintf("%s: %s", grantGuardPrefix, err),
		"role":   role,
		"holder": holder,
	})
}

// storeAnswered reports whether err, from the store work of a /v1 route that writes, done within
// ctx, is the store's own answer: a key NATS refuses (bus.ErrRefused), no key (nats.ErrKeyNotFound),
// a record this build cannot decode (store.ErrMalformedInterest, store.ErrMalformedRoleClaim), a
// conditional write or delete another writer's change beat (bus.IsCASConflict), or a write that
// lost its compare-and-set on every attempt and ends as session.ErrWriteConflict,
// store.ErrInterestTopicsNotMerged or store.ErrInterestTopicsNotRemoved, which writeNATSError
// answers as a 503 with Retry-After: 1 under busUnansweredPrefix. Every other error did not
// answer, whatever it names, and so does any error once ctx has ended. An errors.Join of failures
// (store.Registry.SetRoleWithPrevious joins a lost claim with its holder read and its rollback)
// answered only when every part of it did.
func storeAnswered(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	return storeAnswer(err)
}

// joinedType is the type errors.Join returns. fmt.Errorf with several %w also unwraps to a list,
// but its parts are one failure and the detail it carries (store.ErrMalformedInterest and the
// decode error), so only a join is split; a join under a single-%w wrapper is found by walking the
// wrapper's chain first.
var joinedType = reflect.TypeOf(errors.Join(errors.New("")))

func storeAnswer(err error) bool {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if joined, ok := e.(interface{ Unwrap() []error }); ok && reflect.TypeOf(e) == joinedType {
			for _, part := range joined.Unwrap() {
				if !storeAnswer(part) {
					return false
				}
			}
			return true
		}
	}
	return errors.Is(err, bus.ErrRefused) || errors.Is(err, nats.ErrKeyNotFound) || bus.IsCASConflict(err) ||
		errors.Is(err, store.ErrMalformedInterest) || errors.Is(err, store.ErrMalformedRoleClaim) ||
		errors.Is(err, session.ErrWriteConflict) || errors.Is(err, store.ErrInterestTopicsNotMerged) ||
		errors.Is(err, store.ErrInterestTopicsNotRemoved)
}

// writeStoreError answers err from a write route's store work done within ctx: a store answer
// (storeAnswered) as writeNATSError answers it with status and err as its message, and anything
// else as writeBusUnavailable answers it.
func writeStoreError(ctx context.Context, w http.ResponseWriter, err error, status int) {
	if storeAnswered(ctx, err) {
		writeNATSError(w, err, status, err.Error())
		return
	}
	writeBusUnavailable(w, err)
}

// validateMessageBody refuses a body no envelope may be built from, naming the refusal and the
// field it is about, and returns the body's parsed expects_reply so the envelope's message
// (listenerMessage) takes the value this parse already read instead of parsing the same bytes
// again. A refused body returns the unset value, which no caller reads.
func validateMessageBody(body listenerwire.MessageBody) (string, string, listenerwire.ExpectsReply) {
	for _, field := range []struct {
		name  string
		value *string
	}{
		{"in_reply_to", body.InReplyTo},
		{"supersedes", body.Supersedes},
	} {
		if field.value != nil && strings.TrimSpace(*field.value) == "" {
			return field.name + " must not be empty", field.name, listenerwire.ExpectsReplyUnset
		}
	}
	if body.Urgency != nil {
		if *body.Urgency == "" || (*body.Urgency != "low" && *body.Urgency != "med" && *body.Urgency != "high" && *body.Urgency != "blocking") {
			return "urgency must be one of low, med, high, blocking", "urgency", listenerwire.ExpectsReplyUnset
		}
	}
	expectsReply, err := listenerwire.ParseExpectsReply(body.ExpectsReply)
	if err != nil {
		return "expects_reply must be one of " + listenerwire.ExpectsReplyVocabulary, "expects_reply", listenerwire.ExpectsReplyUnset
	}
	return "", "", expectsReply
}

func optionalString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// listenerMessage is what the request's sender wrote, as the envelope builders take it
// (contracts.MessageEnvelope, contracts.AgentSendEnvelope), its expects_reply the value
// validateMessageBody parsed from the same bytes.
func listenerMessage(body listenerwire.MessageBody, expectsReply contracts.ExpectsReply) contracts.Message {
	return contracts.Message{
		Source:        body.Source,
		SourceSession: body.SourceSession,
		Text:          body.Message,
		Payload:       body.Payload,
		InReplyTo:     optionalString(body.InReplyTo),
		Supersedes:    optionalString(body.Supersedes),
		Urgency:       optionalString(body.Urgency),
		ExpectsReply:  expectsReply,
		ExpiresAt:     body.ExpiresAt,
	}
}

// expectsReplyAnswer is the expects_reply an answer to one request writes for the envelope it
// answers, whose own value is answered: the request's own bytes where they read as that value, so
// each sender reads back the dialect it spoke - the literal false, "optional", "required", or the
// old string "none" - and nil where both say nothing about a reply, a request that wrote null
// among them, whose answer omits the field as it always has. The route refuses anything else
// (validateMessageBody) before an answer is built, and the envelope those same bytes were parsed
// into carries the one new vocabulary whichever spelling they used, so for the envelope a route
// built from the request the answer is always the request's own bytes.
//
// The answered envelope is another one only where the stream or a role's kept lane already held
// the message, and answers its stored copy (publishHeld, roleSend.kept, keepRoleSend): a repeat
// under the same key whose request asked for another reply than the copy carries is answered the
// copy's value, in the one new vocabulary, since the answer names the stored message and not the
// request.
//
// Answering the request's own spelling is what keeps the ingress leniency's promise whole. A
// plugin build old enough to write "none" holds an EnvelopeSchema whose expects_reply is the
// three-word enum (packages/contracts/src/envelope.ts), and it parses this very answer
// (packages/envoy-client/src/transport.ts): a literal false there fails that parse, so its send
// is reported unconfirmed and re-sent, and its publish throws. Such a plugin re-sends the body it
// sent, so a repeat of its own reads back its own word. The echo is the answer's alone - every
// envelope this listener puts on the bus carries the one new vocabulary - and it goes with the
// leniency itself, on the same count listenerwire.ParseExpectsReply's comment names: once no
// deployment pins a plugin build old enough to write "none".
func expectsReplyAnswer(requested json.RawMessage, answered contracts.ExpectsReply) json.RawMessage {
	if answered == contracts.ExpectsReplyUnset {
		return nil
	}
	if spoken, err := listenerwire.ParseExpectsReply(requested); err == nil && spoken == answered {
		return requested
	}
	written, err := json.Marshal(answered)
	if err != nil {
		// A value no decoded envelope carries.
		return nil
	}
	return written
}

// senderStamp is the sender a send or a publish carries: the session, the machine and directory it
// runs in (its interest record, or its session entry where that record cannot be read), the roles
// whose claims name it (store.Registry.RolesHeldBy), and its title (its session entry). It only
// enriches the envelope, so no read it makes may cost the message. The interest record is read
// from the cache, and a miss - a sender that subscribed to nothing, or any sender while the cache
// refills after a reconnect - is read through to the bucket within senderStampReadTimeout of ctx,
// the route's own (store.Registry.Get bounds that read alone). A read that does not answer leaves
// the stamp with what is already known, the session id and the title, machine and directory of
// the entry the session cache holds, and leaves the rest of the budget to the publish that
// follows, which meets the same silent bus itself and is answered as the named 503. The roles come
// from the registry's watched view of the claims, with no bucket call, and a view that is not
// complete (store.ErrRoleViewNotReady) leaves them out rather than refusing the send.
//
// The machine and directory are the interest record's wherever its read answers it, and the
// session entry's where that read finds no record, does not answer, or answers a record this build
// cannot decode (store.ErrMalformedInterest). Each registration writes both, moving the record to
// the listener and directory it came through (internal/store's mergeForUpsert) and building the
// entry afresh (sessionEntryFromSubscribe), so either names the registration the session has now.
// The record is read first and decides wherever it answers; the entry is the one the title is read
// from, so the fallback adds no read and spends no more of the window.
//
// The title is read the same way and within that same one window, so the two read-throughs of one
// stamp cannot cost the message more than the window the budget allots it (senderStampReadTimeout,
// armed on clk, the route's clock) and a silent bus still leaves the publish its 1.5 s.
// session.SessionRegistry.Get answers this listener's in-process cache alone, with one error for
// every row it does not hold (nats.ErrKeyNotFound), and exactly that error is read through to the
// bucket with session.SessionRegistry.Refresh: so a sender that registered a moment ago through
// another listener, and any sender while the session cache refills after a reconnect, carries the
// title the bucket holds. The read is made for a sender this cache misses, once per request, and
// nothing remembers the miss - neither a negative cache nor a rate limit
// (dispatch://INFRA-1368/artifact/decisions-md).
//
// Two senders still give a message with no title, and no read answers either. A row the bucket
// dropped at its maximum age is gone from the bucket too, because a cached row's deadline is that
// same drop point (session.SessionRegistry.Get), so a row this cache calls expired is one the
// bucket no longer holds. A registration that carries no title is a hit with an empty value rather
// than a miss, so it reaches the bucket not at all.
//
// A read-through that answers neither the row nor the bucket's word that it holds none - one the
// window ended, or one the bus failed - is logged at WARN through the registry's logger, with its
// bound (senderStampReadTimeout) and its error: the stamp it left short says nothing of why. A
// cache hit makes no read, a sender with no row is answered nats.ErrKeyNotFound, and an interest
// read's answer about the record (interestReadAnswered) is no failed read either, so the line is
// never one a healthy bus writes per message; a record that does not decode is left to the
// registry's own line. The window runs on clk; each caller says which clock it gives.
func senderStamp(ctx context.Context, clk clock.Timeouts, registry *store.Registry, sessions *session.SessionRegistry, sourceSession string) *contracts.EnvelopeSender {
	if sourceSession == "" {
		return nil
	}
	sender := &contracts.EnvelopeSender{SessionID: sourceSession}
	readBound := sendRequestBound(senderStampReadTimeout)
	readCtx, cancel := clock.WithShownTimeout(clk, ctx, readBound)
	defer cancel()
	var unansweredInterest, titleErr error
	interest, interestErr := registry.Get(readCtx, sourceSession)
	if interestErr != nil && !errors.Is(interestErr, nats.ErrKeyNotFound) && !interestReadAnswered(interestErr) {
		unansweredInterest = interestErr
	}
	if held, err := registry.RolesHeldBy(sourceSession); err == nil {
		sender.Roles = held
	}
	entry, entryErr := sessions.Get(sourceSession)
	if errors.Is(entryErr, nats.ErrKeyNotFound) {
		entry, entryErr = sessions.Refresh(readCtx, sourceSession)
		if entryErr != nil && !errors.Is(entryErr, nats.ErrKeyNotFound) {
			titleErr = entryErr
		}
	}
	if entryErr == nil {
		sender.Title = entry.Title
	}
	switch {
	case interestErr == nil:
		sender.Machine, sender.Cwd = interest.MachineID, interest.Dir
	case entryErr == nil:
		sender.Machine, sender.Cwd = entry.MachineID, entry.Dir
	}
	if readErr := errors.Join(unansweredInterest, titleErr); readErr != nil {
		registry.Logger().Warn("listener sender stamp left out what a read-through did not answer within its bound",
			slog.String("session_id", sourceSession),
			slog.Duration("bound", readBound),
			slog.String("error", readErr.Error()),
		)
	}
	return sender
}

// forwardVerdictKind is how beforeForward judged a message to a holder.
type forwardVerdictKind uint8

const (
	// forwardAllowed: nothing stops the forward.
	forwardAllowed forwardVerdictKind = iota
	// forwardEcho: the message's source session is the holder itself.
	forwardEcho
	// forwardRepeat: the holder already took a message under this dedupe key.
	forwardRepeat
	// forwardModeUnreadable: the payload's delivery mode cannot be read unambiguously.
	forwardModeUnreadable
	// forwardModeUnadvertised: the holder does not advertise the payload's delivery mode.
	forwardModeUnadvertised
)

// forwardVerdict is beforeForward's judgement. mode is the payload's delivery mode, set for
// forwardModeUnadvertised; refusal is the refusal's text, set for both mode verdicts, and is what
// sendHandler and the publish route answer in their 403.
type forwardVerdict struct {
	kind    forwardVerdictKind
	mode    string
	refusal string
}

// beforeForward applies, to a message about to be forwarded to holder, whose session entry is
// entry, the rules a role delivery applies before it forwards, in this order: the source session
// holds the role (an echo, never forwarded back), seen reports the holder already took this dedupe
// key (a repeat), and the holder cannot take the payload's delivery mode (deliveryModeVerdict). The
// role lane (roleTopicDelivery) and the publish route (roleSend.settledBeforeForward) both judge by
// it, each with the record it trusts as seen, so both refuse and skip the same messages. Guarding
// after the dedupe check keeps a delivered repeat from being judged by the holder's current
// capabilities, which can have changed since the original forward and would misreport a delivered
// message as failed — a false signal the Legion daemon treats as cause to probe and potentially
// resume the worker.
func beforeForward(item contracts.Envelope, holder string, entry session.SessionEntry, seen func(key, sessionID string) bool) forwardVerdict {
	if item.SourceSession != "" && item.SourceSession == holder {
		return forwardVerdict{kind: forwardEcho}
	}
	if seen(item.DedupeKey, holder) {
		return forwardVerdict{kind: forwardRepeat}
	}
	return deliveryModeVerdict(holder, entry, item.Payload)
}

// deliveryModeVerdict judges a message to sessionID, whose session entry is entry, by its
// payload's delivery mode, read as the receiving client reads it (frameDeliveryMode): the mode
// cannot be read unambiguously, or entry does not advertise it (hasCapability); otherwise the
// message may be forwarded. sendHandler answers a refusal 403 with its text, recorded as
// outcomeCapabilityRefused, as the publish route does through beforeForward.
func deliveryModeVerdict(sessionID string, entry session.SessionEntry, payload string) forwardVerdict {
	return deliveryModeVerdictFor(sessionID, entry.Title, entry.Capabilities, true, payload)
}

// stoppedDeliveryModeVerdict judges a send to sessionID, which the session registry holds no entry
// for within the gone horizon, by the known-session record it does have. The record's
// capabilities are the ones the session last registered with, so a stopped session is judged by
// its own word exactly as a live one is judged by its entry.
//
// A record carrying no capabilities at all is one whose plugin declared none: KnownSession has
// stored Capabilities since its first write, so there is no record that predates the field. Such
// a send is accepted here, where the live path refuses the same mode-carrying send to the same
// plugin (deliveryModeVerdict passes advertised true), because the message is stored and judged
// where it can be judged by the session that reads it: the resumed session declares what it
// takes when it registers again, and that registration can declare the mode this send carries.
// Refusing it here would turn a send to a resumable session into a 403 on the strength of a
// field nobody filled in.
func stoppedDeliveryModeVerdict(sessionID string, record session.KnownSession, payload string) forwardVerdict {
	return deliveryModeVerdictFor(sessionID, record.Title, record.Capabilities, len(record.Capabilities) > 0, payload)
}

// deliveryModeVerdictFor is the judgement both of the above make: the payload's delivery mode is
// unreadable, or advertised is set and capabilities do not carry that mode. An unreadable mode is
// refused whatever the session is, since that refusal is about the payload and not about who it
// is for; advertised is false only for a known-session record that carries no capability at all,
// whose send is left to the session that reads it to judge (stoppedDeliveryModeVerdict).
func deliveryModeVerdictFor(sessionID, title string, capabilities []string, advertised bool, payload string) forwardVerdict {
	mode, err := payloadDeliveryMode(payload)
	switch {
	case err != nil:
		return forwardVerdict{
			kind:    forwardModeUnreadable,
			refusal: fmt.Sprintf("session %s (%s) sent a delivery mode that cannot be read unambiguously", sessionID, title),
		}
	case advertised && mode != "" && !hasCapability(capabilities, mode):
		return forwardVerdict{
			kind:    forwardModeUnadvertised,
			mode:    mode,
			refusal: fmt.Sprintf("session %s (%s) does not advertise %s", sessionID, title, mode),
		}
	}
	return forwardVerdict{kind: forwardAllowed}
}

// sendRequestBudget is the bus work a /v1 route does under the request's own context: the send
// route's read of the target session, its reads of the sender's interest record and session entry
// (senderStamp), its connection probe of the target (connectionProbeTimeout) and its publish share
// it, and GET /v1/roles/<role> resolves its holder within it too. The publish route spends it on
// the publish of a topic the stream captures, and a role send's first resolution of the role's
// holder (sendToRole, every attempt of that resolution) is answered within it too; a role send
// then runs on within publishDeliveryWindow (confirmed.go). GET
// /v1/sessions, GET /v1/registry/<session_id> and GET /v1/interests/<session_id> read within it as
// well, and every route that writes does its store work within it: subscribe, unsubscribe, POST
// /v1/roles/set, and DELETE of /v1/interests/<session_id> and /v1/sessions/<session_id>. The one
// exception is subscribe's last write, the session's known-session record, which has a bound of
// its own after this budget (knownRecordWriteTimeout). Three of those routes also make consumer
// calls their client waits for, under the same context, so their store work and their consumer
// calls share the budget: subscribe (the read of the stream's
// identity and the consumer's create or update on each pass, consumerFor, and the repair after
// the session's entry is written, confirmRegistered), and unsubscribe and DELETE
// /v1/interests/<session_id> (the consumer's filter update, refollow). DELETE
// /v1/sessions/<session_id> makes its consumer call after it answers (deleteAfterAnswer).
//
// The budget is seven tenths of the client's one attempt (contracts.ListenerCallTimeout,
// LISTENER_CALL_TIMEOUT_MS, the 5 s packages/envoy-client/src/transport.ts gives each attempt):
// 3.5 s. The client reads no answer that comes after its attempt ends: it gives up and tries
// again. So a route that waits out a slow or a reconnecting server and answers at 5 s answers
// nobody, and its client reads its own timeout, not the reason. The rest of the attempt is for
// TLS, scheduling, the body and the answer's trip to the client; this listener's HTTP write
// timeout is 10 s (main.go). So a sender whose bus cannot be reached reads the 503 that names the
// reason, in time to act on it, instead of the timeout it would otherwise retry blind. The budget
// comes from the client's attempt, so a change of that attempt moves it too.
const sendRequestBudget = contracts.ListenerCallTimeout * 7 / 10

// sendRequestBudgetBuild is a test build's route budget, as time.ParseDuration reads it, which a
// test that runs the listener's binary sets with -ldflags: shorter
// ("-X main.sendRequestBudgetBuild=350ms", shortBudgetListenerBinary), so a row whose request must
// run out of its budget in an outage is answered within that budget rather than 3.5 s; or longer
// ("-X main.sendRequestBudgetBuild=1000h", heldWindowsListenerBinary, and 2h, the alone rigs'
// aloneListenerBinary, which new_durable_replay_test.go's rig builds too), so the routes and the
// bounds they take through sendRequestBound, the HTTP server's write timeout (newHTTPServer) and
// the bus clients' request wait (listenerRequestWaitOptions: what bus.WithRequestWait names)
// outlast every guard that runs the rows on a loaded node: envoy-go-race's 30-minute -timeout for
// cmd/listener (.github/workflows/ci-job-envoy-go-race.yaml) and envoy-go's 20-minute one
// (.github/workflows/ci-job-envoy-go.yaml), and a guard raised past 2 h moves the alone rigs'
// value. No verdict reads the overridden value. It is empty in every other build, and a build that
// set it to no positive duration stops at the start.
var sendRequestBudgetBuild string

// listenerSendRequestBudget is the route budget this binary runs with: sendRequestBudget, or
// sendRequestBudgetBuild in a test build that set it.
var listenerSendRequestBudget = listenerBuildDuration("sendRequestBudgetBuild", sendRequestBudgetBuild, sendRequestBudget)

// sendRequestBound returns bound, a bound that a route runs inside or beside its budget, scaled by
// the factor of a test build's budget over sendRequestBudget: of two bounds it wraps, the one that
// ends a call first at 3.5 s ends it first there too, and the route reaches its 503 by the same
// path. A shorter budget scales each bound down (350 ms, shortBudgetListenerBinary: by a tenth),
// and a longer one scales each up (2 h: by about 2,057, so each bound of a second or more is past
// 30 minutes there; 1000 h, heldWindowsListenerBinary), so in a long-budget build every wrapped
// bound outlasts the test binary beside the route budget. A bound that a route does not wrap keeps
// its production value in such a build. With the production budget it returns bound exactly
// (boundScaledTo).
func sendRequestBound(bound time.Duration) time.Duration {
	return boundScaledTo(bound, listenerSendRequestBudget)
}

// boundScaledTo is bound scaled by the factor of budget over sendRequestBudget, and at least a
// nanosecond. At production's budget it is bound itself, with no arithmetic between, so every
// deployed build keeps each bound to the nanosecond.
func boundScaledTo(bound, budget time.Duration) time.Duration {
	if budget == sendRequestBudget {
		return bound
	}
	return max(time.Nanosecond, time.Duration(float64(bound)*float64(budget)/float64(sendRequestBudget)))
}

// listenerRequestWaitOptions are the options that set each bus client's request wait
// (bus.WithRequestWait, whose doc names each wait it bounds). In a build whose route budget is
// above production (heldWindowsListenerBinary, aloneListenerBinary), that wait is
// bus.RequestTimeout scaled by the budget's factor (sendRequestBound), so none of the waits the
// option bounds ends at its default inside a step that build's test waits on; none in production or
// in a build whose budget is shorter (shortBudgetListenerBinary), whose clients keep the bus's own
// waits. listenerDialOptions hands them to every bus client the listener connects (after
// natsStart.options' storeRequestWaitBuild wait, so they win in the alone rigs). They reach the
// waits bus.WithRequestWait names, and neither a JetStream context a package opens on the client's
// connection with a MaxWait of its own (store.Open, session.OpenSessionRegistry) nor a deadline
// the bus arms from bus.RequestTimeout itself.
func listenerRequestWaitOptions() []bus.ConnectOption {
	if listenerSendRequestBudget <= sendRequestBudget {
		return nil
	}
	return []bus.ConnectOption{bus.WithRequestWait(sendRequestBound(bus.RequestTimeout))}
}

// sendSessionReadTimeout bounds the send route's read of the target session from the bucket, so a
// bucket that does not answer still leaves most of sendRequestBudget (~2.5 s) to the sender stamp,
// the connection probe and the publish (connectionProbeTimeout says how they share it). The role
// paths keep roleHolderReadTimeout as their per-read cap instead.
const sendSessionReadTimeout = 1 * time.Second

// senderStampReadTimeout bounds senderStamp's reads of the sender's interest record and session
// entry from their buckets, the two together, on the clock senderStamp is given.
// nats.go's KV read takes no context and waits out the JetStream MaxWait (10 s), and the stamp is
// only enrichment, so on a bus that does not answer it gets no more of sendRequestBudget than the
// send route's own read of its target (sendSessionReadTimeout): a send whose two reads both go
// unanswered still leaves its publish 1.5 s, and the publish is what answers the named 503. The
// connection probe shares this second with the stamp (connectionProbeTimeout).
const senderStampReadTimeout = 1 * time.Second

// sendHandler publishes a direct message to a session Envoy knows, and tells its sender what that
// session was when the message was stored. Which answer a target gets turns on two stores, the
// session registry (the entries of the sessions running now, each judged by its age:
// session.StateOf) and the known-session store (every session that registered in the last 30
// days, session.KnownSessions), and on the connection probe of the session's relay subject
// (probeSessionConnection):
//
//   - An entry within the gone horizon whose probe was answered, met silence or failed any other
//     way (probeSessionConnection counts that as connected), or whose entry records no consumer
//     delivery and so is not probed: 200, state connected, recipient_state live or unresponsive
//     by the entry's age. A probed entry that advertises no delivery mode gets the next answer.
//   - A probed entry whose probe passed as above and that advertises no delivery mode, as a
//     Claude Code terminal does while no mod is connected to it: 200, state no_receiver, no
//     recipient_state, and last_seen the entry's. The session runs, but nothing writes a message
//     into its conversation now, so an answer that named it live would be wrong. The message is
//     stored, and it reaches the conversation from the session's own consumer once the session
//     takes messages, within the stream's 72 hours. Only a plain send gets here: a payload that
//     names a delivery mode is the 403 below, because the entry advertises none.
//   - An entry within the gone horizon whose probe met no responders: 200, state stopped,
//     recipient_state by the entry's age and last_seen the entry's. The probe wins over age.
//   - No entry, or one past the gone horizon, for a stopped Legion agent whose daemon answers for
//     it (handOffToLegion: the agent registry names the session and its project last said it
//     answers, an agent whose idle issue pod the daemon released among them), whether or not a
//     known-session record stands: 200, recipient the session, recipient_state gone and state
//     empty (handedOffSendResponse), the message handed to that daemon, stored for no session and
//     raising no wake report. A repeat under one idempotency key whose hand-off the stream already
//     held is answered that hand-off's envelope, read back as a stored copy is and with duplicate
//     where it is another request's (answerHandedOff), or the stored-copy 503 when it cannot be
//     read back. A connected_only send and one carrying "handoff": false are never handed off.
//   - No entry, or one past the gone horizon, and a known-session record: 200, state stopped,
//     recipient_state gone and last_seen the record's. The message is stored either way, and
//     Envoy keeps it for 72 hours, so a session that runs again under the same id gets it from
//     its own consumer.
//   - Neither: 404 "no live session <id>" (noLiveSession). The wording is load-bearing: Dispatch
//     classifies a delivery failure on that prefix.
//   - A stopped target whose request set connected_only: 409 "the session is stopped", with
//     nothing stored. connected_only refuses no other state: a no_receiver target runs, and its
//     message is stored for it.
//
// The entry is read from the session store itself and not merely from this listener's cache of
// it: only the store's word that the key is gone can make a record-based stopped answer or a 404,
// and a store or a bus that did not answer earns the 503 that asks the sender to try the same
// route again. A target with no entry within the gone horizon that is not handed off raises the
// wake report whatever the record says, exactly where a 404 always raised it; one whose probe met
// no responders raises none, as a lingering entry never did, and nor does a no_receiver target,
// which runs. The route publishes that report off its answer, and again until the stream
// acknowledges it, the grant refuses it, wakeReportBudget ends or the listener stops
// (reportAgentWake, publishWakeReport). When wakeReportsInFlight reports are already retrying, the
// listener drops the report and logs `legion wake report dropped` (wakeReporter.report). A message
// the route stores for a target with no entry is on the session's agent subject, so each
// listener's durable reads it too. When the session still has no entry within the gone horizon
// after the one wait, the listener the session's interest row names, or each listener when the
// session has no row, offers it to the stopped Legion agent's daemon again and, when no daemon
// takes it, stores one more wake report (decideNoRecordAgentMessage). The daemon takes the first
// wake of a released role and no second one (TakePodWake). A target that cannot take the
// payload's delivery mode (deliveryModeVerdict for a session with an entry,
// stoppedDeliveryModeVerdict for one with only a record) is the 403 naming it. Every one of those
// answers is written through record, so this route's one line per request is written with it.
//
// Before any of them, a message of an agent session whose count under the operator's sender limit
// is empty is the 429 refuseSenderRateLimited writes, with nothing read, reported or stored
// (senderLimit.admit). A counted message costs its sender one where the wake is reported, and the
// stream's answer to its publish, or to its hand-off's, marks the rest by the rule the topic
// publish shares (senderCharge.published): a copy the stream stored or may have stored costs one,
// a copy it already held costs nothing, also after the wake, and a publish that sent nothing costs
// only the wake, if one was reported.
//
// Before that count is read, a send under a source one publisher alone writes is refused, with
// nothing read, reported or stored. Source dispatch is taken only from Dispatch's own verified
// principal, by the rule a role mark follows (dispatchFieldRefusal), so a listener that names no
// Dispatch principal takes it from no caller: any other caller's is the 403 naming source. Source
// github is the 400 naming source from every caller (publisherSourceRefusal). Each is refused once
// the envelope is built, so this route's line records the refused source, and after the role
// mark's refusal and the edge's sender rule (edgeSenderRefusal), which answer first.
//
// A send carrying role, the role a Dispatch send for a route to a role is sent for, is taken only
// from Dispatch's own verified principal (refuseRoleMark): any other caller carrying it is the
// 403 naming the field, before anything is read. Taken, the mark rides the envelope, and the
// role's claim is read before the target (answerRoleSend): a claim naming the target sends as
// above, and a claim naming another session, or none, keeps the message for a session that holds
// the role live and answers 202 kept, and with no live holder hands it to the daemon of the role's
// newest Legion session, finished or not, and answers 200 with that session as recipient
// (handOffToLegion on the role token), or else keeps it for the role's next live holder and
// answers 202 kept when it names a source session, and refuses it 404 with nothing kept when it
// names none, as each of Dispatch's sends does (handOffOrKeepRoleSend), so the role's message
// never lands on the subject of a session that no longer holds the role, unless the send asked
// connected_only, which is the 409 a
// stopped target gives, with nothing kept. A claim read that did not answer is the bus-unavailable
// 503, and so is a resolution of the holder it names that did not answer.
func sendHandler(d *listenerDeps, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		record, w := beginMessageRoute(w, r, logger, sendRoute)
		if r.Method != http.MethodPost {
			record.refuse(w, http.StatusMethodNotAllowed, outcomeInvalidRequest, "method not allowed")
			return
		}
		// Every bus read and the publish below share one deadline derived from the caller's own, so
		// a bus this listener cannot reach is answered as a named 503 inside the caller's attempt
		// rather than left to that caller's timeout.
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		var body listenerwire.MessageBody
		var targetSession string
		var request listenerwire.SendRequest
		if status, message := readAPIBody(w, r, &request); status != 0 {
			record.refuseBody(w, status, message)
			return
		}
		body = request.MessageBody
		targetSession = strings.TrimSpace(request.TargetSession)
		record.lane = targetSession
		record.role = request.Role
		record.source, record.sourceSession = body.Source, body.SourceSession
		if refusal := sessionNotBound(r, logger, strings.TrimSpace(body.SourceSession)); refusal != "" {
			record.refuse(w, http.StatusForbidden, outcomeCapabilityRefused, refusal, "source_session")
			return
		}
		if refuseRoleMark(w, r, d, record, request.Role) {
			return
		}
		// At the edge a send is the session's own: source agent and the token's session
		// (edgeSenderRefusal).
		if refusal := edgeSenderRefusal(r, strings.TrimSpace(body.Source), strings.TrimSpace(body.SourceSession)); refusal != nil {
			record.refuseWith(w, refusal.status, outcomeCapabilityRefused, refusal.body)
			return
		}
		if targetSession == "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "target_session is required", "target_session")
			return
		}
		if strings.TrimSpace(body.Message) == "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "message is required", "message")
			return
		}
		message, field, bodyExpectsReply := validateMessageBody(body)
		if message != "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, message, field)
			return
		}
		item := contracts.AgentSendEnvelope(targetSession, body.IdempotencyKey, listenerMessage(body, bodyExpectsReply))
		item.Role = request.Role
		record.item = &item
		if err := item.Validate(); err != nil {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, err.Error())
			return
		}
		// Source dispatch and source github are their publishers' own (publisherLanes): a session
		// reads a message under either as that publisher's. Dispatch's sends carry dispatch, which
		// is taken from its verified principal alone, as its role mark is; no send carries another
		// publisher's source. Validate took only a source of the schema's, written exactly, so the
		// source is read here as it stands.
		switch item.Source {
		case "dispatch":
			if refusal := dispatchFieldRefusal(r, d.dispatchPrincipal, "source"); refusal != "" {
				record.refuse(w, http.StatusForbidden, outcomeCapabilityRefused, refusal, "source")
				return
			}
		default:
			if refusal := publisherSourceRefusal(item.Source); refusal != "" {
				record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, refusal, "source")
				return
			}
		}
		charge, admitted := d.senderLimit.admit(w, r, record, item)
		if !admitted {
			return
		}
		defer charge.settle()
		if answerRoleSend(ctx, w, d, record, charge, &item, senderOf(r, item), request, targetSession) {
			return
		}
		// The cache alone cannot say a session is gone: it trails the bucket it follows, and is
		// still being refilled after a reconnect, so a miss is read through to the bucket itself.
		// Only the bucket's own word for it (nats.ErrKeyNotFound, which Refresh also returns for a
		// key no session can register under) makes a target with no entry; a read that did not
		// answer is the 503 below, which asks the sender to try again instead. A target with no
		// entry within the gone horizon is not gone to this route while the known-session store
		// holds its record, which it answers from memory: only a session neither store knows is
		// the 404 a sender routes around the pane on.
		target, recipientState, err := liveSessionEntry(ctx, d.clk(), d.sessions, targetSession, sendRequestBound(sendSessionReadTimeout), notGone, d.sessions.Refresh)
		// At the edge a target is one only while the token that registered it lists one of the
		// sender's projects and the stream's leader confirms that record is a writer's
		// (edgeScope.showsConfirmed). Any other target, and one no entry stands for, whose record
		// names no project, is answered as a session no listener has heard of, before a wake is
		// reported or anything is stored: the sender learns nothing of another project's session. A
		// confirmation read that did not answer is this route's bus-unavailable 503, as every other
		// read that did not answer is, never that 404.
		if hidden, confErr := edgeScopeOf(r, nil).hidesConfirmed(ctx, d.sessions, targetSession, target, err); confErr != nil {
			record.refuseBusUnavailable(w, confErr)
			return
		} else if hidden {
			record.refuseWith(w, http.StatusNotFound, outcomeNoLiveSession, unknownSession(targetSession))
			return
		}
		hasEntry := err == nil
		var known session.KnownSession
		if errors.Is(err, nats.ErrKeyNotFound) {
			// A stopped Legion agent whose daemon answers for it takes the message through that
			// daemon (handOffToLegion), ahead of the known-session record below: that record
			// stores the message for a session that runs again, and a stopped Legion agent's
			// daemon answers it now from the agent's own conversation. The sender reads a 200
			// with the agent's session as recipient, recipient_state gone and an empty state
			// (handedOffSendResponse). An agent whose idle issue pod the daemon released is handed
			// off too, and its daemon decides whether the message wakes it. A connected-only send
			// is not handed off: it asks for a stopped target to be refused, and a daemon answering
			// in the agent's place is not the agent connected.
			handed, duplicate, handoffErr := d.handoff.handOffForRequest(ctx, legionHandoffTarget{
				session: targetSession, stampSender: true,
				optedOut: optedOutOfHandoff(body) || request.ConnectedOnly,
			}, record, senderOf(r, item), &item)
			if handoffErr != nil {
				record.refuseBusUnavailable(w, handoffErr)
				return
			}
			if handed != nil {
				// A repeat whose first send was handed off is answered the hand-off the stream
				// holds, as a repeat this route publishes is answered its stored copy
				// (answerHandedOff, publishHeld).
				record.accept(w, handedOffSendResponse(item, body.ExpectsReply, handed, duplicate))
				return
			}
			var recorded bool
			known, recorded = d.known.Get(targetSession)
			// A send to a stopped session the bus would refuse before sending anything, because
			// the deployed stream does not capture the target's agent subject, is answered that
			// refusal here, before the wake: a sender sends it again at Retry-After: 1 for as long
			// as a narrowing lasts, and a wake for each of those sends would cost it nothing
			// (senderCharge.published) and wake a pod for a message nothing took. The bus refuses it
			// only once a read of the stream's subjects made for this request agrees
			// (bus.Client.UndeployedRefusal). A target neither store knows is answered 404 below
			// whatever the stream captures, its wake charged.
			if recorded {
				if refusal := d.client.UndeployedRefusal(ctx, item.Topic); refusal != nil {
					record.refuseBusUnavailable(w, refusal)
					return
				}
			}
			// Nothing took the message. A session of a released Legion issue pod is gone from the
			// bucket with its pod, and this answer is the only sight of the message meant for it
			// that no daemon answers: the wake is reported so the pod comes back, whether its
			// record lets the message be stored for it below or the 404 here leaves the sender's
			// next attempt to reach it.
			reportAgentWake(d.wakes, logger, targetSession)
			// The wake is what this message costs its sender, whatever is answered below, but for
			// a publish the bus refused because a narrowing began after the check above, which
			// sent nothing and costs nothing (senderCharge.published).
			charge.woke()
			if !recorded {
				record.refuseWith(w, http.StatusNotFound, outcomeNoLiveSession, noLiveSession(d.sessions, targetSession, target, recipientState))
				return
			}
		} else if err != nil {
			record.refuseBusUnavailable(w, err)
			return
		}
		// A target with an entry is judged by the entry, one with only a record by the record:
		// the two carry different words for the same capabilities, and only one of them is the
		// target's.
		var verdict forwardVerdict
		if hasEntry {
			verdict = deliveryModeVerdict(targetSession, target, item.Payload)
		} else {
			verdict = stoppedDeliveryModeVerdict(targetSession, known, item.Payload)
		}
		if verdict.refusal != "" {
			record.refuse(w, http.StatusForbidden, outcomeCapabilityRefused, verdict.refusal)
			return
		}
		// The connection probe runs on a goroutine of its own while this one stamps, in the second
		// the two share (connectionProbeTimeout, on the listener's clock). It is sent only for a
		// target whose entry records consumer delivery, whose plugin subscribes its relay subject
		// before it registers: a target with no entry is stopped with nobody asked, and an entry an
		// older listener wrote without the field counts as connected while it holds that entry. A
		// probed target whose probe passed but whose entry advertises no delivery mode is
		// no_receiver: its plugin holds the relay subject, but nothing writes a message into its
		// conversation now.
		probed := hasEntry && target.Delivery == session.DeliveryConsumer
		connected := make(chan bool, 1)
		if probed {
			go func() { connected <- probeSessionConnection(ctx, d.clk(), d.client, targetSession, logger) }()
		} else {
			connected <- hasEntry
		}
		item.Sender = senderStamp(ctx, d.clk(), d.registry, d.sessions, item.SourceSession)
		state, lastSeen := sessionStateConnected, target.UpdatedAt
		if !hasEntry {
			lastSeen = known.LastSeen
		}
		switch {
		case !<-connected:
			state = sessionStateStopped
		case probed && len(target.Capabilities) == 0:
			state = sessionStateNoReceiver
		}
		if request.ConnectedOnly && state == sessionStateStopped {
			record.refuse(w, http.StatusConflict, outcomeSessionStopped, "the session is stopped")
			return
		}
		duplicate, err := publishHeld(ctx, d.client, d.client.PublishAckWithin, record, senderOf(r, item), &item)
		if err != nil {
			record.refuseBusUnavailable(w, err)
			return
		}
		// Counted here, and only here: the send is accepted and the stream has stored it. A
		// publish the bus refused stored nothing, and a duplicate the stream recognised stored
		// nothing new, so neither is a message now waiting for a session that stopped answering,
		// which is what the counter's name and help say it counts.
		if recipientState == session.Unresponsive && !duplicate {
			d.sendsToUnresponsive.Inc()
		}
		// A no_receiver answer names no recipient_state (listenerwire.SendResponse.RecipientState):
		// the entry's age may read live, and no message reaches that session's conversation now.
		answered := recipientState
		if state == sessionStateNoReceiver {
			answered = ""
		}
		record.accept(w, listenerwire.SendResponse{
			Envelope:       item,
			ExpectsReply:   expectsReplyAnswer(body.ExpectsReply, item.ExpectsReply),
			Recipient:      targetSession,
			RecipientState: answered,
			State:          state,
			LastSeen:       lastSeen,
			Duplicate:      duplicate,
		})
	}
}

// daemonCleanStopSkew is how far past this listener's clock a Legion daemon's clean stop may date
// its moment. The daemon dates it by its own clock when the process ended (packages/daemon's
// notify.DeleteConditions), so the bound catches only a daemon whose clock runs well ahead. It does
// not narrow what the token can do: a stop dated at this listener's now already removes every
// registration written before the request arrives, so a daemon's token can remove the current
// registration of any session, of any project, as the shared bearer it replaces can. Only the
// narrowing to sessions of the daemon's own project, which needs the session record to carry its
// projects, will bound that.
const daemonCleanStopSkew = 5 * time.Minute

// notRegisteredAfter is a delete's if_not_registered_after: the moment it names in unix
// milliseconds, whether the request names one, and whether the value is a positive whole count
// of milliseconds.
func notRegisteredAfter(r *http.Request) (millis int64, named, valid bool) {
	asked := strings.TrimSpace(r.URL.Query().Get("if_not_registered_after"))
	if asked == "" {
		return 0, false, false
	}
	millis, err := strconv.ParseInt(asked, 10, 64)
	return millis, true, err == nil && millis > 0
}

// daemonCleanStop reports whether r is a Legion daemon's clean stop of a session's registration,
// which a daemon's own token may make for another session (daemonCaller): a request whose
// if_not_registered_after is valid (notRegisteredAfter) and no more than daemonCleanStopSkew past
// now. A malformed value is no stop: the route then answers it as any other token's request, 403
// for another session and otherwise the 400 it gives such a value.
func daemonCleanStop(r *http.Request, millis int64, valid bool, now time.Time) bool {
	return valid && millis <= now.Add(daemonCleanStopSkew).UnixMilli() && daemonCaller(r)
}

// deleteSessionHandler removes a live session registration at shutdown, and answers 200 whether or
// not there was one to remove. A caller that cannot afford to remove a registration another
// process wrote names the condition its delete holds under, and then the registration is removed
// only while the stored entry meets it (session.SessionRegistry.DeleteIf), under one
// compare-and-swap at the revision the condition was read at. There are two:
//
//   - client_instance_id names the client instance that is leaving, and the registration is
//     removed only while it carries that id or carries none. A Claude Code /clear handoff
//     deregisters the session it hands off from before it claims that session's role, and the
//     entry under that id can by then be another process's live registration, which the handoff
//     must leave alone instead of clearing the predecessor its claim is then weighed against.
//   - if_not_registered_after names the moment the delete belongs to, in unix milliseconds, and
//     the registration is removed only while it was last written at or before it. It is the
//     Legion daemon's clean stop of a role whose agent process has ended (dispatch://INFRA-392):
//     a death a probe judged, whose moment is the probe's, or a suspension whose stop ended a live
//     process, whose moment is when that stop returned. A relaunch of the claim registers the
//     same session id again, in the very decision that asks for a death's stop or at a later
//     wake or resume of a suspended claim, so a stop that lands after the relaunch has registered
//     must leave that live registration alone. A value that is not a positive whole number of
//     milliseconds is a 400, since a caller that names a condition and has it silently dropped
//     would delete exactly what it asked to keep.
//
// A request naming either condition answers {"deleted":true} for a registration that is gone and
// {"deleted":false} with a reason for one that stayed, both 200: the caller has nothing to retry
// either way. Each outcome that keeps the entry gets its own reason, because they are separate
// facts: one knows another client instance owns the registration, one that the registration is
// newer than the delete, and the last — a delete that lost both compare-and-swaps — read an entry
// this very caller may own and says only that the registration changed under it. A request naming
// no condition at all removes the registration whoever wrote it, and answers 200 with no body, as
// this route always has. The delete runs within sendRequestBudget of the request's own context, so
// one the bus does not answer is the bus-unavailable 503 with Retry-After: 1 inside the caller's
// attempt (writeStoreError).
//
// A registration this route removed takes its session consumer with it
// (sessionDelivery.deleteAfterAnswer), so the consumer holds a slot of the stream's consumer
// cap no longer: after the unconditional delete, and after a conditional one answered
// session.EntryDeleted. The answer is written first and that delete runs after it, off this
// handler's goroutine, because a handler holds its written response until it returns: the
// delete waits on the session's lock with no bound of its own and then makes the bucket read
// that confirms the session is gone, the delete, which records the consumer's resume floor
// first, and the repair's own calls under a budget of its own, after a KV delete that may already
// have spent sendRequestBudget, so a deregistration that succeeded would read as failed to a
// caller whose attempt ends at 5 s (LISTENER_CALL_TIMEOUT_MS). The shutdown waits for a delete
// still running before it drains the connection it runs on, and one the listener was too late to
// start is logged and left to the sweep (sessionDelivery.awaitDeletes).
//
// Which consumer that delete removes is settled under the session's lock rather than by the
// outcome above: it reads the session bucket again there, from the leader of that bucket's
// stream, and deletes only where the bucket holds no record at all
// (sessionDelivery.deleteConsumer). So an outcome that keeps the entry keeps the consumer, a
// live registration standing behind it — another client instance's, a later one's, or the one a
// lost race read — and so does a registration that landed between this route's own delete and
// that lock: the relaunch behind an if_not_registered_after stop, whose entry this route read
// before the relaunch wrote its own. That registration's own write is what the read must see,
// which is why it is the leader's: a direct get of a replicated bucket is answered by any copy
// near enough to current, and one that has not applied the write yet would answer not found for
// a session that is live. A registration another listener landed between that read and the
// delete itself is given its consumer back there and then: the delete reads the record again
// once it has removed the consumer and creates it for a session whose record is there, at the
// floor it read before removing it (sessionDelivery.repairRegistered). The request answers
// exactly as it did before whether that delete ran, stood down or failed: the entry is gone,
// which is what the caller asked for, and the listener's sweep and the server's inactivity
// threshold each reach a consumer left behind.
//
// A request presenting a broker access token may remove only the registration of the session
// that token names, and is refused 403 for any other (sessionNotBound): this route acts as the
// session it names. The Claude Code /clear handoff still deregisters its predecessor, since it
// does so while it is still that session. A Legion daemon's own token (daemonCaller) is the one
// exception, and only for the clean stop (daemonCleanStop): the session it stops is a role's whose
// process ended, never the daemon's own, and the shared bearer it replaces makes that stop for any
// session. Its unconditional delete, a delete naming a client instance alone, and a stop whose
// moment is far past this listener's clock are held to its own session like every other token's.
// That keeps the route's form, not a narrower power: a stop dated now removes any registration
// standing when it arrives (daemonCleanStopSkew).
//
// A delete that removed an entry this listener's cache held moves the session's known-session
// record on, keeping its topics (session.KnownSessions.TouchWithin, which writes whatever the
// refresh-age throttle would say): the session stopped cleanly, and a publish on a topic it
// followed still counts it as a recipient, since Envoy keeps its messages for 72 hours and it can
// run again under the same id. A delete that removed nothing leaves the record alone, and a known
// store whose bucket this listener has not opened does nothing at all; neither outcome changes
// this answer.
func deleteSessionHandler(d *listenerDeps, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		sessionID := strings.TrimPrefix(r.URL.Path, "/v1/sessions/")
		if sessionID == "" {
			writeJSONError(w, http.StatusBadRequest, "session_id is required", "session_id")
			return
		}
		// The daemon's clean stop is decided before sessionNotBound, which logs every refusal it
		// makes, so the stop it admits writes no line calling it another session's act. The moment
		// is read once, so the check and the delete act on the same one.
		moment, named, valid := notRegisteredAfter(r)
		if !daemonCleanStop(r, moment, valid, time.Now()) {
			if refusal := sessionNotBound(r, logger, sessionID); refusal != "" {
				writeJSONError(w, http.StatusForbidden, refusal, "session_id")
				return
			}
		}
		conditions := session.DeleteConditions{ClientInstanceID: strings.TrimSpace(r.URL.Query().Get("client_instance_id"))}
		if named {
			if !valid {
				writeJSONError(w, http.StatusBadRequest,
					"if_not_registered_after must be a unix timestamp in milliseconds", "if_not_registered_after")
				return
			}
			conditions.NotRegisteredAfter = moment
		}
		// Use the listener's clock so a test can hold the request budget open.
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		// Whether the delete removes an entry is read before it runs: Delete is idempotent and
		// EntryDeleted counts a key that was already absent, so neither answer tells a stop from
		// a repeat of one. A session this listener never held is left alone, with no write. The
		// read is of this listener's session cache, whose only error is a key it does not hold
		// (session.SessionRegistry.Get), and that cache trails the bucket: a session registered
		// through another listener, or one this cache has not caught up with since its
		// connection came back, reads here as one this listener never held and is left alone
		// too. That is deliberate - the record of such a session is the owning listener's to
		// move on, and one nobody moves on ages out of the 30 days on its own, which no delivery
		// depends on.
		_, entryErr := d.sessions.Get(sessionID)
		held := entryErr == nil
		recordStop := func() {
			if !held {
				return
			}
			if err := d.known.TouchWithin(ctx, sessionID); err != nil {
				logger.Warn("known-session record not moved on at a clean stop",
					slog.String("session_id", sessionID), slog.String("error", err.Error()))
			}
		}
		// The consumer's delete is made outside the request's own context, and after the
		// answer: the entry is gone whatever the caller does next, a plugin that goes away as
		// its deregistration answers - the shutdown this route mostly serves - must not leave
		// the consumer behind for the sweep, and no caller waits on it.
		deleting := context.WithoutCancel(r.Context())
		if conditions == (session.DeleteConditions{}) {
			// A session the registry no longer holds (nats.ErrKeyNotFound) is the success this
			// route has always answered, and it leaves no registration standing either, so its
			// consumer goes too.
			if err := d.sessions.Delete(ctx, sessionID); err != nil && !errors.Is(err, nats.ErrKeyNotFound) {
				writeStoreError(ctx, w, err, listenerwire.FaultStatus)
				return
			}
			recordStop()
			w.WriteHeader(http.StatusOK)
			d.consumers.deleteAfterAnswer(deleting, d, sessionID)
			return
		}
		outcome, err := d.sessions.DeleteIf(ctx, sessionID, conditions)
		if err != nil {
			writeStoreError(ctx, w, err, listenerwire.FaultStatus)
			return
		}
		switch outcome {
		case session.EntryDeleted:
			recordStop()
			writeJSON(w, http.StatusOK, listenerwire.DeleteSessionResponse{Deleted: new(true)})
			d.consumers.deleteAfterAnswer(deleting, d, sessionID)
		case session.EntryKeptForAnotherInstance:
			writeJSON(w, http.StatusOK, listenerwire.DeleteSessionResponse{
				Deleted: new(false),
				Reason:  "the registration belongs to another client instance",
			})
		case session.EntryKeptForALaterRegistration:
			writeJSON(w, http.StatusOK, listenerwire.DeleteSessionResponse{
				Deleted: new(false),
				Reason:  "the registration was written after the moment the delete belongs to",
			})
		default:
			// session.EntryKeptAfterLostRace: the entry met every condition and both
			// conditional deletes lost to a write that landed under them, this caller's own
			// heartbeat among the likeliest, so the only true thing to say is that it stayed
			// and changed. session.EntryUnanswered never reaches here: it comes with the
			// error answered above.
			writeJSON(w, http.StatusOK, listenerwire.DeleteSessionResponse{
				Deleted: new(false),
				Reason:  "the registration changed while it was being removed",
			})
		}
	}
}

// dispatchPostField is the publish route's request field naming the Dispatch post a role publish
// delivers (listenerwire.PublishRequest.DispatchPost), as the route's refusals name it.
const dispatchPostField = "dispatch_post"

// refuseDispatchPost answers a publish carrying a Dispatch post (request.DispatchPost), before
// anything is read, when the route does not take it, and reports whether it answered; a publish
// that carries none is never answered here. The post is taken from Dispatch's own principal alone,
// as a send's role mark is (dispatchFieldRefusal): from any other caller, and on a listener that
// names no Dispatch principal, it is the 403 naming the field. Dispatch's own publish that carries
// it is the 400 naming the field when it is not one Dispatch makes for a role's first holder
// (publishForRole in internal/dispatch/api): a topic that is not a role's, a source other than
// dispatch, a source_session named, or a post that is no comment or message named by its UUID
// (bus.ValidDispatchPost). A post the route takes is written into the envelope as its
// source_event_id (bus.DispatchPostEventID), which is what keeps the copy though it names no
// source session (roleSend.keepTellsNobody) and what tells Dispatch the end of its hour
// (bus.KeptCopyDispatchDelivery).
func refuseDispatchPost(w http.ResponseWriter, r *http.Request, d *listenerDeps, record *requestRecord, request listenerwire.PublishRequest) bool {
	post := request.DispatchPost
	if post == nil {
		return false
	}
	if refusal := dispatchFieldRefusal(r, d.dispatchPrincipal, dispatchPostField); refusal != "" {
		record.refuse(w, http.StatusForbidden, outcomeCapabilityRefused, refusal, dispatchPostField)
		return true
	}
	var message string
	switch {
	case !strings.HasPrefix(request.Topic, contracts.RoleTopicPrefix):
		message = dispatchPostField + " is taken only on a publish to a role's topic (" + contracts.RoleTopicPrefix + "<role>)"
	case request.Source != "dispatch":
		message = dispatchPostField + " is taken only on a publish whose source is dispatch"
	case request.SourceSession != "":
		message = dispatchPostField + " is taken only on a publish that names no source_session"
	case !bus.ValidDispatchPost(*post):
		message = fmt.Sprintf("%s names no Dispatch post: its kind must be %s or %s and its id a UUID in lower case, not kind %q and id %q",
			dispatchPostField, listenerwire.DispatchPostComment, listenerwire.DispatchPostMessage, post.Kind, post.ID)
	default:
		return false
	}
	record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, message, dispatchPostField)
	return true
}

// publisherLanes are the two lanes of notifications.> that one publisher alone writes, each with
// the source that publisher alone writes under and the publisher the route's refusals name. The
// Legion daemon trusts an event on Dispatch's lane as Dispatch's, and it applies a merge and a
// deciding review from an event on GitHub's lane; Envoy's clients show an envelope of source
// dispatch as Dispatch's delivery and one of source github as GitHub's event
// (packages/envoy-client's delivery.ts and dispatch-subscribe.ts). The publish deny of every
// other user's grant refuses a direct publish on either lane (packages/envoy/natsgrant,
// dispatchLane and githubLane), and no grant reads an envelope's source. No grant can refuse a
// caller of this route on the two listeners whose own user holds a lane: the listener beside
// envoy-dispatch, which shares Dispatch's user, and the webhook listener. Each publisher writes
// its lane straight to NATS, so no caller of this route needs either lane, nor either source but
// Dispatch for its delivery of a post (refuseDispatchPost, publisherSourceRefusal).
var publisherLanes = []struct{ prefix, source, publisher string }{
	{bus.DispatchTopicPrefix, "dispatch", "Dispatch"},
	{contracts.GithubTopicPrefix, "github", "the listener that receives GitHub's webhook"},
}

// publisherSourceRefusal is why a message under source, a source one publisher alone writes under
// (publisherLanes), is refused, or "" for every other source. The source is trimmed as
// edgeSenderRefusal trims it, so " dispatch " is refused as dispatch is.
func publisherSourceRefusal(source string) string {
	source = strings.TrimSpace(source)
	for _, lane := range publisherLanes {
		if source == lane.source {
			return "source " + source + " is refused: only " + lane.publisher + " writes it, and a session reads a message under it as that publisher's own; name source agent, or none"
		}
	}
	return ""
}

// publishHandler rejects a body under a source one publisher alone writes (publisherSourceRefusal),
// on every topic, agent-targeted topics (must use /v1/messages/send instead), Dispatch's lane and
// GitHub's lane (publisherLanes), the Legion wake subject and the listener's own lanes, the kept,
// resume and takeover ones, and sends the envelope. A role topic is forwarded to its holder,
// answered once confirmed or when publishDeliveryWindow from the request's arrival has passed
// (sendToRole in confirmed.go); a topic the stream captures is answered once the stream stored it,
// with the counts of the sessions it is for (recipientCounts), or, where the publish goes over
// core NATS in a roll (bus.Client.PublishTakesJetStream), once the server took it, which the
// stream stores just after, with neither count. A notifications. topic no stream subject captures
// is refused by name, since nothing would store it for a session to read
// (bus.Client.ReachesNoSession), once bus.SubjectsAsk.Uncaptured agrees, and a topic this build
// stores that the deployed stream does not capture is answered the not-sent 503 (notSentPrefix).
// An explicit dedupe_key is used verbatim (a re-send a receiver's own dedupe recognises); it is
// mutually exclusive with idempotency_key, may not begin with roleForwardDedupePrefix, the mark
// the role arbiter drops on sight, and may not ride a dispatch envelope. Every host drops a repeat
// of any dispatch key (contracts.DedupeKeyNamesTheUpstreamEvent), and Dispatch's outbox keys are
// sequential (dispatch-<event id>), so a caller that chose one could make a host drop the real
// event it names. The one dispatch envelope this route takes is Dispatch's delivery of a post,
// from Dispatch's own principal (refuseDispatchPost), and Dispatch never needs this route's key:
// its outbox publishes to the bus directly and its sends go through /v1/messages/send, whose key
// is the listener's. Like the send route, it answers through record, which writes this route's one
// line per request with the answer; a confirmed send answers through it too.
//
// A publish to a topic the stream captures that the stream answers as a duplicate - a repeat whose
// dedupe key names its event (contracts.DedupeKeyNamesTheUpstreamEvent), such as one under the
// same idempotency_key the shared transport mints, which the route makes the minted dedupe key
// publish.<key>, and so the same message id - stored nothing new, and is answered 200 with
// duplicate and the copy the stream holds, read back at the sequence the verdict named
// (publishHeld), as the send route answers its own repeat: never the envelope built for the
// repeat, whose event_id no stored message carries. A copy that cannot be read is the 503 with
// Retry-After: 1 under storedCopyUnreadablePrefix.
//
// After the refusal of a topic no stream subject captures, a message of an agent session whose
// count under the operator's sender limit is empty is the 429 refuseSenderRateLimited writes, with
// no holder resolved, nothing kept, no wake reported and nothing stored (senderLimit.admit). The
// stream's answer to the publish of a counted message to a topic the stream captures marks what it
// costs its sender, by the rule the send route shares (senderCharge.published): a copy the stream
// stored or may have stored costs one, and a copy it already held, or a publish that sent nothing,
// costs nothing. A role send marks its own (roleSend).
//
// keep is this route's own request field, meaningful only for a role topic, and unset means true:
// a role message the listener cannot deliver because no live session holds the role - no claim,
// or a claim whose holder is not live - is kept on the role's kept lane for an hour and handed to
// the role's next live holder, and the send is answered 202 kept, with the copy's kept_until,
// rather than 404 (roleSend.kept). A sender that holds a queue of its own and must get the 404
// passes keep: false, which keeps nothing and answers 404 unclaimed or holder_lapsed. It is read by
// this route's give-up alone (roleSend.noHolder) and rides no envelope, which travels on to the
// holder and back in the answer. A role token no claim can name keeps nothing either, which the
// keep itself refuses, for this route and the role lane alike (keepForNextHolder), and neither does
// a send that names no source session, whose copy's expiry no dead letter could report
// (roleSend.keepTellsNobody): both are answered that 404. The one send that names no source session
// and is kept is Dispatch's delivery of a post (dispatch_post, refuseDispatchPost), whose copy's
// end the walk tells Dispatch with an expiry notice instead (bus.KeptCopyDispatchDelivery). A
// Dispatch of an earlier release sends no post, and its publish under source dispatch is the 400
// naming source every publish under a publisher's source gets; a publish of this release's
// Dispatch to a listener of an earlier release, which ignores the field, is answered that 404 as
// before.
func publishHandler(d *listenerDeps, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// The topic publish's budget, and the role publish's first resolution and its delivery
		// window (publishDeliveryWindow), count from arrival on the route's clock (listenerDeps.clk):
		// the real clock in production.
		arrived := d.clk().Now()
		record, w := beginMessageRoute(w, r, logger, publishRoute)
		if r.Method != http.MethodPost {
			record.refuse(w, http.StatusMethodNotAllowed, outcomeInvalidRequest, "method not allowed")
			return
		}
		var request listenerwire.PublishRequest
		if status, message := readAPIBody(w, r, &request); status != 0 {
			record.refuseBody(w, status, message)
			return
		}
		// The topic is recorded as the envelope will carry it, untrimmed, so a request refused for
		// the spelling of its topic records the spelling that was refused.
		record.lane = request.Topic
		record.source, record.sourceSession = request.Source, request.SourceSession
		if refusal := sessionNotBound(r, logger, strings.TrimSpace(request.SourceSession)); refusal != "" {
			record.refuse(w, http.StatusForbidden, outcomeCapabilityRefused, refusal, "source_session")
			return
		}
		if refuseDispatchPost(w, r, d, record, request) {
			return
		}
		// At the edge a publish is the session's own, as a send is (edgeSenderRefusal).
		if refusal := edgeSenderRefusal(r, strings.TrimSpace(request.Source), strings.TrimSpace(request.SourceSession)); refusal != nil {
			record.refuseWith(w, refusal.status, outcomeCapabilityRefused, refusal.body)
			return
		}
		// Source dispatch and source github are their publishers' own (publisherLanes): a session
		// reads a message under either as that publisher's, so the route takes neither from any
		// caller, on any topic, before any refusal of the topic. The one publish under source
		// dispatch it takes is Dispatch's delivery of a post, which refuseDispatchPost took from
		// Dispatch's own principal alone above.
		if request.DispatchPost == nil {
			if refusal := publisherSourceRefusal(request.Source); refusal != "" {
				record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, refusal, "source")
				return
			}
		}
		if strings.TrimSpace(request.Topic) == "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "topic is required", "topic")
			return
		}
		if strings.TrimSpace(request.Message) == "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "message is required", "message")
			return
		}
		// At the edge a session publishes a role subject of its project and nothing else
		// (edgePublishRefusal), decided before any other rule of this route so that what it may
		// not publish is refused with the edge's reason whatever else is wrong with it.
		if refusal := edgePublishRefusal(r, request.Topic); refusal != nil {
			record.refuseWith(w, refusal.status, outcomeNotInProject, refusal.body)
			return
		}
		if !strings.HasPrefix(request.Topic, bus.NotificationTopicPrefix) {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "topic must begin with "+bus.NotificationTopicPrefix, "topic")
			return
		}
		if strings.HasPrefix(request.Topic, contracts.AgentTopicPrefix) {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "cannot publish to agent topics; use /v1/messages/send for direct agent messages")
			return
		}
		// Dispatch's lane and GitHub's lane are refused by name, as the agent topics are: the Legion
		// daemon acts on an event there as its publisher's own, and on the listener beside
		// envoy-dispatch and on the webhook listener no grant refuses a caller of this route the
		// lane (publisherLanes).
		for _, lane := range publisherLanes {
			if strings.HasPrefix(request.Topic, lane.prefix) {
				record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest,
					"cannot publish to "+lane.prefix+" topics; "+lane.publisher+" alone publishes that lane: publish it straight to NATS with the lane's own user", "topic")
				return
			}
		}
		// The wake subject is this listener's own report of a released Legion pod, and a Legion
		// daemon acts on what it reads there: it wakes the pod a role token or a session names,
		// and it holds its whole release gate open on a `listener_ready` report's clock. A caller
		// of this route chooses every field of the envelope and the payload, source "envoy"
		// included, so a session that could publish here — a prompt-injected one among them —
		// could wake pods at will and keep that gate open with a report dated in the future. Only
		// the listener publishes it, and it does so directly (wake.go).
		if strings.TrimSpace(request.Topic) == bus.LegionWakeTopic {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest,
				"cannot publish to "+bus.LegionWakeTopic+"; the listener alone reports a Legion pod wake", "topic")
			return
		}
		// A lane of the listener's own is refused, and named in the refusal as the stream itself
		// spells it, by the one call that covers every one of them (bus.ListenerOwnLaneOf), so a
		// lane the stream gains is refused and named here with
		// nothing written out a second time. What each holds says why: the kept lane holds the
		// copies the listener keeps for a role's next holder and the cursors of its drains, so
		// a bearer publishing there could rewind a role's drain or put a copy of its own on the
		// lane; the resume lane holds its record of where a deleted session consumer stopped,
		// which is where that session's consumer is created again, so one publishing there
		// would choose where another session's delivery resumes and make it miss every message
		// stored before that floor or read again what it has read.
		if lane := bus.ListenerOwnLaneOf(request.Topic); lane != "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest,
				"cannot publish to "+lane+" topics; that lane is the listener's own, holding the copies it keeps for a role's next holder with the cursors of its drains, or its record of where a deleted session consumer stopped, and the listener alone writes it", "topic")
			return
		}
		message, field, bodyExpectsReply := validateMessageBody(request.MessageBody)
		if message != "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, message, field)
			return
		}
		if request.DedupeKey != "" && request.IdempotencyKey != "" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "dedupe_key and idempotency_key are mutually exclusive", "dedupe_key", "idempotency_key")
			return
		}
		if strings.HasPrefix(request.DedupeKey, roleForwardDedupePrefix) {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "dedupe_key must not begin with the reserved prefix "+roleForwardDedupePrefix, "dedupe_key")
			return
		}
		if request.DedupeKey != "" && request.Source == "dispatch" {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, "dedupe_key cannot be chosen for a dispatch envelope", "dedupe_key")
			return
		}
		dedupeKey := bus.PublishDedupePrefix + id.New()
		switch {
		case request.DedupeKey != "":
			dedupeKey = request.DedupeKey
		case request.IdempotencyKey != "":
			dedupeKey = bus.PublishDedupePrefix + request.IdempotencyKey
		}
		item := contracts.MessageEnvelope(listenerMessage(request.MessageBody, bodyExpectsReply), request.Topic, dedupeKey)
		if request.DispatchPost != nil {
			item.SourceEventID = bus.DispatchPostEventID(*request.DispatchPost)
		}
		record.item = &item
		if err := item.Validate(); err != nil {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, err.Error())
			return
		}
		// Every topic that would deliver to no session is refused by name: a session reads
		// only what its own consumer holds, so such a publish would reach nobody, now or later;
		// nothing retries into success, so it is the 400 the refusals above answer rather than a
		// 504. Team topics are the namespace an agent names itself and the stream stores them
		// (bus.StreamSubjects). The role lanes bus.Client.ReachesNoSession excepts are forwarded
		// below. A topic the subjects this listener last read of the deployed stream leave
		// uncaptured is refused once a read of them that started after this request asked agrees
		// (bus.SubjectsAsk.Uncaptured), since during a roll the newer build's start adds its
		// subjects to the stream, and a publish through an older pod on a topic only they capture
		// is stored. A read that cannot be made - no connection, ctx ending first, a read that
		// fails - gives no refusal by name, since a refusal of a topic the stream does capture
		// loses the message, and a publish of one it does not reaches nobody either way. A NATS
		// user that may not read the stream refuses on the subjects it holds, which are all it
		// will ever have. The refusal comes before the sender limit's take, so such a publish keeps
		// its 400 at any count. That judgement, the transport's, the sender stamp's read and the
		// publish take this deadline from the caller's own context, so this route too answers a bus
		// it cannot reach rather than spend the caller's attempt; a role send takes its own.
		budget, cancelBudget := d.clk().WithDeadline(r.Context(), arrived.Add(listenerSendRequestBudget))
		defer cancelBudget()
		ctx, cancel := clock.WithShownDeadline(budget)
		defer cancel()
		if d.client.ReachesNoSession(request.Topic) && d.client.AskDeployedSubjects().Uncaptured(ctx, request.Topic) {
			record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest,
				"no stream subject captures "+request.Topic+", so no session would receive it; publish to a notifications.team.<name> topic instead", "topic")
			return
		}
		// A Legion role named under a project it does not work for is refused as POST
		// /v1/roles/set refuses its claim (roleLaneProjectError): its claim is keyed on the bare
		// name, so the send would reach the holder of the role's own project. It comes before the
		// sender limit's take, as every other refusal of the request's own fields does.
		if lane, isRole := strings.CutPrefix(request.Topic, contracts.RoleTopicPrefix); isRole {
			if err := roleLaneProjectError(lane); err != nil {
				record.refuse(w, http.StatusBadRequest, outcomeInvalidRequest, err.Error(), "topic")
				return
			}
		}
		charge, admitted := d.senderLimit.admit(w, r, record, item)
		if !admitted {
			return
		}
		defer charge.settle()
		if lane, ok := strings.CutPrefix(request.Topic, contracts.RoleTopicPrefix); ok {
			// The lane names its role in either form while every reader takes both: its project
			// and then the role, or the role alone. The claim this send resolves is the one that
			// name is keyed by (store.RoleClaimKeyOf, which store.Registry.ReadRole answers): the
			// bare name, or <project>.<role> for a free-form role under a project, never the
			// lane's tokens as they stand. A lane naming a valid role in the old form is counted
			// and named back in the answer's warnings with its new form (store.Registry.ReadRole):
			// this publisher is one the old form's refusal would stop.
			role, roleWarning := d.registry.ReadRole(lane, roles.Valid)
			var warnings []string
			if roleWarning != "" {
				warnings = []string{roleWarning}
			}
			// The send's window is armed on the route's clock and shown to nats.go as a deadline it
			// can read (clock.WithShownDeadline), as the topic publish's budget above is: on the real
			// clock it is the window itself, and on a test's fake it ends only where the test moves
			// the fake.
			window, cancelWindow := d.clk().WithDeadline(r.Context(), arrived.Add(publishDeliveryWindow))
			defer cancelWindow()
			ctx, cancel := clock.WithShownDeadline(window)
			defer cancel()
			// The request's keep flag is read by sendToRole and nowhere else: it belongs to this
			// route's give-up (roleSend.noHolder) rather than to the envelope, which travels on to
			// the holder and back in this route's own answer. No flag at all means keep, so every
			// publisher that sets none is unchanged.
			sendToRole(ctx, w, edgeScopeOf(r, nil), record, d, item, senderOf(r, item), request, role, arrived, warnings)
			return
		}
		// The send (bus.Client.PublishAckOn) and the counts take the transport's one judgement, on
		// the subjects that read kept, so a read landing between cannot set them apart. A core
		// answer leaves both counts out: no read for this request found the topic uncaptured, so
		// whether a stream stores the message is unknown (recipientCounts). The counts are of the
		// moment of the publish, read from memory alone but for a controller notice lane's role
		// claim, read once, so they cost any other publish below no JetStream request. Only this
		// branch counts: a role send names its holder, and a refused topic reaches nobody.
		jetStream := d.client.PublishTakesJetStream(ctx, item.Topic)
		recipients, connected := recipientCounts(r.Context(), d, item.Topic, item.SourceSession, jetStream)
		item.Sender = senderStamp(ctx, d.clk(), d.registry, d.sessions, item.SourceSession)
		if reportsPublishBusCalls() {
			logger.Info("listener publish entering bus call", slog.String("topic", item.Topic))
		}
		publish := func(ctx context.Context, item contracts.Envelope) (bus.StoredAck, error) {
			return d.client.PublishAckOn(ctx, item, jetStream)
		}
		duplicate, err := publishHeld(ctx, d.client, publish, record, senderOf(r, item), &item)
		if err != nil {
			if reportsPublishBusCalls() {
				logger.Info("listener publish bus call failed", slog.String("topic", item.Topic), slog.String("error", err.Error()))
			}
			record.refuseBusUnavailable(w, err)
			return
		}
		record.accept(w, listenerwire.PublishResponse{
			Envelope:            item,
			ExpectsReply:        expectsReplyAnswer(request.ExpectsReply, item.ExpectsReply),
			Recipients:          recipients,
			RecipientsConnected: connected,
			Duplicate:           duplicate,
		})
	}
}

// sessionInterestReadTimeout bounds sessionInfoFor's read of one session's interest record from
// the bucket, which a cache miss makes (store.Registry.Get bounds that read alone): a bucket that
// does not answer is reported a second in, rather than when the route's sendRequestBudget ends,
// and GET /v1/registry/<session_id>, whose session read may already have spent
// roleHolderReadTimeout (2 s), still answers inside that budget.
const sessionInterestReadTimeout = 1 * time.Second

// sessionInfoFor joins one session entry with its interest record's topics and the roles whose
// claims name it (store.Registry.RolesHeldBy), so a row of GET /v1/sessions and the single answer
// of GET /v1/registry/<session_id> are one shape built one way. A session holds a role exactly
// when the role's claim names it: a role topic its record keeps from a claim it lost gives it no
// role, and a claim it holds is reported whatever its record's topics are, or with no record at
// all. A claims view that is not complete (store.ErrRoleViewNotReady: still scanning, refilling a
// recreated bucket, or its watcher ended) is returned alone, as a read that did not answer, never
// as a session holding no roles. A session the interest registry holds no key for keeps the
// empty topics list sessionInfoWith gives it, never null: a session that registered and
// subscribed to nothing is not an error here, and a record whose topics are null leaves that list
// in place. The other answers about the record (interestReadAnswered) are returned with the
// session's info, its topics the empty list, so the caller can still show the session and name
// what the read answered. Every other error is a read that did not answer and is returned alone:
// a caller answers it as the bus-unavailable 503 and never as a row.
func sessionInfoFor(ctx context.Context, clk clock.Timeouts, registry *store.Registry, entry session.ListEntry) (listenerwire.SessionInfo, error) {
	held, err := registry.RolesHeldBy(entry.SessionID)
	if err != nil {
		return listenerwire.SessionInfo{}, err
	}
	info := sessionInfoWith(entry, held)
	readCtx, cancel := clock.WithShownTimeout(clk, ctx, sendRequestBound(sessionInterestReadTimeout))
	defer cancel()
	interest, err := registry.Get(readCtx, entry.SessionID)
	switch {
	case errors.Is(err, nats.ErrKeyNotFound):
		return info, nil
	case interestReadAnswered(err):
		return info, err
	case err != nil:
		return listenerwire.SessionInfo{}, err
	}
	if interest.Topics != nil {
		info.Topics = interest.Topics
	}
	return info, nil
}

// sessionInfoWith is the row entry makes, holding the roles it is given, and topics as the empty
// list, never null: the one shape both sessionInfoFor and listedSessionInfo fill in, each with
// the topics of the interest record its route may read. The entry's state is what its last
// registration says about the session, which every row carries so that a caller reading a list,
// or one session's answer, can tell a session that is answering from one that has stopped without
// comparing timestamps itself.
func sessionInfoWith(entry session.ListEntry, held []string) listenerwire.SessionInfo {
	return listenerwire.SessionInfo{
		SessionID:        entry.SessionID,
		State:            entry.State,
		MachineID:        entry.MachineID,
		Host:             entry.HostOrMachine(),
		TmuxPlace:        entry.TmuxPlace,
		Dir:              entry.Dir,
		Port:             entry.Port,
		Title:            entry.Title,
		Capabilities:     append([]string{}, entry.Capabilities...),
		SelfSubscribed:   entry.SelfSubscribed,
		Topics:           []string{},
		Roles:            held,
		UpdatedAt:        entry.UpdatedAt,
		LastSeen:         entry.UpdatedAt,
		Plugin:           entry.Plugin,
		PluginVersion:    entry.PluginVersion,
		Delivery:         entry.Delivery,
		ClientInstanceID: entry.ClientInstanceID,
	}
}

// interestReadAnswered reports whether err, from a read of an interest record other than the
// bucket's word that it holds no key (nats.ErrKeyNotFound), is an answer about that record, which
// a retry reads again: a record this build cannot decode (store.ErrMalformedInterest, the 500
// writeInterestRecordUnreadable writes), or a key the interest bucket refuses (bus.ErrRefused: a
// legacy id past envoy_interests' get bound that envoy_sessions still lists, or one outside
// nats.go's key alphabet, which GET /v1/interests/<session_id> answers as the 413 or 400
// writeBusUnavailable writes and the two session routes as a row whose topics are []). Any other
// error is a read that did not answer, whatever it names. In nats.go v1.55.0 that includes ctx's
// end (store.Registry.Get's bound, or the JetStream MaxWait context nats.go's direct get always
// runs under, so it always takes requestWithContext), nats.ErrConnectionClosed,
// nats.ErrDisconnected, nats.ErrNoResponders, and whatever nats.go's publish returns, the raw *net.OpError of a write
// buffer flushed onto a broken connection among them; the rule does not rest on that list being
// complete.
func interestReadAnswered(err error) bool {
	return errors.Is(err, store.ErrMalformedInterest) || errors.Is(err, bus.ErrRefused)
}

// writeInterestRecordUnreadable answers a read of one session's interest record that this build
// cannot decode (store.ErrMalformedInterest), for GET /v1/registry/<session_id> and GET
// /v1/interests/<session_id>. The bus answered, and will answer the same record again, so this is
// not the bus-unavailable 503: it is a 500 with no Retry-After, naming the session and the record,
// as writeRoleClaimUnreadable answers an unreadable role claim.
func writeInterestRecordUnreadable(w http.ResponseWriter, sessionID string, err error) {
	writeJSONError(w, listenerwire.FaultStatus, fmt.Sprintf(
		"envoy: the interest record of session %s is unreadable: %s", sessionID, err,
	))
}

// listedSessionInfo is sessionInfoFor for one row of GET /v1/sessions: its topics come from the
// interest copy alone (store.Registry.Cached), never the read-through Get, so a list makes no
// per-key bucket read, which over a slow KV leader would hold the answer for seconds per row.
// listedSessions has already checked that the copy can be served, so a session it holds no
// interest for subscribed to nothing, and its row carries topics as the empty list
// sessionInfoWith gives it, as does one whose record's topics are null. The roles are the ones
// whose claims name the session, as every other answer's are (sessionInfoFor); the list reads
// them for every row in one pass (store.Registry.RolesBySession), and a claims view that cannot
// answer refuses that pass, as a read that did not answer, before any row is built.
func listedSessionInfo(registry *store.Registry, entry session.ListEntry, held []string) listenerwire.SessionInfo {
	if held == nil {
		// A session no claim names is absent from that pass's map, and its row says "no roles"
		// with an empty list, as a per-session read does; a null there would be a changed answer
		// for every session that holds no role.
		held = []string{}
	}
	info := sessionInfoWith(entry, held)
	if interest, found := registry.Cached(entry.SessionID); found && interest.Topics != nil {
		info.Topics = interest.Topics
	}
	return info
}

// listedSessions is the one listing of sessions, which GET /v1/sessions answers and the
// envoy_active_sessions gauge counts: the session copy's rows, once both copies a row is built from
// can be served. A row joins the interest copy for its topics, so a session copy that can be
// served beside an interest copy that cannot would answer rows stripped of their subscriptions.
// Servable reads each watcher's state only, never a cache, so the check takes no cache lock. Its
// error is kvwatch.ErrRefilling while either copy cannot be served (writeListRefilling).
//
// It lists the live sessions, and with include the unresponsive ones too
// (session.IncludeUnresponsive). The default stays live-only because almost every caller of this
// route is choosing a session to address now; a caller that must see, or route to, a session that
// has stopped answering asks for it by name.
func listedSessions(registry *store.Registry, sessions *session.SessionRegistry, include ...session.ListOption) ([]session.ListEntry, error) {
	if err := registry.Servable(); err != nil {
		return nil, err
	}
	if err := sessions.Servable(); err != nil {
		return nil, err
	}
	return sessions.List(include...)
}

// listedSessionCount is how many live rows listedSessions would answer, counted under the session
// copy's shared lock with no list built: the gauge wants the number alone (registerListGauges),
// and it counts the sessions that are answering, never the stalled ones a caller may still
// address. It refuses for the same reasons a list does, so a copy that cannot be served records
// no sample rather than a count of part of a bucket.
func listedSessionCount(registry *store.Registry, sessions *session.SessionRegistry) (int, error) {
	if err := registry.Servable(); err != nil {
		return 0, err
	}
	if err := sessions.Servable(); err != nil {
		return 0, err
	}
	return sessions.LiveCount(), nil
}

// includes reports whether the include selector both session routes take names value. The
// selector is a comma-separated list of states asked for beside the live sessions, and an unknown
// value is ignored rather than refused: a caller asking for something this build does not know
// still gets the live sessions, which is what it would have got without the selector.
//
// include=unresponsive asks for the sessions that have stopped answering beside the live ones.
// stopped, which only GET /v1/registry/<session_id> takes, asks for a session the registry holds
// no entry for within the accepted states, and that the known-session store still knows, to be
// answered 200 with that record (listenerwire.StoppedSessionInfo) rather than 404. Dispatch's
// delivery asks for it and nothing else does, so an issue claim's holder, a role resolution and
// the session list never see a stopped session; GET /v1/sessions ignores it, as it ignores every
// value it does not know.
func includes(r *http.Request, value string) bool {
	return slices.Contains(strings.Split(r.URL.Query().Get("include"), ","), value)
}

// sessionsHandler answers GET /v1/sessions with listedSessions, enriching each row from the
// interest copy and the role claims alone (listedSessionInfo). Each row carries the state its
// last registration puts it in and that registration as last_seen, and with include=unresponsive
// the sessions that have stopped answering are listed too. Each row's roles are those whose
// claims name the session; a claims view that cannot answer is a read that did not answer and
// ends the request with the bus-unavailable 503. While either copy cannot be served it answers
// the refilling 503 (writeListRefilling), never a list that could be missing a live agent.
// repositories is the edge listener's repository reader, nil on every other listener: at the edge
// a row shows only the topics of the token's projects (edgeShownTopics).
func sessionsHandler(registry *store.Registry, sessions *session.SessionRegistry, repositories *edgeRepositories) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		var include []session.ListOption
		if includes(r, string(session.Unresponsive)) {
			include = append(include, session.IncludeUnresponsive())
		}
		entries, err := listedSessions(registry, sessions, include...)
		if errors.Is(err, kvwatch.ErrRefilling) {
			writeListRefilling(w)
			return
		}
		if err != nil {
			writeJSONError(w, listenerwire.FaultStatus, err.Error())
			return
		}
		held, err := registry.RolesBySession()
		if err != nil {
			writeBusUnavailable(w, err)
			return
		}
		dirFilter := r.URL.Query().Get("dir")
		titleFilter := r.URL.Query().Get("title")
		result := make([]listenerwire.SessionInfo, 0, len(entries))
		// At the edge the list holds the sessions of the token's projects alone, each with the
		// roles and the topics of those projects alone (edgeScope), each session shown confirmed by
		// its stored record (edgeScope.showsConfirmed), every read inside one bound, so a list the
		// leader did not answer is this route's bus-unavailable 503 inside that bound, never a
		// session silently dropped from the list.
		scope := edgeScopeOf(r, repositories)
		ctx, cancel := context.WithTimeout(r.Context(), sendRequestBound(roleHolderReadTimeout))
		defer cancel()
		for _, entry := range entries {
			if !strings.Contains(entry.Dir, dirFilter) || !strings.Contains(entry.Title, titleFilter) {
				continue
			}
			shown, err := scope.showsConfirmed(ctx, sessions, entry.SessionID, entry.SessionEntry)
			if err != nil {
				writeBusUnavailable(w, err)
				return
			}
			if !shown {
				continue
			}
			info := listedSessionInfo(registry, entry, scope.roles(held[entry.SessionID]))
			info.Topics = scope.topics(entry.SessionID, info.Topics)
			result = append(result, info)
		}
		writeJSON(w, http.StatusOK, result)
	}
}

// sessionRegistrationView is the one value the view selector of GET /v1/registry/<session_id>
// takes: the registration-only answer writeSessionRegistration writes. Any other value is
// refused 400 naming the selector, as if_not_registered_after refuses a value it cannot read
// (deleteSessionHandler), because a caller whose selector was silently dropped would be handed
// the heavy answer it asked not to have and would read that answer's 503 as its own session's.
const sessionRegistrationView = "registration"

// writeSessionRegistration answers GET /v1/registry/<session_id>?view=registration: the stored
// registration alone, for the caller that names its client instance in a delete that follows
// (the Legion daemon's clean stop of a dead role). It answers whenever the session bucket
// answers, because it makes no other read: no claims view is read and no interest record, where
// the full answer reads both (sessionInfoFor) and so turns a claims view that is still refilling
// into a 503 and a record this build cannot decode into a 500.
//
// The entry is read from the session bucket stream's leader and never from this listener's cache
// or a copy of the bucket (bucketSessionEntry), for the reason that function's own comment gives:
// a cached entry can carry a client instance id the session has since replaced, or none where the
// bucket has one, and the one caller of this view decides a delete on that id. A replaced id would
// have the listener keep the stop as another client instance's, which is the symptom this view is
// here to end.
//
// No state filter applies: every entry the bucket holds is answered 200 with the state its own
// record puts it in, gone included, so include=unresponsive decides nothing under this view. The
// caller is deciding whether to remove a registration, and a registration that exists is one it
// may remove whatever state it reads; a filter here would withhold exactly the records a stop is
// owed for.
//
// A key NATS refuses (bus.ErrRefused) is tested first, as the full view tests it first and for
// the same reason: the read reports a refused key as a missing one too, and an id NATS will never
// hold is the caller's own input, answered as the 413 or 400 writeBusUnavailable gives it. The
// bucket's word that it holds no record is the 404 the full view writes (noLiveSession), with
// session.Gone as the state a session with no record is in. Every other error is a read that did
// not answer, the bus-unavailable 503 with Retry-After: 1.
func writeSessionRegistration(ctx context.Context, w http.ResponseWriter, r *http.Request, d *listenerDeps, sessionID string) {
	entry, err := bucketSessionEntry(ctx, d.clk(), d.sessions, sessionID, sendRequestBound(roleHolderReadTimeout))
	hidden, hideErr := edgeScopeOf(r, nil).hidesConfirmed(ctx, d.sessions, sessionID, entry, err)
	switch {
	case errors.Is(err, bus.ErrRefused):
		writeBusUnavailable(w, err)
	case hideErr != nil:
		// The edge confirms a session it would show by its stored record (edgeScope.showsConfirmed);
		// a read that did not answer is the bus-unavailable 503, never the 404 of a session it does
		// not show.
		writeBusUnavailable(w, hideErr)
	case hidden:
		// At the edge a session it does not show, and one with no record, which names no
		// project, is answered as one no listener has heard of.
		writeJSON(w, http.StatusNotFound, unknownSession(sessionID))
	case errors.Is(err, nats.ErrKeyNotFound):
		writeJSON(w, http.StatusNotFound, noLiveSession(d.sessions, sessionID, entry, session.Gone))
	case err != nil:
		writeBusUnavailable(w, err)
	default:
		writeJSON(w, http.StatusOK, listenerwire.SessionRegistration{
			SessionID:        sessionID,
			State:            d.sessions.EntryState(entry),
			LastSeen:         entry.UpdatedAt,
			UpdatedAt:        entry.UpdatedAt,
			ClientInstanceID: entry.ClientInstanceID,
		})
	}
}

// writeUnshownSession answers sessionID as a session no listener has heard of when the scope does
// not show it, confirmed by the record the stream's leader holds for its key
// (edgeScope.showsConfirmed): a record the server wrote, or one a cached entry still shows under
// projects a newer write dropped, is a session the edge never heard of. A confirmation read that
// did not answer is the bus-unavailable 503, never that 404. It reports whether it wrote the
// answer, so a read route calls it unconditionally and returns when it did; a nil scope shows every
// session, writes nothing and costs no read. entry is the cached entry sessionID names.
func writeUnshownSession(ctx context.Context, w http.ResponseWriter, scope *edgeScope, sessions *session.SessionRegistry, sessionID string, entry session.SessionEntry) (written bool) {
	shown, err := scope.showsConfirmed(ctx, sessions, sessionID, entry)
	if err != nil {
		writeBusUnavailable(w, err)
		return true
	}
	if !shown {
		writeJSON(w, http.StatusNotFound, unknownSession(sessionID))
		return true
	}
	return false
}

// sessionEntryHandler answers GET /v1/registry/<session_id>, the one question a caller holding a
// session id asks before it addresses that session: is this session live, and how is it named? The
// read goes through liveSessionEntry, so a session this listener's cache does not hold yet — the
// session bucket was recreated and the watcher is still refilling it, or another listener
// registered the session a moment ago — is read from the bucket itself instead of being reported
// gone.
//
// A session past the live window is answered 404 as it always was, with the state its record puts
// it in and that record's last registration added (listenerwire.NoLiveSessionRefusal), unless the
// caller asks for it with include=unresponsive, which answers it 200 with state "unresponsive".
// The 404's wording is load-bearing: Dispatch classifies a delivery failure on the "no live
// session " prefix, as the send route's own 404 writes it, so the two new fields go beside that
// error and an older Dispatch reading only the prefix is unaffected.
//
// An id the session bucket refuses as a key is the caller's to fix, the 413 or 400
// writeBusUnavailable writes. A live session whose id only the interest bucket refuses (a legacy id
// past envoy_interests' get bound that envoy_sessions still serves, or one outside nats.go's key
// alphabet) and that this listener's interest copy holds no record for is answered 200 with
// topics as the empty list, as GET /v1/sessions lists it, and logged at WARN: Dispatch reads a
// 413 or 400 here as a session that cannot exist. A read that did not answer — the session's,
// its interest record's, or the claims view's (sessionInfoFor),
// all within sendRequestBudget — is a 503 to retry and never a row: neither a session a caller
// may take for ended, nor one whose empty topics and roles it may take for a session that holds
// none. An interest record this build cannot decode is the 500 writeInterestRecordUnreadable
// writes: the bus answered it.
//
// view=registration is answered by writeSessionRegistration, whose comment says what it reads
// and answers; any other value of view is refused 400 naming the selector, and no view at all is
// this route's own answer, unchanged in every respect.
//
// With stopped in the include list (includes), and only then, the route answers one more
// kind of session: one it would otherwise answer 404 that the known-session store holds a record
// of is answered 200 with listenerwire.StoppedSessionInfo, state "stopped", while a session whose
// entry the list accepts answers its ordinary listenerwire.SessionInfo. The record is read from
// memory alone, and only when stopped is asked for. Without stopped in the list the route answers
// that session 404, which is what the Agents page, issue_claim.go's holder liveness and every
// other reader of it read; GET /v1/sessions never lists a stopped session whatever it is asked.
func sessionEntryHandler(d *listenerDeps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		sessionID := strings.TrimPrefix(r.URL.Path, "/v1/registry/")
		if sessionID == "" {
			writeJSONError(w, http.StatusBadRequest, "session_id is required", "session_id")
			return
		}
		switch r.URL.Query().Get("view") {
		case sessionRegistrationView:
			ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
			defer cancel()
			writeSessionRegistration(ctx, w, r, d, sessionID)
			return
		case "":
			// No selector is the full answer this route has always given, built below.
		default:
			writeJSONError(w, http.StatusBadRequest, "view must be "+sessionRegistrationView, "view")
			return
		}
		accept := sessionIsLive
		if includes(r, string(session.Unresponsive)) {
			accept = notGone
		}
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		entry, state, err := liveSessionEntry(ctx, d.clk(), d.sessions, sessionID, sendRequestBound(roleHolderReadTimeout), accept, d.sessions.Refresh)
		// At the edge a session of none of the token's projects is answered as one no listener
		// has heard of, and a shown session's roles and topics are those projects' alone.
		scope := edgeScopeOf(r, d.repositories)
		switch {
		case errors.Is(err, bus.ErrRefused):
			// Refresh reports a refused key as a missing one too, so this test comes first:
			// an id NATS will never hold is answered as the bad input it is, not as a 404.
			// writeBusUnavailable answers bus.ErrTooLarge as the 413 it is and every other
			// refusal as a 400, and withholds Retry-After from both, since NATS repeats a
			// refusal however often the same bytes are sent.
			writeBusUnavailable(w, err)
		case errors.Is(err, nats.ErrKeyNotFound):
			// A stopped session's record names no project, so the edge answers none.
			if scope == nil && includes(r, sessionStateStopped) {
				if known, recorded := d.known.Get(sessionID); recorded {
					writeJSON(w, http.StatusOK, listenerwire.StoppedSessionInfo{
						SessionID:    sessionID,
						State:        sessionStateStopped,
						LastSeen:     known.LastSeen,
						Title:        known.Title,
						Capabilities: append([]string{}, known.Capabilities...),
						Topics:       append([]string{}, known.Topics...),
					})
					return
				}
			}
			if writeUnshownSession(ctx, w, scope, d.sessions, sessionID, entry) {
				return
			}
			writeJSON(w, http.StatusNotFound, noLiveSession(d.sessions, sessionID, entry, state))
		case err != nil:
			// The 503, its Retry-After: 1 and the busUnansweredPrefix body are written in one
			// place for every route that answers a bus that did not answer, so the string a
			// deployed log filter matches has a single copy (INFRA-141). This route's own
			// literal was that copy's twin until the two changes met here.
			writeBusUnavailable(w, err)
		default:
			// At the edge a session of none of the token's projects is answered as one no listener
			// has heard of, and a shown session's roles and topics are those projects' alone. A
			// confirmation read that did not answer is the bus-unavailable 503, never that 404.
			if writeUnshownSession(ctx, w, scope, d.sessions, sessionID, entry) {
				return
			}
			info, err := sessionInfoFor(ctx, d.clk(), d.registry, session.ListEntry{SessionID: sessionID, SessionEntry: entry, State: state})
			info.Roles = scope.roles(info.Roles)
			info.Topics = scope.topics(sessionID, info.Topics)
			switch {
			case errors.Is(err, store.ErrMalformedInterest):
				writeInterestRecordUnreadable(w, sessionID, err)
			case errors.Is(err, bus.ErrRefused):
				d.registry.Logger().Warn("session answered with no topics: its interest record could not be read",
					slog.String("session_id", sessionID),
					slog.String("error", err.Error()),
				)
				writeJSON(w, http.StatusOK, info)
			case err != nil:
				writeBusUnavailable(w, err)
			default:
				writeJSON(w, http.StatusOK, info)
			}
		}
	}
}

// interestRowFor answers item with its session's last heartbeat: the live entry's UpdatedAt while
// the session is live, else the final heartbeat the cache still retains for it
// (session.SessionRegistry.LastSeen), else none. A listener restart empties those records, so a
// session that died before it reads as unknown.
func interestRowFor(sessions *session.SessionRegistry, item store.Interest) listenerwire.InterestRow {
	row := listenerwire.InterestRow{Interest: item.Wire()}
	if entry, err := sessions.Get(item.SessionID); err == nil {
		row.LastSeen = entry.UpdatedAt
	} else {
		row.LastSeen = sessions.LastSeen(item.SessionID)
	}
	return row
}

// adminInterestsHandler lists, reads and removes persisted interests. Each row a GET answers
// carries its session's last heartbeat (interestRowFor). GET /v1/interests/ with a `subject`
// lists only the rows whose topics match that subject in either name form, stopped rows included
// (store.Registry.ListMatching), and refuses as the whole list does. GET /v1/interests/<session_id>
// reads within sendRequestBudget of the request's own context: a cache miss is read through to the
// bucket, the bucket's word that the key is absent is a 404, a record this build cannot decode is
// the 500 writeInterestRecordUnreadable writes, and a read that did not answer is the
// bus-unavailable 503 with Retry-After: 1 (a key NATS refuses is still the 413 or 400
// writeBusUnavailable gives it). DELETE removes within the same budget, and answers store work that
// did not answer with that 503 too (writeStoreError). removed, when not nil, is called after a
// DELETE removed a session's interests, on the same context, since it makes a consumer call the
// client waits for. An error it returns, which says that call failed because NATS is reconnecting
// (refollow), is that 503 too.
//
// A DELETE presenting a broker access token may remove only the interests of the session that
// token names, and is refused 403 for any other (sessionNotBound). The GET and the list are not
// narrowed by the token: reading another session's record is what those are for. The edge listener
// is the exception (edgeInterestReadRefusal): a session there reads its own record alone, with
// the topics of its token's projects alone (edgeShownTopics, through repositories, the edge's
// repository reader, nil on every other listener). Its GET and DELETE budgets run on clk, which
// registerV1Routes gives as the routes' clock (listenerDeps.clk): the real clock in production.
func adminInterestsHandler(clk clock.Timeouts, registry *store.Registry, sessions *session.SessionRegistry, repositories *edgeRepositories, removed func(ctx context.Context, sessionID string) error, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sessionID := strings.TrimPrefix(r.URL.Path, "/v1/interests/")

		if refusal := edgeInterestReadRefusal(r, sessionID); refusal != nil && r.Method == http.MethodGet {
			refusal.write(w)
			return
		}
		if sessionID == "" {
			if r.Method != http.MethodGet {
				writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
				return
			}
			items, err := registry.ListMatching(r.URL.Query().Get("subject"))
			if errors.Is(err, kvwatch.ErrRefilling) {
				writeListRefilling(w)
				return
			}
			if err != nil {
				writeJSONError(w, listenerwire.FaultStatus, err.Error())
				return
			}
			rows := make([]listenerwire.InterestRow, 0, len(items))
			for _, item := range items {
				rows = append(rows, interestRowFor(sessions, item))
			}
			writeJSON(w, http.StatusOK, rows)
			return
		}

		switch r.Method {
		case http.MethodGet:
			ctx, cancel := clock.WithShownTimeout(clk, r.Context(), listenerSendRequestBudget)
			defer cancel()
			item, err := registry.Get(ctx, sessionID)
			// Only a session the registry holds no key for is unknown; a read NATS did not
			// serve is the listener's failure, which a caller must not take for "no topics".
			if errors.Is(err, nats.ErrKeyNotFound) {
				writeJSONError(w, http.StatusNotFound, err.Error())
				return
			}
			if errors.Is(err, store.ErrMalformedInterest) {
				writeInterestRecordUnreadable(w, sessionID, err)
				return
			}
			if err != nil {
				writeBusUnavailable(w, err)
				return
			}
			item.Topics = edgeScopeOf(r, repositories).topics(sessionID, item.Topics)
			writeJSON(w, http.StatusOK, interestRowFor(sessions, item))
		case http.MethodDelete:
			// The administrator's removal: it frees every role claim the session holds,
			// whoever holds it (store.RoleReleaseAuthority.Force), and it is the only
			// caller that forces one. An operator clearing a session's interests states no
			// process, and a release naming none frees no claim at all, so without
			// the force this route could no longer free the roles of a client that has
			// gone away, which is what it is for.
			//
			// The limit this leaves open, decided and left as it stands: a second process
			// that resumed the session's id reaches this route and frees the live holder's
			// claim, because sessionNotBound refuses only a token acting as another
			// session, and such a process acts as this very one. POST
			// /v1/interests/unsubscribe, the route every client hands a role back through,
			// is scoped to the process that asks and cannot; closing this one needs a
			// credential naming the process rather than the session.
			if refusal := sessionNotBound(r, logger, sessionID); refusal != "" {
				writeJSONError(w, http.StatusForbidden, refusal, "session_id")
				return
			}
			ctx, cancel := clock.WithShownTimeout(clk, r.Context(), listenerSendRequestBudget)
			defer cancel()
			// A deregistration answers no topic list, and this route's 204 carries no body
			// to write one in, so the store's first answer is dropped here.
			if _, err := registry.Remove(ctx, sessionID, nil, store.RoleReleaseAuthority{Force: true}); err != nil && !errors.Is(err, nats.ErrKeyNotFound) {
				writeStoreError(ctx, w, err, listenerwire.FaultStatus)
				return
			}
			if removed != nil {
				if err := removed(ctx, sessionID); err != nil {
					writeStoreError(ctx, w, err, http.StatusServiceUnavailable)
					return
				}
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	}
}

// roleSetHandler answers POST /v1/roles/set. Its store work - the claimant's registration, a soft
// claim's read of the role's holder and of that holder's session, and the claim itself
// (store.Registry.SetRoleWithPrevious) - runs within sendRequestBudget of the request's own
// context, timed on the route's clock (d.clk()), so a bus that does not answer is the
// bus-unavailable 503 with Retry-After: 1 inside the caller's attempt (writeStoreError). The
// store's own answers keep the answers they had: a held role is a 409, a refused key a 413 or 400,
// and an unreadable claim the 503 or 500 it was.
//
// A claim that carries if_claim_revision is conditional: it lands only while the role's claim
// record is still at that revision, the one GET /v1/roles/<role> reported as claim_revision, and
// 0 names a role with no record at all. A revision the bucket no longer holds - when the claim is
// read, or by the time its conditional write reaches the bucket - is a 409 of its own
// (store.ErrRoleClaimRevisionMismatch), naming the role, the revision the bucket does hold as
// claim_revision and its holder. No claim record is written, so the role keeps the holder the
// standing claim gave it; the claimant's own session registration is refreshed before any of
// this, as it is on every claim this route takes, conditional or not. It is how a scheduler
// turns a read of a role and the claim that
// follows into one decision, which neither last-claim-wins nor a soft claim can do.
//
// A soft claim that carries no if_claim_revision is conditional all the same, on a revision the
// route supplies rather than the caller: the revision of the claim record it made its decision
// on. The route decides on one read of that record and store.Registry.SetRoleWithPrevious writes
// against a second read of its own, so without the precondition two processes of one session id
// claiming one unheld role at the same moment are both granted it. A record replaced in between
// is no answer to such a caller, which asked nothing about revisions, so the route reads the
// claim again, decides the whole thing again on what it then finds, and tries once; a second
// mismatch is the same 409 a stated revision gets. A claim that states its own if_claim_revision
// is never retried - that revision is the caller's own precondition - and a hard claim that
// states none is written with the revision of the record it read, read again and written again on
// a conflict until its request's budget ends (store.Registry.SetRoleWithPrevious), then answered
// 503 with nothing written: the last write still wins.
//
// A soft claim names the process making it (client_instance_id), and the claim it writes records
// that process as the role's holder. Where the role is already held under the claimant's own
// session id that is the whole decision, made on the standing claim and never on the session
// record (roleOwnSessionVerdict): the claim is granted at once where it names this very process,
// and otherwise only where nobody has answered for it inside the live window the registry runs
// with (store.Registry.ClaimRenewedWithin, over the window this listener's session registry
// judges a record's age by, session.SessionRegistry.Windows). A second process that resumed a
// live session's id is refused the 409 naming the holder, and reads the lookup to see which
// process holds the role; a request that states no instance, and a claim record that names none,
// both reach the renewal test rather than a case of their own, since an absent instance matches
// nothing. A renewal older than the window is read as the holder having stopped only while this
// listener can vouch for that: nothing but a registration renews a claim, and the claim record
// reads the same whether its holder stopped registering or this listener failed to renew it. So
// the claim is refused, naming the state and with nothing claimed, in three states. While the
// role claim view cannot be served (store.Registry.RoleViewErr) it is the bus-unavailable 503
// with Retry-After: 1 (writeBusUnavailable). While the copy's last whole read of the role bucket
// is past its repair bound or none has completed (store.RoleClaimRepairReport.Err), and while
// this listener's own renewal of that role's claim for its holder failed inside the live window
// (store.Registry.RenewalFailedWithin, which says how long that record stands), it is the grant
// guard's own answer (writeGrantGuardRefusal), since the bus answered: the 409 a second process
// gets while the holder still answers for its claim, naming the claimant's own session id as the
// holder, with an error that opens with grantGuardPrefix and names the state. The claimant waits
// that 409 out as it waits out a standing claim of another process, though a refusal that
// outlasts claude-envoy's wait (ROLE_CLAIM_WAIT_MS, the live window and 10 s) still stops a
// Legion pane. Without them a listener whose renewals stopped landing would hand a live holder's
// role to the second process once the window passed. A claim from the process the standing claim
// names rests on no renewal and is granted through all three, since it is that holder re-claiming
// its own role after a listener restart. A hard claim reads no holder: it writes with the revision
// it read and lands as the last write, or answers 503 having written nothing.
//
// A claim that landed also hands the role over to its new holder (runTakenRoleDrain): it runs the
// passes of the role's takeover records, which copy what a previous holder did not read to the
// role's kept lane. It then calls handOverKeptRole, which reads the lane before resolving the
// holder. An empty lane costs its stream reads but no resolution. Copies go to the current
// holder, even if another claim superseded this one. The handover runs in a goroutine with
// its own context, so the claim returns the same status and body without waiting for it.
// A try whose takeover record did not store writes no claim and answers 503
// (errTakeoverUnrecorded). When nothing answered the record's write (takeoverRecordUnanswered),
// that 503's error opens with busUnansweredPrefix, as the claim's own write the bus did not answer
// does (writeStoreError).
//
// A claim that landed and names a session other than its own as previous_session_id, soft or
// outright, writes that session's handover record first (claimHandover, publishHandover), whether
// or not that session still held the role: the role claim reaper frees a dead holder's claim, so
// the claim of the session that replaces it often reads no holder at all. The record's passes, the
// claim's own handover's first, copy the named session's unread messages - its direct messages to
// the claimant, its role messages of every role to that role's kept lane - while that session is
// not live (runTakeoverPass). A record that did not store is answered 503 with Retry-After: 1 and
// the code listenerwire.CodeHandoverUnrecorded (errHandoverUnrecorded): the claim stands, the
// role's lane is handed over, and the client's next claim writes the record. The record is
// written only when the claim's credential, the claimant's last registration and the named
// session's last registration name one principal, none equal to none (handoverRefusal): any other
// claim stands, writes no record, is answered 200 with a warning that no message of that session
// is handed over, and is logged at INFO naming the role and both sessions. A rule the listener
// could not read is answered the same 503 (errHandoverUnjudged), the claim standing. So a session
// cannot read another principal's messages by naming its session, and an agent session that names
// a person's session is refused by design. A previous_session_id no session consumer can be named
// for (bus.SessionConsumerName) names no session whose messages could be handed over, and is
// answered 400 before anything is written.
//
// A claim that landed over another session's claim of a Legion controller role narrows that
// session before it is answered (narrowFormerHolder), as an unsubscribe does: its known-session
// record is written from its stored row, which the claim took the role's topic off, and its
// consumer is filtered on that row again, which drops the role's controller notice lane now that
// the claim, read from the role bucket stream's leader, names the claimant (storedRowFilter). A
// notice published once the claim is answered reaches the new holder alone. What stays open: a
// notice published between the claim's write and that filter write still reaches the former
// holder. Everything after the claim's write - the claimant's topic merged again, the old holder's
// topic taken off its row, the record write, the wait for the former holder's session lock (which
// a registration holds across its consumer call and its writes) and the fenced filter write - runs
// inside this route's budget (sendRequestBudget), so that window ends, at the latest, 3.5 s after
// the request arrived. A narrowing that did not land by then is logged at WARN naming the role,
// the lane and both sessions, and the lane stays on the former holder's consumer until its next
// registration (a heartbeat, at most 90 s) or its relay's restart. A stopped former holder has no
// entry, so its record keeps the lane, which the publish count judges by the claim
// (recipientCounts).
//
// The refresh of the claimant's registration can make its session live again, as a registration
// that returns a session does (subscribeHandler): a process that resumed a session claims its role
// before it registers, and once the refresh has written the entry, its registration reads the
// session as live already and starts no handover. So a claimant this listener's cache read as not
// live just before the refresh (session.SessionRegistry.Lookup, read as registerPass reads it) is
// handed the kept lane of each role the role claim copy names for it (store.Registry.RolesHeldBy),
// whatever this claim's answer: a claim refused the role held under its own session id by another
// process, by the grant guard, or for a read that did not answer starts no handover of its own,
// and the copies of the session's roles would otherwise wait for the sweep. The claimed role is
// handed over once: by the handover of a claim that landed, and otherwise only where the copy
// names it for the session. A copy that cannot be served names no role, which leaves the claim's
// own handover and the sweep. These handovers run as the claim's own does, each in a goroutine
// started once the answer is written.
//
// logger is registerV1Routes's own. Two decisions of this route are logged with it. A soft claim
// that takes a role from the predecessor it names because the claimant's entry or the
// predecessor's carries no client instance id, which is the one takeover the route cannot tell
// from a different client instance's, and so names both session ids. And a soft claim refused
// the role held under its own session id, whether its holder still answers for the claim or the
// grant guard refused, logged once with the role, that session id, the holder's client instance
// and the claimant's - and, for the guard, the arm that refused - so an operator sees a second
// process being held off rather than a bare 409.
func roleSetHandler(d *listenerDeps, machineID string, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		var body struct {
			SessionID string `json:"session_id"`
			Role      string `json:"role"`
			// A soft claim takes the role only when it is unheld, when its
			// holder is no longer live, or when its holder is the claimant's
			// declared predecessor and that predecessor's own client instance
			// allows it (PreviousSessionID); any other live holder answers 409
			// with its id. This is how a resumed or forked session recovers its
			// own role without ever taking one from a peer. Default false:
			// last-claim-wins.
			Soft bool `json:"soft"`
			// The session id this claimant is continuing or replacing (a /fork, /branch, or
			// /handoff mints a new id in the same process; a Legion claim's fresh session
			// replaces the session its claim abandoned). On a soft claim it is also the
			// predecessor the role may be taken from, and naming it is not enough to take the
			// role: a soft claim naming a predecessor takes the role only when that predecessor
			// has no live registry entry, when its live entry carries this claimant's own client
			// instance id (the same conversation continuing inside its own Oh My Pi Envoy
			// extension instance or Claude Code channel-server process), or when the claimant's
			// entry or the predecessor's carries no client instance id at all, which is a client
			// predating the field and whose takeover is logged. A predecessor still live in
			// another client instance keeps the role, and the claim answers 409 naming it. On a
			// claim of either kind that lands, the session it names hands its unread messages
			// to the claimant (publishHandover): its direct messages and the role messages of
			// each of its roles, copied for as long as it is not live, when this claim's
			// credential and both sessions' last registrations name one principal
			// (handoverRefusal), and otherwise none of them, with a warning saying so.
			PreviousSessionID string `json:"previous_session_id"`
			// The revision GET /v1/roles/<role> reported as claim_revision when this
			// claimant read the role. The claim lands only while the role bucket still
			// holds that very revision, and 0 names a role with no claim record at all,
			// so a claim with if_claim_revision: 0 lands only while none exists. Any
			// other revision in the bucket, a record where this names none, or none
			// where this names one is 409, and so is a claim that lost the race to a
			// claim landing between this claimant's read and its write; no claim record
			// is written. Omitted (null), the claim is weighed by the soft and
			// last-claim-wins rules alone, and a soft claim is then written against
			// the revision of the record the route decided on, which it reads again
			// and decides again once where that record moved in between.
			IfClaimRevision *uint64 `json:"if_claim_revision"`
			// The client instance of the process making this claim: the id its plugin
			// minted at its own start, the same one its registration carries
			// (subscribeHandler's client_instance_id). The claim records it as the
			// process that holds the role, and it is what tells a second process that
			// resumed this session id from the one that holds the claim: a claim under
			// a session id another process holds the role under is granted only where
			// this names that very process, and otherwise only once nobody has renewed
			// that claim inside the live window. A client that states none is weighed
			// by the renewal alone, since an absent instance matches no claim.
			ClientInstanceID string `json:"client_instance_id"`
		}
		if !decodeAPIBody(w, r, &body) {
			return
		}
		body.SessionID = strings.TrimSpace(body.SessionID)
		body.Role = strings.TrimSpace(body.Role)
		body.ClientInstanceID = strings.TrimSpace(body.ClientInstanceID)
		if body.SessionID == "" {
			writeJSONError(w, http.StatusBadRequest, "session_id is required", "session_id")
			return
		}
		if refusal := sessionNotBound(r, logger, body.SessionID); refusal != "" {
			writeJSONError(w, http.StatusForbidden, refusal, "session_id")
			return
		}
		if body.Role == "" {
			writeJSONError(w, http.StatusBadRequest, "role is required", "role")
			return
		}
		// The role is read in either form, its project first (INFRA.legion-infra-infra-12-architect,
		// PRIV.lead-reviewer, _.lead-reviewer) or its name alone, and everything below works on the
		// key its claim record is keyed by (store.Registry.ClaimedRole, contracts.RoleClaimOf): the
		// bare name for the old form, for a free-form role under no project and for a Legion role,
		// and <project>.<role> for a free-form role under a project, which is that project's own
		// claim beside the claim of the same name under no project. The old form is counted and
		// named back in the answer's warnings with its new form; nothing is refused for it. A new
		// form under a project its role cannot work for is refused (RoleClaimOf's error): a
		// Legion role works for the project its own name gives, and a claim of it under another
		// project's key would believe it holds a claim it does not.
		claim, claimErr := contracts.RoleClaimOf(body.Role)
		if !roles.Valid(claim.Role) {
			writeJSONError(w, http.StatusBadRequest, "role must match "+roles.PatternString+", after its project and a dot when it names one", "role")
			return
		}
		// At the edge a claim works for one of the token's projects (edgeRoleRefusal), which is
		// decided before the rule below, so a claim of another project's role is refused for its
		// project whatever form it names that role in.
		if refusal := edgeRoleRefusal(r, body.Role); refusal != nil {
			refusal.write(w)
			return
		}
		if claimErr != nil {
			writeJSONError(w, http.StatusBadRequest, claimErr.Error(), "role")
			return
		}
		// replaced is the session a claim that lands hands its unread messages over from, on a soft
		// claim and an outright one alike: the session the claimant names, unless that is its own.
		// An id no session consumer can be named for has no subject of its own a pass could copy
		// from, and some such ids are no key the known-session bucket reads at all, which the
		// handover's rule would answer 503 on every try, so it is refused here, before anything is
		// written.
		replaced := strings.TrimSpace(body.PreviousSessionID)
		if replaced == body.SessionID {
			replaced = ""
		}
		if _, named := bus.SessionConsumerName(replaced); replaced != "" && !named {
			writeJSONError(w, http.StatusBadRequest, `previous_session_id names no session a consumer can be named for: it holds a ".", "*", ">", "/", "\" or whitespace`, "previous_session_id")
			return
		}
		var roleWarning string
		body.Role, roleWarning = d.registry.ClaimedRole(body.Role)
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		// The claimant's registration is the record this listener's cache holds (Get), in any
		// state, until the bucket's maximum age would drop it: a claimant whose last registration
		// is past the gone horizon is granted as one that registered a moment ago, since a Legion
		// pane's claim boot stops its pane on a 404 here (claimRoleAtFirstTurn,
		// packages/pi-shared/src/legion-claim-core.ts). On a cache miss the record is read from
		// the session bucket stream's leader (RefreshFromLeader) within roleHolderReadTimeout,
		// timed on the route's clock (clock.WithShownTimeout), so one another listener wrote a
		// moment ago, in the bucket and not yet in this listener's cache, is found. The read is
		// the leader's because it decides the claim's write: on a replicated bucket a copy that
		// has not applied the registration would refuse the claim as unregistered, or hand the
		// predecessor rule below an instance id the session has replaced. RefreshFromLeader
		// applies what it read to the cache and answers as Get does, so nats.ErrKeyNotFound is the
		// answer for a claimant the bucket holds no record of, for one whose stored record
		// session.DecodeEntry refuses (ErrEntryUnbound, or a decode error) and for one whose record
		// is past that age.
		entry, err := d.sessions.Get(body.SessionID)
		if errors.Is(err, nats.ErrKeyNotFound) {
			readCtx, cancelRead := clock.WithShownTimeout(d.clk(), ctx, sendRequestBound(roleHolderReadTimeout))
			entry, err = d.sessions.RefreshFromLeader(readCtx, body.SessionID)
			cancelRead()
		}
		switch {
		case errors.Is(err, bus.ErrRefused):
			// The read reports a refused key as a missing one too, so this test comes first:
			// writeStoreError answers it as the 413 or 400 it is.
			writeStoreError(ctx, w, err, http.StatusBadRequest)
			return
		case errors.Is(err, nats.ErrKeyNotFound):
			writeJSONError(w, http.StatusNotFound, "session is not registered")
			return
		case err != nil:
			writeStoreError(ctx, w, fmt.Errorf("read session registration: %w", err), http.StatusServiceUnavailable)
			return
		}
		// The process this claim is made by is the one the request states, and the claim records
		// it: a session id names no process, since a second process can resume a live session's
		// id, and the session record then names whichever of them registered the id last. That
		// record is the thing this route stops trusting, so it is read for one decision alone -
		// the predecessor rule's fallback below (registeredInstanceID, taken from the refresh's
		// read of the record where that record is the session's own, and from entry otherwise).
		claimantInstanceID := body.ClientInstanceID
		// The refresh names this machine as the session's relay, so a claim made through
		// another edge replica than the one the session registered through moves the relay
		// here. An edge relay holds the session's frames to the projects of the token this
		// replica admitted it on (edgeAdmissions), and relays nothing to a session it admitted
		// none of, so the claim records the admission of its own token first, as a registration
		// does (subscribeHandler): the relay the refresh starts here has it, and the session's
		// messages keep reaching it before its next registration.
		d.consumers.admitHeld(r, body.SessionID)
		// Whether the claimant was live before this refresh is read before it, from this
		// listener's cache with no bucket call, as a registration reads it (registerPass): a
		// claimant the refresh makes live again is handed its roles' kept lanes, by the rule above.
		_, before := d.sessions.Lookup(body.SessionID)
		// The registration is rewritten as self-subscribed through this listener from one read of
		// the stream leader's record, written at that read's revision
		// (session.SessionRegistry.PutClearingGap), so a write the server or another writer lands
		// in between is no write this one overwrites: it loses, and the next pass reads and decides
		// again. That read decides what is written. The session's own writer's record is written
		// back with only the machine, the self-subscription and the port changed and its UpdatedAt
		// stamped, so the newer host another listener stored is kept, and so are its projects and
		// the client instance id the registration carries: this write names none of its own. A
		// record an earlier build wrote, naming no key, is written back the same way, but its
		// projects become the claim token's (registeringProjects) and the keys this build does not
		// know are dropped, as it may be another session's record the server copied here.
		// Any other - a record the server wrote, a copy of another key's, a marker or none - is
		// cleared to the machine, the self-subscription and the claim token's projects, with its
		// UpdatedAt stamped: a RePublish could set its own session's title, a non-consumer delivery
		// that pauses its relay until the next registration, a display field or a gap mark, and none
		// of them is written back as the session's own registration. The port is written out because
		// no registration this build stores carries one (subscribeHandler refuses a registration that
		// names a serving port) and no delivery opens a connection to a session, so a renewed entry
		// still carrying the port an earlier build's listener stored would keep answering GET
		// /v1/sessions with it (listenerwire.SessionInfo.Port) for as long as the claims keep
		// refreshing the entry. One registration per session id is a non-goal, and a process that
		// wants a registration of its own registers (POST /v1/sessions/subscribe). A leader read that
		// did not answer is the bus-unavailable 503, so a hiccup never wipes a session's projects.
		prior, own, err := d.sessions.PutClearingGap(ctx, body.SessionID, machineID, true, registeringProjects(r))
		if err != nil {
			writeStoreError(ctx, w, fmt.Errorf("refresh role claimant registration: %w", err), http.StatusServiceUnavailable)
			return
		}
		// At the edge the claim just recorded the session's admission, which resumes its relay there (resumeHeld).
		d.consumers.resumeHeld(r, body.SessionID)
		// The claimant's registered client instance id, which the predecessor rule falls back to, is
		// the one PutClearingGap's leader read found, as the record stood before the refresh, where
		// that record is the session's own registration naming its key; any other record keeps the
		// id of entry, the claimant read above: this listener's cached entry (Get), or else the
		// leader's record (RefreshFromLeader), either of which a RePublish can have written, since
		// neither judges the headers that tell one from a registration. PutClearingGap says what
		// each record answers.
		registeredInstanceID := entry.ClientInstanceID
		if own {
			registeredInstanceID = prior.ClientInstanceID
		}
		// landed is set by a claim that landed, whose own handover hands the claimed role's lane
		// over, so the handovers of a claimant this refresh made live again leave that role out.
		// At the edge a claimant is handed the kept lanes of its token's projects' roles alone
		// (edgeScope.roles): a claim of another project's role, which the session's next
		// registration releases, hands it nothing.
		landed := false
		if before != session.Live {
			defer func() {
				held, _ := d.registry.RolesHeldBy(body.SessionID)
				held = edgeScopeOf(r, nil).roles(held)
				for _, role := range held {
					if !landed || role != body.Role {
						startHandover(*d.delivery, role, runKeptRoleDrain)
					}
				}
			}()
		}
		previous := ""
		if body.Soft {
			previous = strings.TrimSpace(body.PreviousSessionID)
		}
		// liveWindow is the window this listener's session registry judges a record's age by,
		// read from that registry itself (session.SessionRegistry.Windows) so that the claim a
		// claimant's own session id holds is weighed over exactly the window its registration
		// keeps it live for. The claim's renewal is weighed against it on the registry's own
		// clock (store.Registry.ClaimRenewedWithin), which is the clock the role claim reaper
		// weighs the same claim on, so the route and the sweep can never disagree.
		liveWindow, _ := d.sessions.Windows()
		// decideSoftClaim weighs a soft claim against the role's standing claim, which it reads
		// itself, and answers what that claim may do to the holder it found (roleSupersession),
		// the holders the claim may supersede, and the claim record the verdict was made on -
		// its revision is the precondition the write then carries, and the process it names is
		// what the route's refusal logs. It writes no answer and logs nothing: the handler
		// below does both, once, for the decision whose answer it writes. A hard claim never
		// asks: it reads no holder and claims last-claim-wins.
		//
		// The error is non-nil for the claim read that did not answer, which carries no
		// verdict; with roleHolderUnread, which is a read of the holder's session record that
		// did not answer or, for a role held under the claimant's own session id, a role claim
		// view that cannot be served; and with roleGrantGuarded, which is the grant guard
		// refusing a role held under the claimant's own session id while every read it rests
		// on answered (the repair past its bound, or this listener's own renewal of that claim
		// that failed), and which is answered as the 409 naming the claimant's own session id,
		// which the claimant waits out as it waits out a standing claim of another process
		// (writeGrantGuardRefusal). The three are answered differently and the verdict is what
		// tells them apart.
		//
		// The registry sees only interest rows; a holder that is another session is the session
		// bucket's call (roleSupersessionVerdict, through liveSessionEntry and
		// bucketSessionEntry). A holder that is not live - stalled past the live window, or
		// with no record at all - may be superseded by a soft claim, and the claimant's own
		// declared predecessor may be superseded while it is still live as well, but then only
		// from the client instance it belongs to; any other live holder is protected. The live
		// window, and not the bucket's maximum age, is the test, because a soft claim is how a
		// relaunched Legion role takes its own role back: its predecessor keeps that claim while
		// it is merely unresponsive, and nothing but the successor saying "this is me again" may
		// move it before the gone horizon. A holder that is the claimant's own session id is the
		// standing claim's call instead (roleOwnSessionVerdict, which reads no session record,
		// since a session id names no process).
		decideSoftClaim := func() (supersedable []string, claim store.RoleClaim, verdict roleSupersession, err error) {
			claim, err = d.registry.RoleClaim(ctx, body.Role)
			if err != nil {
				return nil, store.RoleClaim{}, roleUnclaimed, fmt.Errorf("read role holder: %w", err)
			}
			holder := claim.HolderSessionID
			switch {
			case holder == "":
				// An unheld role is the claimant's: there is nobody to supersede.
				return nil, claim, roleUnclaimed, nil
			case holder == body.SessionID:
				verdict, err = roleOwnSessionVerdict(d.registry, body.Role, claim, claimantInstanceID, liveWindow)
			default:
				// The predecessor rule reads the claimant's own registration where the
				// request states no instance. Without that fallback a client that sends none
				// but has one stored would move from "the predecessor keeps the role" to
				// "the role is taken, logged as unidentified", which is not what this route
				// decides. It is the one fallback: the rule above, and a release, read an
				// absent instance as naming no process, and nothing stands in for it.
				claimantInstance := claimantInstanceID
				if claimantInstance == "" {
					claimantInstance = registeredInstanceID
				}
				verdict, err = roleSupersessionVerdict(ctx, d.clk(), d.sessions, holder, previous, claimantInstance)
			}
			if verdict == roleTakenFromHolder || verdict == roleTakenFromUnidentifiedPredecessor {
				supersedable = append(supersedable, holder)
			}
			return supersedable, claim, verdict, err
		}
		// The decision above is made on one read of the role's claim, and
		// store.Registry.SetRoleWithPrevious reads the claim again and writes against that second
		// read. The record decided on and the record written against need not be the same one: a
		// claim can land between the two reads. Without a precondition that is how two processes
		// of one session id claiming one unheld role at the same moment both come away believing
		// they hold it - each reads the role as unheld, each decides the role is its own, and the
		// loser of the write's compare-and-swap reads the winning claim as its own session's and
		// answers 200. So a soft claim that states no if_claim_revision of its own is written
		// against the revision of the claim record this route decided on
		// (store.RoleClaim.Revision, which a role with no record at all reports as 0, so the
		// precondition is "there is still no record"), and the write happens only while that
		// record still stands.
		//
		// A claim refused because that record moved under it is not an answer its caller asked
		// for: the caller said nothing about revisions. So the route reads the claim again, makes
		// the whole decision again on what the second read finds - the same-session-id verdict
		// and the predecessor verdict alike, never a verdict kept from the first read - and
		// tries once more. That is one attempt and at most one retry: a second mismatch is
		// answered exactly as one is today, the 409 naming the role, the holder and the revision
		// the bucket holds. A body that states its own if_claim_revision is never retried,
		// because that revision is the caller's own precondition and deciding again would answer
		// a question it did not ask, and a hard claim that states none is written with the
		// revision of the record it read and read again on a conflict, the last write winning.
		//
		// The claimant's registration is refreshed above, once, whichever attempt then claims.
		// The two decisions this route logs - the refusal of a second process of one session id,
		// the takeover of a predecessor neither side identifies - are written by the attempt
		// whose answer this route writes, so a decision a retry threw away logs nothing: no
		// operator reads that a claim was held off when it was granted a moment later, or that a
		// role was taken by an attempt that took nothing.
		for attempt := 0; ; attempt++ {
			var supersedable []string
			var claim store.RoleClaim
			verdict := roleUnclaimed
			ifClaimRevision := body.IfClaimRevision
			if body.Soft {
				var decideErr error
				supersedable, claim, verdict, decideErr = decideSoftClaim()
				switch {
				case verdict == roleHolderUnread:
					// A read that did not answer, or a role claim view that cannot be
					// served, takes nothing from a holder. At the edge a read of the holder's
					// session is answered in the listener's own words (edgeScope.unresolved).
					writeBusUnavailable(w, edgeScopeOf(r, nil).unresolved(body.Role, decideErr, logger))
					return
				case verdict == roleGrantGuarded:
					// The bus answered, and this listener still cannot vouch that the
					// holder stopped renewing its claim: nothing is taken, and the claimant
					// is told its own session holds the role, as a second process is while
					// the holder still answers for its claim, so it asks again. This answer
					// is the route's, so the refusal is logged here, once.
					logger.Info("listener role claim refused: the grant guard cannot vouch that the process holding the role under this session id stopped renewing it",
						slog.String("role", body.Role),
						slog.String("session_id", body.SessionID),
						slog.String("holder_client_instance_id", claim.ClientInstanceID),
						slog.String("client_instance_id", claimantInstanceID),
						slog.String("arm", decideErr.Error()))
					writeGrantGuardRefusal(w, body.Role, claim.HolderSessionID, decideErr)
					return
				case errors.Is(decideErr, store.ErrMalformedRoleClaim):
					// A stored claim no read can decode is no outage: the 500 the role lookup
					// gives it (writeRoleClaimUnreadable), so a claimant stops rather than
					// claim again at every backoff for a record that will not change.
					writeRoleClaimUnreadable(w, body.Role, decideErr)
					return
				case decideErr != nil:
					writeStoreError(ctx, w, decideErr, http.StatusServiceUnavailable)
					return
				}
				if ifClaimRevision == nil {
					decidedRevision := claim.Revision
					ifClaimRevision = &decidedRevision
				}
			}
			tries := &takeoverTries{cfg: *d.delivery, claimant: body.SessionID, role: body.Role}
			item, err := d.registry.SetRoleWithPrevious(ctx, store.RoleClaimRequest{
				SessionID:         body.SessionID,
				MachineID:         machineID,
				ClientInstanceID:  claimantInstanceID,
				Role:              body.Role,
				PreviousSessionID: previous,
				Soft:              body.Soft,
				IfClaimRevision:   ifClaimRevision,
				Supersedable:      supersedable,
				BeforeTry:         tries.beforeTry,
			})
			// Neither wrote a claim, and both are the client's to make again: every try met a
			// conflict until the deadline, or a try's takeover record did not store.
			if errors.Is(err, store.ErrRoleClaimContended) || errors.Is(err, errTakeoverUnrecorded) {
				message := err.Error()
				if errors.Is(err, errTakeoverUnrecorded) {
					warnTakeoverUnrecorded(logger, d.clk().Now(), body.Role, body.SessionID, err)
					if takeoverRecordUnanswered(err) {
						message = fmt.Sprintf("%s: %s", busUnansweredPrefix, err)
					}
				}
				w.Header().Set("Retry-After", "1")
				writeJSONError(w, http.StatusServiceUnavailable, message)
				return
			}
			var stale *store.ErrRoleClaimRevisionMismatch
			mismatch := errors.As(err, &stale)
			if mismatch && attempt == 0 && body.Soft && body.IfClaimRevision == nil {
				// The record this decision rested on was replaced between the read and the
				// write. Decide again on the record that stands now, and with the decision
				// goes whatever it was about to log.
				continue
			}
			// This attempt's answer is the route's, so this decision is the one logged.
			switch verdict {
			case roleTakenFromUnidentifiedPredecessor:
				logger.Info("listener role taken from a live predecessor because one side carries no client instance id",
					slog.String("role", body.Role),
					slog.String("session_id", body.SessionID),
					slog.String("previous_session_id", claim.HolderSessionID))
			case roleHeldByAnotherProcess:
				// A second process of one session id, held off while the first still answers
				// for its claim: store.Registry.SetRoleWithPrevious answers the 409 that names
				// the holder, and the refused client reads the lookup to see which process
				// holds it (GET /v1/roles/<role>).
				logger.Info("listener role claim refused: the role is held under this session id by another process",
					slog.String("role", body.Role),
					slog.String("session_id", body.SessionID),
					slog.String("holder_client_instance_id", claim.ClientInstanceID),
					slog.String("client_instance_id", claimantInstanceID))
			}
			// At the edge a 409 names no holder the scope does not show, nor the revision of
			// that holder's claim, as its role read names neither (edgeScope.namesHolderConfirmed,
			// roleHeldElsewhere); a 409 of a holder the scope shows keeps the revision, so the
			// caller can claim against the record that stands.
			scope := edgeScopeOf(r, nil)
			if mismatch {
				answer := map[string]any{
					"error":          err.Error(),
					"role":           stale.Role,
					"holder":         stale.Holder,
					"claim_revision": stale.Actual,
				}
				if named, namedErr := scope.namesHolderConfirmed(ctx, d.sessions, stale.Holder); namedErr != nil {
					writeBusUnavailable(w, namedErr)
					return
				} else if stale.Holder != "" && !named {
					answer = roleHeldElsewhere(stale.Role)
				}
				writeJSON(w, http.StatusConflict, answer)
				return
			}
			var held *store.ErrRoleHeld
			if errors.As(err, &held) {
				answer := map[string]any{
					"error":  err.Error(),
					"role":   held.Role,
					"holder": held.Holder,
				}
				if named, namedErr := scope.namesHolderConfirmed(ctx, d.sessions, held.Holder); namedErr != nil {
					writeBusUnavailable(w, namedErr)
					return
				} else if !named {
					answer = roleHeldElsewhere(held.Role)
				}
				writeJSON(w, http.StatusConflict, answer)
				return
			}
			if err != nil {
				writeStoreError(ctx, w, err, listenerwire.FaultStatus)
				return
			}
			landed = true
			// A claim that names the session it replaces writes that session's handover record
			// before the claim's own handover reads the role's records (claimHandover), so the
			// first pass runs there: the warning is the claim's answer where nothing of that
			// session is handed over, and the error the 503 of a claim that stands with no record.
			handoverWarning, handoverErr := claimHandover(ctx, r, d, logger, body.Role, replaced, body.SessionID, tries.replaced == replaced)
			startHandover(*d.delivery, body.Role, runTakenRoleDrain)
			// A claim that took a controller role from another session narrows that session
			// before it is answered, within this route's budget (narrowFormerHolder), so a notice
			// published once this claim is answered reaches the new holder alone.
			if tries.replaced != "" {
				narrowFormerHolder(ctx, d, logger, body.Role, body.SessionID, tries.replaced)
			}
			if handoverErr != nil {
				logger.Warn("listener role claim landed, but the handover of the session it replaces was not judged or its record did not store; the claim is answered 503 so its client claims again",
					slog.String("role", body.Role),
					slog.String("previous_session_id", replaced),
					slog.String("session_id", body.SessionID),
					slog.String("error", handoverErr.Error()))
				w.Header().Set("Retry-After", "1")
				writeJSON(w, http.StatusServiceUnavailable, listenerwire.APIError{Error: handoverErr.Error(), Code: listenerwire.CodeHandoverUnrecorded})
				return
			}
			answer := roleSetResponse{Interest: item}
			if roleWarning != "" {
				answer.Warnings = []string{roleWarning}
			}
			if handoverWarning != "" {
				answer.Warnings = append(answer.Warnings, handoverWarning)
			}
			writeJSON(w, http.StatusOK, answer)
			return
		}
	}
}

// roleHeldElsewhere is the 409 body of a claim of role at the edge whose standing claim names a
// holder the scope does not show (edgeScope.namesHolderConfirmed): that the role is held, and
// neither by whom nor at which claim revision, since the role read answers such a role as one no
// claim holds, at claim revision 0 (edgeScope.holderConfirmed).
func roleHeldElsewhere(role string) map[string]any {
	return map[string]any{"error": fmt.Sprintf("role %s is held by another session", role), "role": role}
}

// roleGetHandler answers GET /v1/roles/<role> with the role's live holder, its holder_state and
// its last_seen. It resolves the holder (roles.ResolveHolder, the one resolution)
// within sendRequestBudget of the request's own context, as
// a role send's first resolution through the publish route does, so a bus that does not answer is
// reported inside the caller's attempt. A holder past the live window is the 404
// writeRoleHolderError writes, naming its state and saying it released nothing: the role cannot
// be reached now, and the caller must be told so, but the claim behind it stands until the role
// reaper finds the holder gone. A claim record that cannot be decoded
// (store.ErrMalformedRoleClaim) is the publish route's 500 with no Retry-After
// (writeRoleClaimUnreadable): the bus answered it. Any other failure is a role store call that
// did not answer within its cap or that budget - the claim read or the holder's session read -
// and is answered as the publish route answers it (writeBusUnavailable): the 503 with
// Retry-After: 1 whose body begins busUnansweredPrefix and names the call, or the 413 and 400 a
// refused key gets. At the edge a holder's session read that did not answer names no holder: it
// is answered in the listener's own words, and logger gets the read's error (edgeScope.unresolved).
//
// Both answers carry claim_revision, the role bucket revision of the claim record the resolution
// read: the revision the live holder's claim was read at on the 200, and on the 404 the revision
// of a lapsed holder's claim, which stands until the role reaper takes it, or 0 for a role no
// record claims. A scheduler reads it and hands it back as POST /v1/roles/set's
// if_claim_revision, so its claim is refused if the role moved in between.
//
// Both answers carry client_instance_id too, the process the claim names as its holder
// (store.RoleClaim.ClientInstanceID): on the 200 beside the live holder, and on the 404 beside a
// lapsed holder. It is how a client sees that a role is held under its own session id by another
// process, which is what POST /v1/roles/set refuses it for; that 409 is not widened, and a
// refused claimant reads this lookup. A claim that names no process - one an earlier build
// wrote, or one whose claimant stated none - leaves the field out on both answers, as the 404
// has always left it out (listenerwire.RoleRefusal.ClientInstanceID, omitempty): a client reads
// an absent field as "no other process holds this role" and an empty one as "another process
// does", so a 200 that wrote "" would send the holder of such a claim a soft claim it does not
// need and a 409 naming itself, until its next registration adopted the claim for its process.
//
// Both answers carry handed_back where the claim carries the hand-back mark
// (store.RoleClaim.HandedBack): the holder gave this role back through a release that could not
// free the claim, so no registration renews it any more and the role claim reaper frees the role
// once that renewal has lapsed, a live window and up to one reap interval later. The key is left
// out where the claim carries no mark, as
// client_instance_id is left out where it names no process, so a client reads an absent field as
// "this claim is still its holder's" rather than having to tell false from missing.
func roleGetHandler(d *listenerDeps, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		name := strings.TrimPrefix(r.URL.Path, "/v1/roles/")
		if name == "" {
			writeJSONError(w, http.StatusBadRequest, "role is required", "role")
			return
		}
		// The path names the role in either form, its project first or its name alone, and the
		// holder is read under the key a claim of that name is keyed by (store.RoleClaimKeyOf,
		// which store.Registry.ReadRole answers). A path naming a valid role in the old form is
		// counted (store.Registry.ReadRole): a caller that looks a role up by its name alone is
		// still on the old form, though this answer, a holder's record, carries no warning of it.
		if refusal := edgeRoleRefusal(r, name); refusal != nil {
			refusal.write(w)
			return
		}
		role, _ := d.registry.ReadRole(name, roles.Valid)
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		scope := edgeScopeOf(r, nil)
		result, err := roles.ResolveHolder(ctx, d.registry, roleHolderSessions{d.sessions, d.clk()}, role)
		if errors.Is(err, store.ErrMalformedRoleClaim) {
			writeRoleClaimUnreadable(w, role, err)
			return
		}
		if err != nil {
			writeBusUnavailable(w, scope.unresolved(role, err, logger))
			return
		}
		// At the edge a holder the scope does not show, live or lapsed, is no holder the answer
		// names: the role reads as one no claim holds (edgeScope.holderConfirmed).
		confirmed, confErr := scope.holderConfirmed(ctx, d.sessions, result)
		if confErr != nil {
			writeBusUnavailable(w, confErr)
			return
		}
		result = confirmed
		if result.State != roles.Live {
			writeRoleHolderError(w, role, result)
			return
		}
		// holder_state is the state the holder's own record puts it in, live on this answer, and
		// is named exactly as the 404 of a lapsed holder names it (listenerwire.RoleRefusal) and
		// as the holder's state is named on a publish answer: a caller reads one field on every
		// role answer rather than inferring the state from the status code.
		writeJSON(w, http.StatusOK, listenerwire.RoleHolder{
			Capabilities:     append([]string{}, result.Entry.Capabilities...),
			ClaimRevision:    result.ClaimRevision,
			ClientInstanceID: result.HolderClientInstanceID,
			Dir:              result.Entry.Dir,
			HandedBack:       result.HolderHandedBack,
			Holder:           result.Holder,
			HolderState:      result.HolderState,
			Host:             result.Entry.HostOrMachine(),
			LastSeen:         &result.Entry.UpdatedAt,
			MachineID:        result.Entry.MachineID,
			Role:             role,
			Title:            result.Entry.Title,
		})
	}
}

func (d *listenerDeps) streamInspector() streamInfoLookup {
	if d.streamInfo != nil {
		return d.streamInfo
	}
	return d.client.JS()
}

func streamInfoWithin(ctx context.Context, inspector streamInfoLookup, streamName, subjectsFilter string) (*nats.StreamInfo, error) {
	type result struct {
		info *nats.StreamInfo
		err  error
	}
	resultCh := make(chan result, 1)
	go func() {
		info, err := inspector.StreamInfo(
			streamName,
			&nats.StreamInfoRequest{SubjectsFilter: subjectsFilter},
			nats.Context(ctx),
		)
		resultCh <- result{info: info, err: err}
	}()
	select {
	case result := <-resultCh:
		return result.info, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// githubRepositoryTopic is a GitHub topic read as Envoy publishes it. Its repository name runs from
// the token after the owner to the first token that is one of contracts.GithubTopicKinds or a
// wildcard, and Envoy writes each dot in a name as `_`, so a name the topic spreads over several
// tokens receives nothing.
type githubRepositoryTopic struct {
	owner string
	// name holds the name's tokens as the topic wrote them; repo is them joined with `_`.
	name []string
	repo string
	// spelled is the topic with repo in place of name.
	spelled string
	// kindFollows is whether a kind, rather than a wildcard or the topic's end, ended the name.
	kindFollows bool
	// rest holds the tokens after the name: `pr`, `7`, `>` in `...example-repo.pr.7.>`.
	rest []string
}

func parseGithubRepositoryTopic(topic string) (githubRepositoryTopic, bool) {
	const githubTopicPrefix = "notifications.github."
	remainder, ok := strings.CutPrefix(topic, githubTopicPrefix)
	if !ok {
		return githubRepositoryTopic{}, false
	}
	parts := strings.Split(remainder, ".")
	if len(parts) < 3 || parts[0] == "" {
		return githubRepositoryTopic{}, false
	}
	end := 2
	for end < len(parts) && parts[end] != "*" && parts[end] != ">" && !slices.Contains(contracts.GithubTopicKinds, parts[end]) {
		end++
	}
	repo := strings.Join(parts[1:end], "_")
	if repo == "" {
		return githubRepositoryTopic{}, false
	}
	return githubRepositoryTopic{
		owner:       parts[0],
		name:        parts[1:end],
		repo:        repo,
		spelled:     githubTopicPrefix + strings.Join(append([]string{parts[0], repo}, parts[end:]...), "."),
		kindFollows: end < len(parts) && slices.Contains(contracts.GithubTopicKinds, parts[end]),
		rest:        parts[end:],
	}, true
}

// lifecycleOnly is whether the topic is a pull request's bare subject, `pr.<n>` with nothing after
// it. That subject carries the pull request's own events, every action of its `pull_request`
// webhook (opened, synchronize, closed and the rest), and nothing else: its reviews, comments,
// mentions and checks are published as `pr.<n>.<kind>`, which only a trailing wildcard such as
// `pr.<n>.>` reaches.
func (g githubRepositoryTopic) lifecycleOnly() bool {
	return len(g.name) == 1 && len(g.rest) == 2 && g.rest[0] == "pr" && g.rest[1] != "" &&
		strings.Trim(g.rest[1], "0123456789") == ""
}

// subjectMatches reports whether the NATS subject pattern matches the concrete subject: `*` takes
// one token, and a last `>` one or more.
func subjectMatches(pattern, subject string) bool {
	want, got := strings.Split(pattern, "."), strings.Split(subject, ".")
	for i, token := range want {
		if token == ">" {
			return i == len(want)-1 && len(got) > i
		}
		if i >= len(got) || (token != "*" && token != got[i]) {
			return false
		}
	}
	return len(want) == len(got)
}

// lifecycleOnlyWarning is what a session is told when it follows a pull request's bare subject and
// none of its topics reaches that pull request's reviews: it would hear the pull request open,
// change and close, and no review, comment or check of it. The plugins register the bare subject
// beside every `pr.<n>.>` they are asked for (a NATS `>` does not match its base), so a session
// that asked for the family holds both and is told nothing.
func lifecycleOnlyWarning(parsed githubRepositoryTopic, topic string, topics []string) string {
	if !parsed.lifecycleOnly() {
		return ""
	}
	review := topic + ".review"
	if slices.ContainsFunc(topics, func(other string) bool { return subjectMatches(other, review) }) {
		return ""
	}
	return fmt.Sprintf("%s carries only the pull request's own events (opened, synchronize, closed and its other actions): subscribe to %s.> for its reviews, comments, mentions and checks as well", topic, topic)
}

// warning is what a subscription to the topic is told when its name spans several tokens. A kind
// after them, or an empty token among them (a leading, trailing or doubled dot), means the name
// was spelled with its dot, and the warning names Envoy's spelling. Otherwise the token after the
// name's first is a mistyped kind, and the warning names the kinds instead of a spelling that
// would receive nothing either. A repository whose name is itself a kind (`acme.pr.pr.7.>`) is
// read as that name, and `acme.site.pr.pr.7.>` reads as `acme/site`: the two can't be told apart.
func (g githubRepositoryTopic) warning(topic string) string {
	switch {
	case len(g.name) == 1:
		return ""
	case g.kindFollows || slices.Contains(g.name, ""):
		return fmt.Sprintf(`%s spells a repository name with a dot, and GitHub topics write each dot in a name as "_": subscribe to %s`, topic, g.spelled)
	default:
		return fmt.Sprintf(`%s: %q after %s/%s is not a GitHub topic kind (%s), and a dot in a repository name is written "_"`,
			topic, g.name[1], g.owner, g.name[0], strings.Join(contracts.GithubTopicKinds, ", "))
	}
}

func unwiredRepositoryWarning(ctx context.Context, d *listenerDeps, topic string, logger *logging.Logger) string {
	parsed, ok := parseGithubRepositoryTopic(topic)
	if !ok {
		return ""
	}
	owner, repo := parsed.owner, parsed.repo
	if strings.ContainsAny(owner, "*>") || strings.ContainsAny(repo, "*>") {
		logger.Warn("listener ignored GitHub repository topic with wildcard segment", slog.String("topic", topic))
		return ""
	}
	inspector := d.streamInspector()
	streamName := d.streamName
	if streamName == "" {
		streamName = bus.Stream
	}
	subjectsFilter := "notifications.github." + owner + "." + repo + ".>"
	info, err := streamInfoWithin(ctx, inspector, streamName, subjectsFilter)
	if err != nil {
		logger.Warn("listener stream info failed",
			slog.String("stream", streamName),
			slog.String("subjects_filter", subjectsFilter),
			slog.String("error", err.Error()))
		return fmt.Sprintf("could not verify GitHub wiring for %s/%s: %v", owner, repo, err)
	}
	if info == nil || len(info.State.Subjects) == 0 {
		return fmt.Sprintf("no GitHub event for %s/%s in the stream's retention window; is the App installed there?", owner, repo)
	}
	return ""
}

// uncapturedTopics is the set of a registration's requested topics it warns about: each
// notification topic no stream subject captures that is no role lane (bus.Client.ReachesNoSession).
// Neither the row nor the session's consumer filter (sessionConsumerFilter, bus.CanFilterOn) turns
// on this answer: a subject a later build adds captures such a topic from then on, and a topic out
// of the filter when it does would lose what the stream stores on it before the next registration
// took it in, since the consumer moves past a message its filter does not match as soon as it
// looks for its next one. So a judgement that is wrong costs a warning and loses nothing. A topic
// this build stores is no such topic while the deployed stream does not capture it, as during a
// hub move's quiesce: the stream stores it again once the narrowing ends, and the session's
// consumer then delivers it. What the row and the filter do leave out is a topic the session's
// consumer filter cannot follow as the row spells it (planWithoutLeftOut).
// It is asked once per topic, here, and the answer carries to the warning each such topic earns
// (listenerwire.UncapturedTopicWarning) — the warning a topic in this set earns only when the
// private rule has nothing to say about it, since a wildcard such as notifications.> is both, and
// what it earns is the private warning (subscribeHandler).
//
// It judges the topics on m.stream, under one ask taken here (bus.Client.AskDeployedSubjects): a
// topic m.stream's last read of the deployed subjects does not capture is named once a read of
// them that started after the ask agrees (bus.SubjectsAsk.Uncaptured), so a registration during a
// roll is not told that a topic on a subject the newer build's start added a moment ago reaches
// nothing. A read that cannot be made - no connection, ctx ending first, a read that fails - names
// no topic. A NATS user that may not read the stream is judged on the subjects m.stream holds,
// which are all it will ever have. Its one caller runs after the registration was stored, which a
// nil m refuses (consumerFor), and a nil m.stream judges the subjects this build compiles.
//
// The sentence is written once, as uncapturedTopicWarning in packages/contracts, which
// scripts/gen-go.ts emits as listenerwire.UncapturedTopicWarning. The plugins read it whole: a
// plugin hides the warning of a topic its caller did not name only when the warning is this exact
// text for that topic and the answer's session_id (warningsForNamedTopics in
// @legion/envoy-client), so the warning is built with body.SessionID, the id the answer carries.
func (m *sessionDelivery) uncapturedTopics(ctx context.Context, requested []string) map[string]struct{} {
	ask := m.stream.AskDeployedSubjects()
	uncaptured := make(map[string]struct{})
	for _, topic := range requested {
		if m.stream.ReachesNoSession(topic) && ask.Uncaptured(ctx, topic) {
			uncaptured[topic] = struct{}{}
		}
	}
	return uncaptured
}

// planWithoutLeftOut takes out of plan's topics each one the session's consumer filter leaves out
// by its fourth or fifth kind (sessionFilter): a topic that does not begin with the literal
// notifications., and a wildcard topic that fed a merge of the filter's reduction reaching another
// session's private subjects. It lists them in plan.LeftOut, which the planned write takes out of
// the row too (store.InterestPlan.LeftOut), and returns them with what made each go, which the
// handler names in its answer and in a WARN line of its own (subscribeHandler). So the row holds
// what the filter carries, no publish counts the session as a recipient for a topic its consumer
// never delivers, and the session is told.
//
// It weighs the plan's whole merge, the row it read and the topics requested together: the fifth
// kind is a property of the set, and a topic an earlier build's row holds is left out and named
// as surely as one the body names. Every requested topic is planned whatever the deployed stream
// captures (uncapturedTopics only warns), so a requested pair of wildcard topics that would merge
// so is left out here as surely as a row an earlier build stored.
func planWithoutLeftOut(sessionID string, plan store.InterestPlan) (store.InterestPlan, []filterLeftOut) {
	_, leftOut := sessionFilter(sessionID, plan.Topics)
	if len(leftOut) == 0 {
		return plan, nil
	}
	plan.LeftOut = make([]string, 0, len(leftOut))
	for _, left := range leftOut {
		plan.LeftOut = append(plan.LeftOut, left.topic)
	}
	plan.Topics = slices.DeleteFunc(slices.Clone(plan.Topics), func(topic string) bool { return slices.Contains(plan.LeftOut, topic) })
	return plan, leftOut
}

// registrationPlanAttempts bounds the plans one registration makes. Each conflict or no-op write
// means another writer stored the session's row between a plan and its write, which only an
// unsubscribe, a role claim or another registration of the same session does; three attempts
// cover a burst of those and still end, rather than letting one session's registration spin
// against a writer that keeps winning. Past them the registration is answered the
// bus-unavailable 503 and the plugin's next heartbeat registers again, with nothing stored.
const registrationPlanAttempts = 3

// registeredSession is what a registration that answers left behind: the interest row stored,
// the plan that decided it — whose Roles the warnings are read against — and the session's
// consumer. A registration whose session entry was not written leaves none of it
// (sessionEntryWriteError, listenerDeps.registerPass).
type registeredSession struct {
	row      store.Interest
	plan     store.InterestPlan
	delivery sessionDeliveryOutcome
	// dropped is the topics the edge's hold took out of that plan (edgeTopicHold.holdPlan):
	// topics of the stored row the session may not follow there, which the row and the filter
	// no longer hold and the answer's warnings name. It is empty on every other listener.
	dropped []string
	// epochChanged says the entry this registration replaced recorded no consumer delivery at
	// the same epoch: the plugin connected anew, so the relay restarts the session's consumer
	// before it relays again (sessionRelay.registered). It is read under the session's lock,
	// from the entry the write below replaces.
	epochChanged bool
	// returning says this registration makes the session live again: the record this listener's
	// cache held for it just before the registration wrote its entry read as not live -
	// unresponsive, gone with its claims still standing, or not in the cache at all
	// (session.SessionRegistry.Lookup). Such a holder answers again by registering and claims
	// nothing, since its claim still names its session, so the handler hands it the kept lane of
	// each role whose claim record the registration's renewal read for it, renewed or not
	// (store.RoleRenewal.Set, subscribeHandler). It is read under the session's lock, from the
	// cache with no bucket call, whatever the delivery mode (listenerDeps.registerPass), and is
	// false on every heartbeat of a session that was live already.
	returning bool
	// leftOut is each topic the answering pass's plan kept out of the row and the consumer's
	// filter (planWithoutLeftOut), with what made it go, which the handler names in a warning and
	// a WARN line each.
	leftOut []filterLeftOut
}

// sessionEntryWriteError is the session entry's write failing (listenerDeps.registerPass). That
// write is the one failure of a registration that leaves the interest row stored with nothing
// telling another reader the session is here, so it travels as the registration's error and no
// caller is handed the registration beside it: a caller that acted on one would act on a session
// the registry does not hold. The handler picks it out with errors.As to answer in the session
// registry's own words and not the interest row's (subscribeHandler).
type sessionEntryWriteError struct {
	// cause is what the session registry answered the write with.
	cause error
}

func (e *sessionEntryWriteError) Error() string {
	return fmt.Sprintf("write the session's entry: %v", e.cause)
}

func (e *sessionEntryWriteError) Unwrap() error { return e.cause }

// registerSession plans the session's interest row, filters its consumer on that plan and writes
// it, until the topics the consumer was filtered on are the topics the row holds
// (store.InterestPlan). Two things can part them, and both are another writer storing this
// session's row in the seconds the consumer call takes: the write is refused the revision its
// plan read (store.ErrInterestPlanConflict), or it finds the row already holds everything the
// plan would add and stores nothing, leaving a row wider than the filter. Either way it plans
// again from the row that is there, filters on that plan, and writes again. Answering 200 with
// the filter of an earlier plan would leave a topic the registration was answered 200 for out
// of the consumer until the session's next heartbeat, and every message published on it in that
// window undelivered.
//
// Nothing a pass answers carries into the next, save the gap: a pass that can give no consumer
// answers none, and that answer stands (sessionDelivery.register). The gap is the one thing this
// loop keeps of its own, because only the pass that creates the consumer is told its start fell
// below the stream's first sequence (bus.SessionConsumers.Ensure): a pass that is given no
// consumer answers nothing at all, and a pass that finds the consumer already made answers a gap
// of false (sessionDelivery.consumerFor). The flag starts false, is read out of each pass's
// answer and never back out of it, and the loop sets it on the answer of the pass that answers,
// which is the answer this registration returns. It holds within this registration's passes
// alone: the session's next registration finds the consumer there and is told no gap, so this
// answer is the only one telling the session that messages it would have been delivered are
// gone.
//
// A registration this listener can give no consumer is refused, which the caller answers by
// name: a session is delivered to through its own consumer alone, so such a registration must
// leave no interest row and no session entry behind - the row would make the listener deliver to
// a session nothing reaches, and the entry would say a session is here that receives nothing.
// The consumer is created, or has its filter set to the topics about to be stored, before the
// registration answers, so a message published on a newly followed stored topic after the answer
// is the consumer's to deliver. That refusal is why the consumer call comes before the row and
// not after it: a row written first would outlive a registration the consumer call then refuses.
//
// Each pass runs under the session's consumer lock, and the pass that answers writes the
// session's entry and confirms its consumer under it too (registerPass). The error returned here
// is the plan's, the interest row's or the session entry's, the last as a
// sessionEntryWriteError with no registration beside it. It is also the error of a consumer call
// that failed because NATS is reconnecting (deliveryRefusal.unanswered): the bus did not answer
// that call, as it does not answer store work in the same outage, and the route answers the two
// alike (writeStoreError).
//
// A registration that is not answered leaves the filter of its last pass on the session's
// consumer, and no entry of its own behind for the repair that judges that filter
// (sessionDelivery.confirmRegistered): the plan it filtered on may be one nothing stored - every
// plan outrun, the row written and the entry refused - while the registration that won the row
// was answered 200 for topics the filter leaves out. So every exit that answers no registration
// holds the filter to the row the bucket holds first (sessionDelivery.storedFilterWrite), on a
// context the client's own cannot cancel but this registration's store budget bounds, since the
// answer waits on it. One deferred settle behind an answered flag is what makes that true of
// every exit, an exit added later included. A registration refused before any consumer call was
// sent has set no filter and settles nothing (deliveryRefusal.filtered).
//
// ctx bounds the store work and the consumer calls alike (sendRequestBudget, from when the route
// took the request). projects is what the session's entry records of the token that made the
// registration (registeringProjects). hold is the edge's hold of the registration's topics, nil
// on every other listener: each plan, the first and every one made again after a conflict, is
// held to it before its filter or its row is written (edgeTopicHold.holdPlan), since each merges
// in the stored row, which another writer may have given a topic the session may not follow
// here.
func (d *listenerDeps) registerSession(
	ctx context.Context,
	budgetEnds time.Time,
	machineID string,
	body listenerwire.SubscribeRequest, planned, projects []string,
	hold *edgeTopicHold,
	logger *logging.Logger,
) (registeredSession, *deliveryRefusal, error) {
	// The gap any pass of this registration found, which the answer below carries whichever pass
	// answers.
	gap := false
	// Whether a pass of this registration sent a consumer call, which is the call that sets the
	// filter: what the settle below holds to the bucket's newest row.
	filtered := false
	// answered is set on the one return that answers this registration, and the settle below
	// runs on every other exit.
	answered := false
	// The settle holds the filter of a registration this listener did not answer to the row the
	// bucket holds. A registration filters the session's consumer on the plan it is about to
	// store, before it stores it (sessionDelivery.consumerFor), and the repair that follows its
	// session entry is what judges that filter against the bucket's newest record and row
	// (sessionDelivery.confirmRegistered). A registration that reaches no entry - every plan it
	// made was outrun, or its entry write failed - leaves the filter of a plan nothing stored
	// over the filter the registration that won the row set: that session is answered 200 for a
	// topic its consumer does not filter on, at the cost fenceFilterWrite's doc states.
	//
	// It writes the filter alone and creates no consumer, where the repair of an answered
	// registration creates one: this registration was answered nothing, so it promises no
	// consumer, and a session whose consumer a delete took away has one again at its next
	// registration. A session the bucket holds no row for is left filtering on its own agent
	// subject alone, which is every topic such a row would name.
	//
	// The session's lock, the call budget and the listener that holds no session consumers at
	// all are sessionDelivery.storedFilterWrite's, as they are every caller of it; nothing here
	// holds that lock, since the pass that set the filter released it by then (registerPass).
	//
	// It is deferred rather than written at each exit that answers no registration because an
	// exit added later would otherwise leave the filter of a plan nothing stored on the
	// session's consumer, which is the bug the settle was added for.
	defer func() {
		if answered || !filtered {
			return
		}
		// The settle outlives the client's own context, as the confirm of an answered
		// registration does: the filter it holds to the bucket's row stands whatever the client
		// does with this answer. It does not outlive the budget this registration's store work
		// had (sendRequestBudget), because the answer waits on it: a bucket that stopped
		// answering has spent that budget already, and a fence that cannot read the bucket can
		// judge nothing anyway (fenceFilterWrite), so holding the 503 for it would only spend
		// the caller's attempt (write_routes_frozen_bus_test.go).
		settleCtx, cancel := withoutCancel(ctx, d.clk(), budgetEnds)
		defer cancel()
		// The registration fails with its own answer already, so whatever end this settle meets,
		// a reconnect or a filter it leaves standing, is logged where it is met and changes
		// nothing here.
		_ = d.consumers.storedFilterWrite(settleCtx, d.registry, body.SessionID, filterAfterUnansweredRegistration)
	}()
	for attempt := 1; attempt <= registrationPlanAttempts; attempt++ {
		plan := store.InterestPlan{}
		var dropped []string
		var err error
		if attempt == 1 {
			plan, err = d.registry.PlanInterest(ctx, body.SessionID, planned)
		} else {
			plan, err = d.registry.PlanInterestAfterConflict(ctx, body.SessionID, planned)
		}
		if err == nil {
			plan, dropped, err = hold.holdPlan(ctx, plan)
		}
		if err != nil {
			return registeredSession{}, nil, err
		}
		// The topics the session's consumer filter leaves out as no topic it can follow are kept
		// out of the row this pass filters on and writes, an earlier build's row's own included.
		var leftOut []filterLeftOut
		plan, leftOut = planWithoutLeftOut(body.SessionID, plan)
		registered, answeredPass, refusal, err := d.registerPass(ctx, budgetEnds, machineID, body, plan, projects)
		registered.dropped = dropped
		if refusal != nil {
			filtered = filtered || refusal.filtered
			if refusal.unanswered != nil {
				return registeredSession{}, nil, refusal.unanswered
			}
			return registeredSession{}, refusal, nil
		}
		// The pass was given its consumer, so its call was sent and the filter it carried is the
		// plan's.
		filtered = true
		// The gap is read out of each pass's answer and never back out of it: only the pass
		// that creates the consumer is told of a gap, and a later pass finds the consumer
		// already made and answers none (sessionDelivery.consumerFor).
		if registered.delivery.answer != nil && *registered.delivery.answer.Gap {
			gap = true
		}
		// A pass that answers carries no error (listenerDeps.registerPass), so the switch
		// below is left every error there is, the entry write's among them.
		if answeredPass {
			if registered.delivery.answer != nil {
				registered.delivery.answer.Gap = &gap
			}
			registered.leftOut = leftOut
			answered = true
			return registered, nil, nil
		}
		switch {
		case err == nil:
			logger.Warn("listener plans the session's interest again: the row it stored is not the one it filtered on",
				slog.String("session_id", body.SessionID), slog.Int("plans", attempt))
		case errors.Is(err, store.ErrInterestPlanConflict):
			logger.Warn("listener plans the session's interest again: another writer stored the row",
				slog.String("session_id", body.SessionID), slog.Int("plans", attempt))
		default:
			// The pass may have stored the row without the topics it left out: the session entry's
			// write failed after the row's (sessionEntryWriteError), or the row's own answer was
			// lost. The 503 this error becomes names none of them, and the retry plans from that
			// row, so a topic only an earlier build's row held is in no later plan. The line is
			// logged here, under the registration's own limiter, so no such topic leaves the row
			// without a word.
			logFilterLeftOutLimited(logger, &registrationLeftOutLogs, body.SessionID, leftOut, leftOutByRegistration)
			return registeredSession{}, nil, err
		}
	}
	return registeredSession{}, nil, fmt.Errorf("write %s's interest record: %w after %d plans",
		body.SessionID, store.ErrInterestPlanConflict, registrationPlanAttempts)
}

// withoutCancel keeps the earlier of the registration budget and the caller's deadline, but
// not the caller's cancel. The budget is explicit because a fake clock's context does not
// report its own deadline.
func withoutCancel(ctx context.Context, clk clock.Clock, budgetEnds time.Time) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(budgetEnds) {
		budgetEnds = deadline
	}
	detached, cancel := clk.WithDeadline(context.WithoutCancel(ctx), budgetEnds)
	shown, cancelShown := clock.WithShownDeadline(detached)
	return shown, func() {
		cancelShown()
		cancel()
	}
}

// registerPass is one pass of a registration: it filters the session's consumer on plan, the
// topics the interest row is about to hold, writes that row, and on the pass that answers - the
// one whose stored row holds the topics it filtered on - writes the session's entry and confirms
// the consumer that entry promises.
//
// The session's consumer lock is taken by the consumer call that sets the filter
// (sessionDelivery.register returns it held, as the func that releases it) and released when
// this function returns, on every path out of it and on a panic with it. It is no re-entrant
// lock, so the pass takes it once and releases it once. A refusal is decided before it is taken
// and hands back noUnlock, which releases nothing.
//
// What the lock closes is the window from that filter to the row and the entry written under it.
// A relay restart rebuilds the filter from the stored row (sessionRelays.restart), so one
// landing between the filter and the row would set the filter back to a row without the topic
// this registration is answered 200 for, until this pass's own repair after its entry
// (confirmRegistered, below) reads the newest row and sets the filter that row builds: the row
// write then matches its plan, so the loop above ends content, and that repair is what puts the
// topic back. Under the lock the restart waits for the row and rebuilds the filter from it, so
// the repair has no filter of the restart's to undo. The one consumer delete made on this
// listener - a reaped record's, a deregistration's or the sweep's - runs under the same lock
// and re-reads the session's record under it (sessionDelivery.deleteConsumer), so one landing
// between the consumer call and the entry that says the session is registered would leave a
// session answered 200 with no consumer. Under the
// lock it runs wholly before this pass or wholly after it. A delete made on another listener
// takes no lock of this process, and the bucket orders that one: it reads the record after its
// own delete, and this pass reads the consumer after its entry write, so whichever of the two
// acts last repairs.
//
// Nothing the handler does with what comes back - the warnings it reads from the plan, the relay
// it tells, the answer it writes - is under the lock: a reader of this session's row and
// consumer waits on none of it (subscribeHandler).
//
// Whether this pass answers the registration comes back in a bool of its own: every pass leaves
// a registration behind, and that bool is what tells the loop which of them the registration is
// answered from, without the loop comparing the stored row to the plan a second time. It is
// true only beside a nil error, so a caller reading it has a registration to answer from: a
// pass whose entry write failed answers false and leaves no registration at all, only the error
// (sessionEntryWriteError). The gap is the loop's own: it reads the answer this pass gives and
// sets the gap on the answer of the pass that answers (registerSession).
func (d *listenerDeps) registerPass(
	ctx context.Context,
	budgetEnds time.Time,
	machineID string,
	body listenerwire.SubscribeRequest, plan store.InterestPlan, projects []string,
) (registeredSession, bool, *deliveryRefusal, error) {
	outcome, refusal, unlock := d.consumers.register(ctx, body, plan.Topics, plan.WasStopped)
	defer unlock()
	if refusal != nil {
		return registeredSession{}, false, refusal, nil
	}
	registered := registeredSession{plan: plan, delivery: outcome}
	row, err := d.registry.UpsertPlanned(ctx, store.Interest{
		SessionID: body.SessionID,
		MachineID: machineID,
		Dir:       body.Dir,
	}, plan)
	if err != nil {
		return registered, false, nil, err
	}
	registered.row = row
	if !slices.Equal(row.Topics, plan.Topics) {
		return registered, false, nil, nil
	}
	// Whether the session was live before this registration is read before its entry is
	// written, from this listener's cache with no bucket call, so a heartbeat pays nothing for
	// it: only a registration that returns the session hands its roles' kept lanes over
	// (subscribeHandler). A cache that trails the bucket can read a session another listener has
	// just registered as not live still, which costs a handover that finds nothing to do.
	_, before := d.sessions.Lookup(body.SessionID)
	registered.returning = before != session.Live
	// Every registration answered writes the session's entry: it holds the session's consumer
	// and is relayed (sessionDelivery.register), which is the only way a message reaches a
	// session. The entry is what tells every other reader that the session is registered, and
	// the repair made after it is this registration's side of the invariant that a session
	// answered 200 with consumer delivery holds a consumer filtered on the topics it was
	// answered for, whatever delete raced it, on whatever listener: a delete on another
	// listener whose record read came before this write found no record to restore from, and
	// this repair reads the bucket's newest record and interest row and makes the consumer what
	// they ask for, creating it where that delete took it away and setting its filter where the
	// live one is not what that row builds (sessionDelivery.confirmRegistered).
	if outcome.relayed() {
		previous, err := d.sessions.Get(body.SessionID)
		registered.epochChanged = err != nil || previous.Delivery != session.DeliveryConsumer || previous.Epoch != outcome.epoch
	}
	// The gap mark the session is owed (session.SessionEntry.RepositoryGap) is the write's own to
	// carry over from the entry it replaces, read at the revision it writes over
	// (session.SessionRegistry.PutWithin), so a registration never clears a mark no frame has
	// carried, also one another listener set after this listener's copy last read the entry.
	entry := sessionEntryFromSubscribe(body, machineID, outcome, projects)
	if err := d.sessions.PutWithin(ctx, body.SessionID, entry); err != nil {
		// The row is stored and nothing tells another reader the session is here, so the
		// registration travels as this error alone and no caller is handed it. The pass
		// answers nothing: the error is the registration's, and the caller's switch over it
		// returns it rather than planning again.
		return registeredSession{}, false, nil, &sessionEntryWriteError{cause: err}
	}
	if outcome.relayed() {
		// The write stands whatever the client does with the answer, so the consumer this
		// entry promises is confirmed on a context the client's own cannot cancel, as the
		// consumer delete of a deregistration is (sessionDelivery.deleteAfterAnswer). The
		// context keeps the registration's deadline (sendRequestBudget), because the answer
		// waits for the confirm, and an answer after the client's attempt reaches nobody.
		confirmCtx, cancel := withoutCancel(ctx, d.clk(), budgetEnds)
		d.consumers.confirmRegistered(confirmCtx, d, body.SessionID, outcome.ackFloor)
		cancel()
	}
	return registered, true, nil, nil
}

// subscribeHandler answers POST /v1/interests/subscribe. Its store work - the interest record's
// read and write (store.Registry.PlanInterest, then UpsertPlanned), the session entry's write,
// the renewal of the role claims this registration's own process holds
// (store.Registry.RenewRoleClaims) and the unwired-repository checks - runs within
// sendRequestBudget of the request's own context, so a bus that does not answer is the
// bus-unavailable 503 with Retry-After: 1 inside the caller's attempt (writeStoreError); a
// refused key is still its 413 or 400. Its consumer calls run on the same context, within the
// same budget, and one that failed because NATS is reconnecting is answered that same 503,
// naming the reconnect. The budget has two gaps: each read of the connection's state made once it
// has ended can add up to 100 ms (bus.ConnLockWait), and a send or subscribe that meets a
// handshake begun just after its read waits for that attempt. The session's known-session record
// is written after all of that, on a bound of its own, and the registration is answered 200 only
// once it has landed (answerRegistration).
//
// The renewal is the one thing here that cannot fail the registration. It runs once the interest
// row and the session entry are written, and whatever it could not do is logged and passed over: a
// bucket call that did not answer, a claim record this build cannot read, a renewal that lost its
// compare-and-swap. A heartbeat refused for any of those would take down the very sessions whose
// claims it keeps alive.
//
// Passed over is not forgotten. A claim the renewal could not read or write is recorded against
// its role and this session (store.Registry.RenewalFailedWithin), and so is every role the
// session may hold when the registration fails before its renewal runs - the interest record's
// read or write, or the session entry's write - since such a registration renews nothing
// (store.Registry.RecordRenewalFailures). That record is what keeps POST /v1/roles/set from
// reading a claim this listener failed to renew as one its holder abandoned
// (roleOwnSessionVerdict); store.Registry.RenewalFailedWithin says what clears it and how long
// it stands.
//
// A registration that makes its session live again also hands that session the kept lane of each
// role whose claim record its renewal read for the session (store.RoleRenewal.Set: the role topics
// of its stored row and the roles the role claim copy names for it), renewed or not
// (runKeptRoleDrain), as the claim route does (roleSetHandler) for each role the role claim copy
// names for a claimant its refresh makes live again, but the role its claim took when that claim
// lands, which its own handover hands over (runTakenRoleDrain). Such a holder - one back from
// unresponsive, or from gone with its claim still standing - answers again by registering and by
// nothing else: pi-envoy's and claude-envoy's reassertRole read the role, find the session holding
// it and claim nothing. So the registration is the event that makes the holder live again, and the
// handover starts off it rather than being left to the sweep, which would hold the copies for up to
// roleWakeInterval and drop each one whose hour ended in that wait while its holder was live
// (sweepKeptRoleLanes). A process that resumed the session can claim its role before it
// registers, and the claim route's refresh of the session's registration then makes it live
// again first, so that route hands over the lane of each role the role claim copy names for the
// session, whether or not its claim lands (roleSetHandler), and this registration reads the
// session as live already.
//
// The set is the roles weighed and not the roles renewed because a session resumed by a new
// process registers under a client instance its claim does not name: the claim still names the
// process that stopped, so the renewal renews nothing (store.Registry.RenewRoleClaims), and the new
// process's own soft claim is refused until that claim's last renewal is older than the live
// window (roleOwnSessionVerdict), yet the role is the session's and its copies are owed to it now.
// The handover resolves the holder itself, by session and not by process (roles.ResolveHolder):
// the copies of a role whose claim names this session, whichever process the claim names, are
// forwarded to this session, which reads live once this registration's entry is written; the
// copies of a role whose claim names another live session are that holder's to take; and a role
// whose claim names no live session has its lane walked with no holder.
//
// It costs one handover per role in the set, and only on a registration that returns its session
// (registeredSession.returning): a heartbeat of a session that was live already starts none and
// costs nothing it did not cost before. A handover reads the lane's head before it resolves the
// holder (readKeptLaneHead, two stream reads), so a role with nothing kept for it costs those two
// reads, and a cache that trails the bucket and reads a live session as not live costs at worst a
// handover that finds nothing to do. Each runs in a goroutine under a context of its own, so this
// answer waits for none of it.
func subscribeHandler(d *listenerDeps, machineID string, logger *logging.Logger) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		var body listenerwire.SubscribeRequest
		if !decodeAPIBody(w, r, &body) {
			return
		}
		body.SessionID = strings.TrimSpace(body.SessionID)
		if body.SessionID == "" {
			writeJSONError(w, http.StatusBadRequest, "session_id is required", "session_id")
			return
		}
		if refusal := sessionNotBound(r, logger, body.SessionID); refusal != "" {
			writeJSONError(w, http.StatusForbidden, refusal, "session_id")
			return
		}
		logger.Info("listener subscribe", slog.String("session_id", body.SessionID), slog.Any("topics", body.Topics), slog.Int("port", body.Port), slog.Bool("self_subscribed", body.SelfSubscribed), slog.String("dir", body.Dir), slog.String("plugin", body.Plugin), slog.String("plugin_version", body.PluginVersion))
		// A registration naming a serving port is refused before anything is stored: this
		// listener opens no connection to a session, so a stored registration carrying one
		// would leave its session waiting for deliveries that never come. The refusal names the
		// field, as every other refusal of this route does, and says what to send instead.
		if body.Port > 0 {
			writeJSONError(w, http.StatusBadRequest, "port is not supported: this listener delivers nothing to a session's port. Register with no port (port 0) and receive the session's messages from its own consumer (delivery.consumer).", "port")
			return
		}
		// One budget, taken here, bounds this registration's store work and every one of its
		// consumer calls: each pass's create or update and the repair after the entry
		// (sendRequestBudget, which says why it is shorter than the client's attempt, or a test's
		// registrationBudget).
		clk := d.clk()
		budgetEnds := clk.Now().Add(d.registrationBudgetOr())
		budget, cancelBudget := clk.WithDeadline(r.Context(), budgetEnds)
		defer cancelBudget()
		ctx, cancel := clock.WithShownDeadline(budget)
		defer cancel()
		// At the edge each topic the registration names is held to the token's projects, and a
		// GitHub topic to the repositories their issues resolve to, read fresh for it within this
		// route's budget, before anything is planned or stored; each plan's topics, the stored
		// row's among them, are held the same way below (edgeTopicHold).
		hold := newEdgeTopicHold(r, d.repositories, body.SessionID, logger, clk, budgetEnds)
		topicRefusal, err := hold.refusal(ctx, body.Topics)
		if err != nil {
			hold.answerRepositoryOutage(ctx, w, d.registry, d.sessions, machineID, err)
			return
		}
		if topicRefusal != nil {
			logger.Warn("edge listener refused a registration", slog.String("session_id", body.SessionID),
				slog.String("reason", topicRefusal.body.Reason), slog.Any("refused", topicRefusal.body.Refused))
			topicRefusal.write(w)
			return
		}
		// A registration as another principal than the session's known-session record names is
		// admitted only once that record names no principal, before anything of the session
		// changes: its entry, its consumer, its relay, a role claim released or renewed. The
		// handover gate on every listener reads the record's principal as the one the session last
		// registered as, so a registration admitted while the record still named the earlier
		// principal would have another session's unread messages copied to it, and the successor
		// read name it, for a principal it no longer acts for. The admission clears only the
		// principal, by a compare-and-swap at the bucket's leader, and keeps the rest of the
		// record, so a registration refused below leaves its session known as it was
		// (session.KnownSessions.AdmitRegistration). A record that could not be read or cleared
		// refuses the registration 503 with Retry-After: 1 with nothing admitted, and the client
		// registers again. The revision the admission read or wrote is the one the registration's
		// own record write is fenced on, below.
		//
		// A store whose bucket is not open (session.ErrKnownSessionsUnavailable) can read and
		// write no record. It opens only once an attempt of the store's own succeeds
		// (session.KnownSessions says how often it attempts), which on a listener whose NATS
		// grant does not carry the bucket is not before the grant does, so a 503 here would refuse
		// every registration and heartbeat for as long as that lasts. Such a registration is
		// admitted with no principal recorded, and answered with a warning that says so
		// (knownBucketNotOpenWarning), and this listener refuses every claim's handover while its
		// bucket is not open (handoverRefusal), as the base did before any registration recorded a
		// principal. The admission keeps that state, so its own write below writes nothing even
		// where the bucket opened since (session.Admission).
		principal := requestPrincipal(r)
		admission, err := d.known.AdmitRegistration(ctx, body.SessionID, principal)
		if err != nil && !errors.Is(err, session.ErrKnownSessionsUnavailable) {
			logger.Warn("listener refused a registration whose principal it could not record first",
				slog.String("session_id", body.SessionID), slog.String("error", err.Error()))
			w.Header().Set("Retry-After", "1")
			writeJSONError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		// At the edge every claim the session holds of a role of none of the token's projects,
		// which another listener granted it or a token that listed more did, is released before
		// anything of the registration is stored, and the answer's warnings name it
		// (store.Registry.ReleaseRefusedRoleClaims). A release that fails refuses the registration
		// with the retryable 503 (writeEdgeReleaseRefusal): the claim stands, and nothing else
		// frees it while the session lives. The roles weighed are the stored row's role lanes and
		// the claim copy's, and the role bucket's own claims while that copy cannot be served.
		released, err := hold.releaseRefusedRoles(ctx, d.registry)
		if err != nil {
			logger.Warn("edge listener could not release a role claim of a project the session's token does not list; the registration is refused 503",
				slog.String("session_id", body.SessionID), slog.String("error", err.Error()))
			writeEdgeReleaseRefusal(ctx, w, err)
			return
		}
		// The relay holds the session's frames to the projects of the token this registration was
		// admitted on, which it keeps in memory and never reads back from a stored record
		// (edge_frames.go). It is recorded before the registration writes the session's entry, so
		// the relay the entry's write starts already has it.
		d.consumers.admitHeld(r, body.SessionID)
		// One read and one merge decide this registration's topics, which are both the row it
		// stores and the filter of the session's own consumer (store.Registry.PlanInterest). The
		// claim of the controller role behind a project's notice lane
		// (notifications.legion.<project>.controller, where a Legion daemon of an earlier
		// release publishes its controller notices) is read
		// for the topics the body names and for the row it already holds together, since either
		// may name that lane, which its holder registers because a Legion controller receives
		// that lane from its own consumer now and from no core subscription of its own
		// (INFRA-771): a heartbeat whose body leaves the lane out therefore keeps it in the filter
		// and in the row alike, and the write below stores this plan rather than deciding it a
		// second time (store.Registry.UpsertPlanned).
		//
		// The session holds that role when the role's claim record names it, read from the claim
		// bucket and not from this listener's copy of the claims, which can lack a claim the
		// store gives the session or name one the store has moved to another session. The claim
		// is read only when one of the two names such a lane, so no other registration waits on
		// it, and a registration whose claim read did not answer or failed is refused the
		// bus-unavailable 503 rather than stored without the lane: the stored topics are the
		// consumer's filter, and a notice published while the lane is out of it reaches the
		// controller on no later path. The row's own read is the registry cache's on every
		// heartbeat, and one that fails refuses the registration as the write it precedes would.
		requested := append(slices.Clone(body.Topics), contracts.LegacyAgentSubject(body.SessionID))
		// Every requested topic is planned: the merge drops a private-subject topic from the plan
		// (store.MergedTopics), each pass keeps out of its plan the topics the session's consumer
		// filter leaves out as no topic it can follow (planWithoutLeftOut), which the answer names
		// below, and nothing else is left out, a topic no stream subject captures included
		// (uncapturedTopics, below, which names such a topic in a warning once the registration is
		// stored).
		registered, refusal, err := d.registerSession(ctx, budgetEnds, machineID, body, requested, registeringProjects(r), hold, logger)
		if refusal != nil {
			logger.Warn("listener refused a registration it can give no session consumer",
				slog.String("session_id", body.SessionID), slog.String("reason", refusal.Reason), slog.Int("status", refusal.status))
			writeJSON(w, refusal.status, refusal)
			return
		}
		// The registration writes the session's entry under the lock it holds, and a write the
		// session registry did not answer is the registration's failure in that registry's own
		// words and not the interest row's: the row is stored, and nothing tells another reader
		// the session is here (sessionEntryWriteError). It is answered before the ordinary store
		// error below, and nothing past here reads a registration whose entry was never written.
		// A consumer call that failed because NATS is reconnecting is answered as that ordinary
		// store error, since the bus did not answer it either (registerSession).
		//
		// Each of those failures ends the registration before its renewal, so no claim the
		// session holds is renewed by this heartbeat. Each is recorded as a failed renewal of
		// every role the session may hold - the roles the role claim copy names for it and the
		// role topics of its cached interest row, read with no bucket call, since the bus is what
		// just failed - before the answer, so a second process of the session is not granted a
		// role whose renewal this listener could not make (store.Registry.RecordRenewalFailures,
		// roleOwnSessionVerdict).
		if err != nil {
			// Only the edge's hold of a plan's topics reads repositories (edgeTopicHold.holdPlan):
			// a stored GitHub topic whose answer could not be read is the edge's own 503, answered
			// as the body's is.
			if errors.Is(err, errRepositoriesUnknown) {
				hold.answerRepositoryOutage(ctx, w, d.registry, d.sessions, machineID, err)
				return
			}
			d.registry.RecordRenewalFailures(body.SessionID, err)
			var entryErr *sessionEntryWriteError
			if errors.As(err, &entryErr) {
				logger.Error("listener session registry put failed", slog.String("session_id", body.SessionID), slog.String("error", entryErr.cause.Error()))
				writeStoreError(ctx, w, fmt.Errorf("session registry unavailable: %w", entryErr.cause), http.StatusServiceUnavailable)
				return
			}
			logger.Warn("listener could not register the session's interest",
				slog.String("session_id", body.SessionID),
				slog.Any("topics", body.Topics),
				slog.String("error", err.Error()))
			writeStoreError(ctx, w, err, http.StatusServiceUnavailable)
			return
		}
		item, plan, delivery := registered.row, registered.plan, registered.delivery
		// A topic this registration did not store, and one it stored that no stream subject
		// captures yet, is named in a warning, with the rest of the registration stored, rather
		// than refusing the registration whole: a session reads only what its own consumer holds
		// and a refusal leaves it no consumer at all, while such a topic need not have been typed
		// by anyone. A released pi-envoy registers every subject it has open, a fork parent's
		// agent subject and any topic its envoy_subscribe took included.
		//
		// A topic reaching a private stream subject that is not this session's
		// (bus.ReachesPrivateStreamSubject, over bus's privateStreamSubjects) is out of the plan
		// (store.MergedTopics): the topics stored drive the listener's fan-out
		// (`store.Registry.Match`) and the filters of the session's own consumer
		// (`sessionConsumerFilter`), and such a topic
		// would hand this session messages meant for another session or for another project's
		// controller. The plan drops such a topic from the stored row too, so a row an earlier
		// build stored with one, and the lane of a session that has since lost the controller
		// role, are cleaned by this registration.
		//
		// A topic no stream subject captures is stored, and uncapturedTopics says which of them
		// the answer names. It is judged here, after the registration is stored, because only the
		// answer turns on it. What a caller names by hand is still refused by name where nothing
		// would be stored: /v1/messages/publish refuses such a publish.
		//
		// The private rule is asked first: a wildcard such as notifications.> or
		// notifications.*.x reaches a private stream subject and is captured by no stream subject
		// at all, and what it earns is the private warning. The uncaptured sentence tells such a
		// caller to follow a notifications.team.<name> topic, which is no answer to a wildcard
		// over every session's inbox.
		//
		// A topic the session's consumer filter leaves out as no topic it can follow, one that
		// does not begin with the literal notifications. and a wildcard that fed a merge of the
		// filter reaching another session's private subjects, is out of the plan and the row
		// (planWithoutLeftOut), the row's own included, so no publish counts the session as a
		// recipient for it. Each is named once, in a warning that says why, after the loop below,
		// which leaves it to that warning, and in a WARN line of its own (filterLeftOutLine): a
		// topic that leaves the filter is never left silently.
		//
		// The roles are the last plan's, which decided the row that was stored. A topic of the
		// stored row that the edge's hold dropped from that plan (edgeTopicHold.holdPlan) is named
		// last: it is gone from the row and from the consumer's filter.
		uncaptured := d.consumers.uncapturedTopics(ctx, requested)
		warnings := make([]string, 0)
		for _, topic := range requested {
			if bus.ReachesPrivateStreamSubject(body.SessionID, topic, plan.Roles) {
				warnings = append(warnings, fmt.Sprintf("%s was not registered: it reaches a private stream subject (another session's inbox, a failed-delivery lane, or a Legion controller notice lane), and of those a session registers only its own agent subject, %s, and the notice lane of a project whose controller role it holds",
					topic, contracts.LegacyAgentSubject(body.SessionID)))
				continue
			}
			if slices.Contains(plan.LeftOut, topic) {
				continue
			}
			if _, named := uncaptured[topic]; named {
				warnings = append(warnings, listenerwire.UncapturedTopicWarning(topic, body.SessionID))
			}
		}
		for _, topic := range registered.dropped {
			warnings = append(warnings, edgeDroppedWarning(topic, hold.projects))
		}
		if len(warnings) > 0 {
			logger.Warn("listener subscribe warned about private, uncaptured or edge-dropped topics of the registration",
				slog.String("session_id", body.SessionID), slog.Any("warnings", warnings))
		}
		for _, left := range registered.leftOut {
			warnings = append(warnings, left.warning(body.SessionID))
		}
		// The line is logged once per session and topic an hour (registrationLeftOutLogs): a
		// followed topic comes back on every heartbeat, and each answer of 200 names it again. A
		// registration whose known-session record then fails logs the line here all the same, and
		// its 503 (answerRegistration) names nothing; its client's retry names again only the
		// topics the retry's body names, since the row this registration stored holds no topic it
		// left out. A registration whose pass fails with an error after its plan (registerSession)
		// logs the line there and names nothing, and a refusal logs no line and names nothing.
		logFilterLeftOutLimited(logger, &registrationLeftOutLogs, body.SessionID, registered.leftOut, leftOutByRegistration)
		// A topic the registration stored in the old form of its name, an issue's without its
		// project or a role's or an agent's without one, is stored as the caller wrote it and
		// every reader takes both forms; the answer names its new form, and the registry counts
		// it (store.Registry.LegacyTopicWarnings). Only the caller's own topics are weighed, so
		// the agent subject this route adds itself is never counted for a caller that has moved.
		// A topic no stream subject captures yet is stored like any other, so it is weighed too.
		var stored []string
		for _, topic := range body.Topics {
			if !bus.ReachesPrivateStreamSubject(body.SessionID, topic, plan.Roles) && !slices.Contains(plan.LeftOut, topic) {
				stored = append(stored, topic)
			}
		}
		warnings = append(warnings, d.registry.LegacyTopicWarnings(body.SessionID, stored)...)
		if delivery.relayed() {
			// The mark tells it which of its runs restarted after this registration: those
			// need no restart for its epoch (sessionRelays.apply); and which pause the
			// registration ends at once: one on a frame sent before it (relayRun.waitPause),
			// whatever the epoch.
			d.consumers.relay.registered(body.SessionID, registered.epochChanged, delivery.heard)
		}
		// The registration is this process's heartbeat, so it is where the claims it holds
		// say they are still held: every claim naming this session and this client instance
		// is stamped renewed, and a claim that names no process at all is adopted by the
		// first registration of the session holding it that states a process, while no
		// registration that states none has renewed it (store.RoleClaim.RenewedWithoutProcess).
		// A registration stating no process renews the claims of this session that name none
		// and adopts nothing, so the claim of a client that states none ages out for nobody
		// while it runs. The renewal comes after the records above, so it never costs them,
		// and the known-session record written after it has a bound of its own
		// (answerRegistration), so it never costs that one either.
		//
		// The roles it weighs are the role topics of the stored row this registration's own
		// UpsertPlanned returned - the bucket's row, read by that write and merged with the
		// plan, so no cache that has not yet followed the bucket hides one - and the roles the
		// role claim copy names for the session, and each of them is renewed only as its own
		// claim record, read here, says (store.Registry.RenewRoleClaims). A claim the copy lost
		// is renewed from the row, and one the copy names that the store gives another session
		// or nobody is left alone. While the copy cannot answer, the row's roles are the set,
		// which is no failure. Nothing on the row decides a renewal on its own: a claim a
		// hand-back could not free carries that hand-back as a mark of its own
		// (store.RoleClaim.HandedBack, written by POST /v1/interests/unsubscribe), and no
		// registration renews a marked claim, which the role claim reaper then frees at its
		// first pass past the live window.
		//
		// A role whose claim read or write did not answer or failed is the renewal's failure:
		// it is in the error logged below, and the renewal records it against that role and
		// this session, where POST /v1/roles/set reads it (roleOwnSessionVerdict);
		// store.Registry.RenewalFailedWithin says what clears that record and how long it
		// stands. A lost compare-and-swap, a claim another session or process holds, a
		// handed-back claim and a role with no claim record are none: the record said what
		// stands.
		//
		// At the edge the renewal is held to the token's projects as a new claim is
		// (edgeTopicHold.holdsRole, which holds every role off the edge): a claim of a role of
		// none of them was released above, and one granted since is not renewed.
		renewal, err := d.registry.RenewRoleClaims(ctx, body.SessionID, strings.TrimSpace(body.ClientInstanceID), registered.row, hold.holdsRole)
		logger.LogEvent(slog.LevelDebug, "listener subscribe weighed the session's role claims",
			slog.String("session_id", body.SessionID),
			slog.Any("roles", renewal.Set),
			slog.Any("renewed", renewal.Renewed))
		if err != nil {
			logger.Warn("listener subscribe left a role claim unrenewed",
				slog.String("session_id", body.SessionID),
				slog.String("error", err.Error()))
		}
		for _, role := range released {
			warnings = append(warnings, edgeReleasedRoleWarning(role, hold.projects))
		}
		// A registration that returns its session hands that session the kept lane of each role
		// whose claim record the renewal read for it, renewed or not: such a holder claims nothing
		// when it answers again, and one resumed by a new process renews nothing either, since
		// its claim names the process before it. Each handover resolves the role's holder itself.
		// A heartbeat of a session that was live already starts no handover
		// (registeredSession.returning).
		if registered.returning {
			for _, role := range renewal.Set {
				startHandover(*d.delivery, role, runKeptRoleDrain)
			}
		}
		warningCtx, cancelWarnings := clock.WithShownTimeout(d.clk(), ctx, sendRequestBound(unwiredRepositoryWarningTimeout))
		defer cancelWarnings()
		warnedRepositories := make(map[string]struct{})
		for _, topic := range body.Topics {
			parsed, ok := parseGithubRepositoryTopic(topic)
			if !ok {
				continue
			}
			if warning := parsed.warning(topic); warning != "" {
				warnings = append(warnings, warning)
				continue
			}
			if warning := lifecycleOnlyWarning(parsed, topic, body.Topics); warning != "" {
				warnings = append(warnings, warning)
			}
			key := parsed.owner + "\x00" + parsed.repo
			if _, seen := warnedRepositories[key]; seen {
				continue
			}
			warnedRepositories[key] = struct{}{}
			if warning := unwiredRepositoryWarning(warningCtx, d, topic, logger); warning != "" {
				warnings = append(warnings, warning)
			}
		}
		// The answer goes through answerRegistration, which writes the session's known-session
		// record first, fenced on the admission above; its comment states the rule every answer
		// of this route keeps, and why every 200 is answered there and no refusal is.
		answerRegistration(w, r, d, admission, session.KnownSession{
			SessionID:    body.SessionID,
			Title:        body.Title,
			Capabilities: body.Capabilities,
			Topics:       item.Topics,
			Principal:    principal,
		}, listenerwire.SubscribeResponse{Interest: item.Wire(), Warnings: warnings, Delivery: delivery.answer}, logger)
	}
}

// knownRecordWriteTimeout bounds the one write of a session's known-session record a registration
// makes before it answers (answerRegistration). The bound is the write's own, armed as the write
// starts, so the store work before it cannot spend it: that work shares sendRequestBudget, which on
// a loaded box it can take whole. One second is what the send route gives its one read of a target
// (sendSessionReadTimeout); after the budget it keeps a registration's answer inside 4.5 s, within
// the 5 s envoy-client gives each attempt (packages/envoy-client/src/transport.ts) and this
// listener's 10 s write timeout (main.go), but for the two gaps subscribeHandler names: a read of
// the connection's state once a bound has ended, and a handshake begun just after a send's or
// subscribe's read.
const knownRecordWriteTimeout = 1 * time.Second

// knownRecordWriteBound is knownRecordWriteTimeout, scaled up with the route budget in a test build
// whose budget is longer than production's (sendRequestBound), and kept at 1 s in every other
// build, the 350 ms one included: the write's bound is its own on purpose, so the build that
// shortens the budget does not shorten it. In the alone rigs' 2 h build it is about 34 minutes,
// past envoy-go-race's 30-minute -timeout for cmd/listener by only 4 minutes, so a guard raised
// past it moves the build's budget.
func knownRecordWriteBound() time.Duration {
	return max(knownRecordWriteTimeout, sendRequestBound(knownRecordWriteTimeout))
}

// answerRegistration is the one place subscribeHandler answers a registration it accepted: it
// writes record, the session's known-session record with the topics the registration stored and
// the principal it presented, and answers answer.
//
// The rule: a registration is answered 200 only once that write has landed, with two exceptions
// below. The record is what a send to the session is stored on once its entry is gone, which a
// released Legion pod's session is (the send route's `200 stopped` with `recipient_state: gone`,
// sendHandler). A registration answered 200 that left no record would make the next such send
// the 404 of a session no store knows, and a session whose pod is released before its next
// heartbeat - which would write the record, since this listener's copy holds none - is then not
// stored for at all. Under 32 busy loops the store work before this write can spend the whole
// budget, and a write that shared it would then never be sent (bus.BoundedOn starts no call on a
// context that has ended) while the registration is answered 200 (dispatch://INFRA-3149), so the
// write is bounded on its own (knownRecordWriteTimeout).
//
// The record names the principal of the credential this registration presented
// (requestPrincipal), none included, which a claim naming this session as the one it replaces is
// held to (handoverRefusal): the session binding refused a broker token naming any other session,
// so a principal is recorded only from this session's own credential or from one that acts for
// every session. A record naming another principal had its principal cleared before the
// registration was admitted (admission, session.KnownSessions.AdmitRegistration). The write is a
// compare-and-swap at exactly the revision that admission read or wrote
// (session.KnownSessions.RecordRegistrationWithin): a record written since - by another
// registration of this session, through any listener, whose admission cleared this principal or
// whose write recorded its own, or by an interest change or a stop - is left as it is, so this
// registration can never put back a principal another registration's admission cleared.
//
// A write that did not land is answered by what the bucket's leader holds after it, as
// RecordRegistrationWithin reads it:
//
//   - session.ErrPrincipalUnrecorded that the bucket answered - the compare-and-swap a record
//     written since the admission beat (session.ErrRecordWrittenSince), or a write the bucket
//     refused after which its leader names another principal - is answered 503 with Retry-After:
//     1 naming it: the handover gate would read another principal as the one this session last
//     registered as, so the client registers again until the record names the principal it
//     registers as.
//   - session.ErrRecordStands over a write the bucket refused, while its leader holds the
//     session's record naming this registration's principal, recorded, is the first exception:
//     the write's WARN beside the 200. The session is recorded as the principal it registers as,
//     the failure cost the record only its topics and last_seen, and a retry would meet the same
//     refusal.
//   - Every other failure is answered as the store error it is (writeStoreError). A write that
//     nothing answered, and a leader read after a failed write that nothing answered, are the
//     bus-unavailable 503 with Retry-After: 1, whatever the leader holds: ErrRecordStands and
//     ErrPrincipalUnrecorded among them, the read's failure being the one an
//     ErrPrincipalUnrecorded wraps then. A write the bucket refused while its leader holds no
//     record of the session, or one naming no recorded principal, is the store's own refusal
//     (413 for a record past the bucket's message size, 400 for any other), which the client does
//     not retry: the session would otherwise be told it is registered with no record of it.
//
// envoy-client's transport makes a second attempt of any status at or past 500, and each plugin's
// heartbeat then buys one extra call and asks again at every heartbeat after it (pi-envoy's
// ensureHeartbeat, claude-envoy's heartbeat). Nothing the registration stored before the write is
// undone: its interest row, entry and consumer stand, and the retry is a registration like any
// other, admitted afresh, which writes the record because this listener's copy holds none.
//
// The second exception is a listener whose known-session store is not open. A registration
// admitted while the bucket was not open writes nothing, whether or not the bucket opened since
// (session.ErrKnownSessionsUnavailable), and is answered 200 with knownBucketNotOpenWarning,
// logged at most once a minute (warnKnownBucketNotOpen); no store at all writes nothing and
// answers nil, so it is answered 200 as well. Such a listener is the listener the known-session
// store's comment describes, which knows no session past its entry. A 503 there would refuse every
// registration for as long as the bucket stays shut, live sessions' heartbeats among them, which
// costs more than the 404 a send meets for a session whose process is already gone.
//
// Every 200 this route answers is answered here, and nothing else is: a branch that accepts a
// registration, the registration that asked for no consumer and is given one
// (sessionDelivery.consumerFor) among them, answers through this function, so it writes the record
// before its 200 as every other does; and a refusal - the delivery refusals, the 503s above, and
// any refusal added later - must not, so a refused registration writes no record of a session it
// did not register.
func answerRegistration(w http.ResponseWriter, r *http.Request, d *listenerDeps, admission session.Admission, record session.KnownSession, answer listenerwire.SubscribeResponse, logger *logging.Logger) {
	ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), knownRecordWriteBound())
	defer cancel()
	err := d.known.RecordRegistrationWithin(ctx, admission, record)
	switch {
	case err == nil:
	case errors.Is(err, session.ErrKnownSessionsUnavailable):
		answer.Warnings = append(answer.Warnings, knownBucketNotOpenWarning)
		warnKnownBucketNotOpen(logger, d.clk().Now(), record.SessionID)
	case errors.Is(err, session.ErrRecordStands) && storeAnswer(err):
		logger.Warn("listener known-session record not written; the record that stands names this registration's principal",
			slog.String("session_id", record.SessionID), slog.String("error", err.Error()))
	case errors.Is(err, session.ErrPrincipalUnrecorded) && (errors.Is(err, session.ErrRecordWrittenSince) || storeAnswer(err)):
		logger.Warn("listener known-session record not written; the record may name another principal",
			slog.String("session_id", record.SessionID), slog.String("error", err.Error()))
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	default:
		logger.Warn("listener known-session record not written; the registration is refused with the store's answer",
			slog.String("session_id", record.SessionID), slog.String("error", err.Error()))
		writeStoreError(ctx, w, err, http.StatusServiceUnavailable)
		return
	}
	writeJSON(w, http.StatusOK, answer)
}

// registerV1Routes builds the /v1 routes over the listener's dependencies, which main hands over
// only once every store is open, so no handler can see a store that is not. The Legion agent
// registry is the one that may be unavailable, and its routes answer that themselves
// (legionAgentRegistry).
func registerV1Routes(v1 *http.ServeMux, d *listenerDeps, machineID string, logger *logging.Logger) {
	v1.HandleFunc("/v1/interests/subscribe", subscribeHandler(d, machineID, logger))
	v1.HandleFunc("/v1/interests/unsubscribe", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		// The body is trimmed below: a request that leaves client_instance_id out states no
		// process, as listenerwire.UnsubscribeRequest says.
		var body listenerwire.UnsubscribeRequest
		if !decodeAPIBody(w, r, &body) {
			return
		}
		body.SessionID = strings.TrimSpace(body.SessionID)
		body.ClientInstanceID = strings.TrimSpace(body.ClientInstanceID)
		if body.SessionID == "" {
			writeJSONError(w, http.StatusBadRequest, "session_id is required", "session_id")
			return
		}
		if refusal := sessionNotBound(r, logger, body.SessionID); refusal != "" {
			writeJSONError(w, http.StatusForbidden, refusal, "session_id")
			return
		}
		logger.Info("listener unsubscribe", slog.String("session_id", body.SessionID), slog.Any("topics", body.Topics))
		// The removal runs within sendRequestBudget on the listener's clock, as subscribe's
		// write does. Store work that did not answer is the bus-unavailable 503. The
		// consumer's filter update after it runs within the same request budget, since the
		// client waits for it too.
		ctx, cancel := clock.WithShownTimeout(d.clk(), r.Context(), listenerSendRequestBudget)
		defer cancel()
		// The role claims released are the ones this process holds, never the whole session's:
		// a session id names no process, and a second process that resumed this one's id hands
		// back a role it does not hold. This route never forces a release; DELETE
		// /v1/interests/<session_id> is the one that does.
		removed, err := d.registry.Remove(ctx, body.SessionID, body.Topics, store.RoleReleaseAuthority{ClientInstanceID: body.ClientInstanceID})
		if err != nil {
			writeStoreError(ctx, w, err, listenerwire.FaultStatus)
			return
		}
		// The session now follows what is left of its topics: its known-session record says so,
		// so a publish stops counting it as a recipient of the ones just removed, and its
		// consumer, when the relay serves it one, stops filtering on them. The record is written
		// before the consumer call, so the record a publish counts its recipients by never waits
		// on a consumer; the call then gets what is left of the budget. A filter update that
		// failed because NATS is reconnecting is answered as store work the bus did not answer,
		// as a registration's consumer call is (refollow); the topics are out of the record
		// already. envoy-client's retry removes them again and sets the filter; a caller whose
		// retry finds them gone (Dispatch's unsubscribeSession) leaves the filter to the
		// session's next registration. A first attempt that took the record's last topic
		// deleted the record, and the retry finds none: the store answers that as nothing
		// removed and no error (store.Registry.Remove), so the retry answers 200 once its own
		// filter update is answered; one that meets the reconnect again is the same 503.
		recordFollowedTopics(ctx, d, body.SessionID, logger)
		if err := d.consumers.refollow(ctx, d, body.SessionID); err != nil {
			writeStoreError(ctx, w, err, http.StatusServiceUnavailable)
			return
		}
		// removed is every topic the request named that the record no longer holds, with the
		// other forms of them the record held (store.Registry.Remove), so a named topic the
		// record never held is in it too. It differs from the request over a role lane topic the
		// record kept: a release that may not free the claim leaves the lane topic standing
		// (store.Registry.Remove), the interest half of a claim that still stands, and echoing
		// the request would tell the client a topic was removed while the record still holds it.
		// A deregistration, which names no topic and deletes the whole record, a release whose
		// every named topic was kept, and a removal from a session the bucket holds no record
		// for all answer the empty list, and the store's nil is written as that empty list
		// rather than as null.
		if removed == nil {
			removed = []string{}
		}
		writeJSON(w, http.StatusOK, listenerwire.UnsubscribeResponse{Removed: removed})
	})
	v1.HandleFunc("/v1/roles/set", roleSetHandler(d, machineID, logger))
	v1.HandleFunc("/v1/roles/", roleGetHandler(d, logger))
	v1.HandleFunc("/v1/registry/", sessionEntryHandler(d))
	v1.HandleFunc(sessionSuccessorsPattern, sessionSuccessorsHandler(d))
	v1.HandleFunc("/v1/legion/agents", legionAgentsHandler(d, logger))
	v1.HandleFunc("/v1/legion/agents/sessions/", legionAgentSessionHandler(d, logger))
	v1.HandleFunc("/v1/legion/agents/roles/", legionAgentRoleHandler(d))
	v1.HandleFunc("/v1/legion/projects/", legionProjectHandler(d, logger))

	// A DELETE here removes every interest of a session, so its record is left naming none and a
	// publish counts it for nothing, and its consumer is refollowed on what is left, as the
	// unsubscribe route's are. Both run on the context adminInterestsHandler bounds by
	// sendRequestBudget, and a refollow that failed because NATS is reconnecting is that route's
	// 503.
	v1.Handle("/v1/interests/", adminInterestsHandler(routesTimeouts{d}, d.registry, d.sessions, d.repositories, func(ctx context.Context, sessionID string) error {
		recordFollowedTopics(ctx, d, sessionID, logger)
		return d.consumers.refollow(ctx, d, sessionID)
	}, logger))
	v1.Handle("/v1/sessions", sessionsHandler(d.registry, d.sessions, d.repositories))
	v1.Handle("/v1/sessions/", deleteSessionHandler(d, logger))
	v1.Handle(relaySocketPattern, relaySocketRoute(d.relaySockets))
	v1.HandleFunc(sendRoute, sendHandler(d, logger))
	v1.HandleFunc(publishRoute, publishHandler(d, logger))
	v1.HandleFunc("/v1", func(w http.ResponseWriter, r *http.Request) {
		writeJSONError(w, http.StatusNotFound, "not found")
	})
	v1.HandleFunc("/v1/", func(w http.ResponseWriter, r *http.Request) {
		writeJSONError(w, http.StatusNotFound, "not found")
	})
}
