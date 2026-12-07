// Package notify is the daemon's client for the Envoy listener: it publishes persisted workflow
// notices through its publish route, reads a role's holder through its role route, and ends a
// session's registration through its session route.
package notify

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sjawhar/envoy/listenerwire"
	"github.com/sjawhar/envoy/roleholder"

	"github.com/sjawhar/legion/daemon/internal/redact"
)

const requestTimeout = 10 * time.Second

// listenerServer is how a request's error names the Envoy listener when its address does not parse
// (redact.RequestError). envoy_url can carry a user name and a password, and a dial's or a
// resolver's error names the host, which is a password's tail when it holds an unencoded "@": every
// request that got no answer is named through redact.RequestError, which unwraps to the request's
// own error.
const listenerServer = "the Envoy listener"

// refusalBodyLimit bounds how much of a refused publish's body the error carries: the listener
// answers `{"error": ...}` (packages/envoy/cmd/listener/api.go writeJSONError).
const refusalBodyLimit = 4096

// ErrNoHolder is a role publish the listener refused because no live session holds the role: nobody
// claimed it, or its holder's registration lapsed past the gone horizon (writeRoleHolderError,
// packages/envoy/cmd/listener/api.go). Every listener release answers it, 404 with one of the
// shared no-holder reasons (roleholder.IsNoHolderReason). It is the ordinary state before a
// role's session claims it, not a broken publish path, so a caller can hold what it published
// until one does. Publish returns it only for a 404 whose body names one of those reasons; any
// other 404, such as a route an older listener lacks, is a plain refusal.
var ErrNoHolder = errors.New("no live session holds the role")

// ErrHolderUnresponsive is a role publish the listener refused 404 `holder_lapsed` naming a holder
// whose `holder_state` is `unresponsive`: its last registration is past the listener's live window
// but still inside its gone horizon, so the session is not dead. It keeps its role claim and its
// issue claims, nothing is released for it and no replacement is started, and a box under load is
// the ordinary cause (dispatch://INFRA-392). The caller holds what it published and sends it
// again rather than acting on a death: the session answers for itself once its heartbeats land.
var ErrHolderUnresponsive = errors.New("the role's holder is unresponsive")

// ReasonHolderLapsed is the listener's 404 reason for a role whose holder is past its live window,
// and StateUnresponsive the `holder_state` it carries while that holder is inside the gone horizon
// (writeRoleHolderError, packages/envoy/cmd/listener/api.go). A 404 that names no `holder_state` is
// an older listener's, whose lapsed holder is no holder at all. StateLive is the `holder_state` of
// the 200 a live holder gets (listenerwire.RoleHolder), which RoleHolder also answers for a 200 of
// an older listener that names no state. ReasonHolderLapsed is the shared reason itself
// (roleholder.HolderLapsed), so the daemon's reading of the wire word and the listener's writing of
// it cannot drift; the states are declared here, with the rest of the listener's wire words this
// daemon reads, so the publisher, the outbox's controller notice and the controller's liveness
// probe read one copy of them.
const (
	ReasonHolderLapsed = roleholder.HolderLapsed
	StateLive          = "live"
	StateUnresponsive  = "unresponsive"
)

// The reasons of a role publish the listener answers 504 (ErrNotDelivered). ReasonReceiptTimeout
// says the last forward reached the NATS server and the holder's session sent no receipt for it,
// which a holder that stopped running while its registration lives gives; ReasonDeliveryFailed
// says the listener found no live holder to forward to, could not read the role or session in
// time, or could not show that a forward reached the server, which a hub that is down gives.
const (
	ReasonReceiptTimeout = "receipt_timeout"
	ReasonDeliveryFailed = "delivery_failed"
)

// ErrNotDelivered is a role publish the listener answered 504: it forwarded the message to the
// role's holder, or tried to, and the holder's session did not confirm it within the listener's
// delivery window (publishDeliveryWindow, packages/envoy/cmd/listener/confirmed.go). Reason is
// ReasonReceiptTimeout or ReasonDeliveryFailed; Holder is the session the listener last resolved,
// "" when it resolved none; EventID names the envelope it forwarded. Only a listener
// that confirms a role message before it answers gives it. An earlier listener answers 200 once
// the NATS server took the message and reports a forward that then fails as a role-lane exception
// (notifications.envoy.exceptions.notifications.role.*), so a caller that acts on this answer
// still has to hear those reports while such a listener runs. A 504 without one of the two
// reasons is a plain refusal, never ErrNotDelivered.
type ErrNotDelivered struct {
	Reason  string
	Holder  string
	EventID string
}

func (e ErrNotDelivered) Error() string {
	return fmt.Sprintf("the role's holder %q did not confirm event %s (%s)", e.Holder, e.EventID, e.Reason)
}

// ErrRefusedByHolder is a role publish the listener answered 403 with reason "capability": the
// role's holder, the session Holder names, does not advertise the delivery mode of the payload, or
// the mode cannot be read unambiguously, so the listener forwarded nothing. Sending it again
// changes nothing until another session holds the role. Only a listener that confirms a role
// message before it answers gives it; an earlier listener's role lane drops such a message after
// its 200 without a report.
type ErrRefusedByHolder struct {
	Holder string
}

func (e ErrRefusedByHolder) Error() string {
	return fmt.Sprintf("the role's holder %q does not advertise the delivery mode", e.Holder)
}

// ErrPublishDenied is a role publish the listener answered 403 because the NATS server refused the
// forward under the listener's own publish permissions, so the listener forwarded nothing: its body's
// error opens with publishDeniedPrefix (writeBusUnavailable, packages/envoy/cmd/listener/api.go).
// Message is that error, which names the subject the grant does not cover; it is bounded by
// refusalBodyLimit as the refusal is. Sending it again changes nothing until an operator changes the
// listener's grant. Any other 403 (one whose error does not open with the prefix, or whose body is
// not JSON, as a proxy in front of the listener could write) stays a plain refusal, retried.
type ErrPublishDenied struct {
	Message string
}

// publishDeniedPrefix mirrors the listener's publishDeniedPrefix (packages/envoy/cmd/listener/api.go),
// the opening of every answer it gives a publish its own NATS grant denies. Every listener since
// sjawhar/legion#2167, which added the prefix, writes it, so a daemon that takes this release before
// its listeners reads their denials too.
const publishDeniedPrefix = "envoy: the message bus denied the publish under this listener's own permissions"

func (e ErrPublishDenied) Error() string {
	return fmt.Sprintf("the listener's NATS grant denied the forward (%s)", e.Message)
}

// ErrMessageRefused is a publish the listener answered 400 or 413 with an error of its own
// ({"error": ...}, writeJSONError and writeNATSError, packages/envoy/cmd/listener/api.go): it
// refused the message itself before it stored anything, a field or a topic it does not take (400)
// or a message larger than NATS takes whole (413), and it answers the same message the same way
// however often it is sent. Status is the answer's status and Message its error, bounded by
// refusalBodyLimit as the refusal is. A 400 or 413 whose body is not such an error, as a proxy in
// front of the listener could write, stays a plain refusal, retried.
type ErrMessageRefused struct {
	Status  int
	Message string
}

func (e ErrMessageRefused) Error() string {
	return fmt.Sprintf("the listener refused the message itself (%d: %s)", e.Status, e.Message)
}

// RoleTopicPrefix is the Envoy subject a role token is reached on (ROLE_TOPIC_PREFIX,
// packages/contracts/src/subject.ts): a notice goes to its architect's, a review-stuck notice names
// its reviewer's, so the architect need not build it, and every controller notice goes to the
// project's controller's (claim.ControllerToken), once the registered controller session holds
// that role live (the daemon's outbox, controllerNotice, lists what it carries). The listener
// resolves a role at the publish itself: a publish without keep is stored for the role's live
// holder alone, on that session's own agent subject, so a notice reaches whichever session holds
// the role and never one that has stopped following a topic.
const RoleTopicPrefix = "notifications.role."

// StateTopic is the topic of the project's state events (legionStateSubject,
// packages/contracts/src/subject.ts). The daemon publishes there the events of each transaction it
// committed that queued state events, in sequence order, in one message or, past the message bound,
// in several (legionStateMessage, packages/contracts/src/legion-api.ts; the outbox's stateEvents
// executor splits them): each change of what Dispatch observes of an issue (its phase, tree, slot,
// waitingOn, stepRole or a role's claim; a move from one step of the deployment to another moves
// stepRole and no phase), each change of the admission block, and the boot event that opens
// each run. Dispatch reads it from a durable of its own and writes its observations from it. token
// is the project token panes are told as LEGION_PROJECT
// (packages/pi-legion/src/controller-session.ts), never the Dispatch project key, which each
// message carries itself.
func StateTopic(token string) string {
	return "notifications.legion." + token + ".state"
}

// Publisher delivers a notice to one listener topic. Publish asks the listener to keep nothing
// for a role no live session holds, and answers the session the listener stored the message for:
// the holder its 200 names (listenerwire.PublishResponse.Holder), "" where the answer names none -
// a topic that is no role's, or a listener that names no holder. PublishKept asks it to keep the
// message for the role's next holder and says whether it did.
type Publisher interface {
	Publish(ctx context.Context, topic, message string, payload any, dedupeKey string) (holder string, err error)
	PublishKept(ctx context.Context, topic, message string, payload any, dedupeKey string) (kept bool, err error)
}

// HTTPPublisher calls the Envoy listener's publish route.
type HTTPPublisher struct {
	baseURL string
	token   string
	client  *http.Client
}

// New creates a publisher for one Envoy listener. token is the listener's bearer
// (`envoy_token_file`), sent on every publish; "" sends none, for a listener that requires none.
func New(baseURL, token string) *HTTPPublisher {
	return &HTTPPublisher{baseURL: strings.TrimRight(baseURL, "/"), token: token, client: &http.Client{Timeout: requestTimeout}}
}

// NewWithTransport creates a publisher for one Envoy listener whose every request goes through
// transport, which presents the daemon's credential: its own broker token, `Authorization: DPoP`
// beside a proof of the request's URL (cipherclient.NewTokenTransport), where the daemon holds no
// Envoy bearer (config.Config.ListenerPresentsBrokerToken). The publisher sets no Authorization of
// its own. It follows no redirect: a 3xx is the listener's answer, read as every other answer that
// is not the route's is, so the token and a proof of it are sent to the listener's URL and to no
// URL a redirect names.
func NewWithTransport(baseURL string, transport http.RoundTripper) *HTTPPublisher {
	return &HTTPPublisher{baseURL: strings.TrimRight(baseURL, "/"), client: &http.Client{
		Timeout: requestTimeout, Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// Publish posts the listener envelope that preserves the outbox row's idempotent delivery key.
//
// It sends keep: false, so the listener keeps nothing for a role no live session holds, and its
// 404 for a role nobody holds is ErrNoHolder. PublishKept is the other choice: it asks the
// listener to keep the message for the role's next live holder. It answers the session the
// listener's 200 names as the holder it stored the message for (storedFor).
func (p *HTTPPublisher) Publish(ctx context.Context, topic, message string, payload any, dedupeKey string) (string, error) {
	answer, err := p.publish(ctx, topic, message, payload, dedupeKey, false)
	return answer.holder, err
}

// PublishKept posts the envelope as Publish does, but with keep: true: a role message that no
// live session holds the role for is kept on the role's kept lane for one hour and handed to the
// role's next live holder. The listener says a sender tells its answers apart by status alone
// (roleSend.kept, packages/envoy/cmd/listener/confirmed.go), and this reads them so:
//
//   - 200 is a live holder that took the message: not kept, and no error.
//   - 202 is a message the listener kept: kept, and no error, the listener being its keeper. The
//     listener of cybermonklabs/legion#4079 keeps it whether nobody claims the role (kept_reason
//     unclaimed) or its claim's holder is not live (holder_lapsed); a listener before #4079 keeps
//     it only for a role nobody claims, the kept lane sjawhar/legion#2588 shipped.
//   - 404 holder_lapsed is what a listener before #4079 answers a claim whose holder is not live
//     — the claim a released role leaves standing until the listener's reaper frees it — keeping
//     nothing, as it answers keep: false: ErrHolderUnresponsive for a holder_state of
//     unresponsive, and ErrNoHolder for any other state, gone among them.
//   - 404 unclaimed or holder_lapsed is also what a listener that keeps nothing for a publish
//     naming no source session answers a role no live session holds, since no notice of an expired
//     copy could reach the sender; this publisher names none, so against such a listener this is
//     the answer for every role with no live holder, read as above (ErrNoHolder or
//     ErrHolderUnresponsive), and the caller is the message's keeper.
//   - Every other answer is the error Publish makes of it.
//
// A repeat of the same dedupe key while its copy is still on the lane inside its hour is answered
// with that copy and stores nothing new. Once the listener has handed the copy to the role's
// holder, a repeat — a caller's retry after a 202 it never read — is forwarded again, so a kept
// publish reaches its holder at least once, and can reach it twice.
func (p *HTTPPublisher) PublishKept(ctx context.Context, topic, message string, payload any, dedupeKey string) (bool, error) {
	answer, err := p.publish(ctx, topic, message, payload, dedupeKey, true)
	return answer.kept, err
}

// published is what a publish the listener accepted says (HTTPPublisher.publish): whether the
// listener kept the message rather than delivering it, and the holder it stored a delivered one for.
type published struct {
	kept   bool
	holder string
}

// publish is the one body of Publish and PublishKept: it posts the envelope with keep as the
// request's keep field, and answers what the listener's acceptance said (published). Only a publish
// that asked to keep reads a 202 as kept; every other answer that is not a 200 is the refusal it
// maps to (publishRefusal). Each publish sends handoff: false (listenerwire.MessageBody.Handoff),
// so the listener never hands a notice to a stopped agent's daemon (optedOutOfHandoff,
// packages/envoy/cmd/listener): a handed-off notice would answer 200, and an owner-step that the
// owner's own turn never heard would then read as told (the outbox's ownerStepTold).
func (p *HTTPPublisher) publish(ctx context.Context, topic, message string, payload any, dedupeKey string, keep bool) (published, error) {
	// The listener carries a payload as a JSON document in a string
	// (listenerwire.MessageBody.Payload); an object there is refused as invalid JSON.
	encoded, err := json.Marshal(payload)
	if err != nil {
		return published{}, fmt.Errorf("encode notice payload for %s: %w", topic, err)
	}
	payloadText := string(encoded)
	body, err := json.Marshal(listenerwire.PublishRequest{
		MessageBody: listenerwire.MessageBody{Message: message, Payload: &payloadText, DedupeKey: dedupeKey, Handoff: new(false)},
		Topic:       topic,
		Keep:        &keep,
	})
	if err != nil {
		return published{}, fmt.Errorf("encode notice for %s: %w", topic, err)
	}
	route := p.baseURL + "/v1/messages/publish"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, route, bytes.NewReader(body))
	if err != nil {
		return published{}, fmt.Errorf("build notice publish request for %s: %w", topic, redact.RequestError(listenerServer, route, err))
	}
	request.Header.Set("Content-Type", "application/json")
	if p.token != "" {
		request.Header.Set("Authorization", "Bearer "+p.token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return published{}, fmt.Errorf("publish notice to %s: %w", topic, redact.RequestError(listenerServer, route, err))
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusOK {
		return published{holder: storedFor(response.Body)}, nil
	}
	if keep && response.StatusCode == http.StatusAccepted {
		return published{kept: true}, nil
	}
	answered, cut, readErr := redact.ReadBounded(response.Body, refusalBodyLimit)
	if readErr != nil {
		// Part of a refusal is no refusal: which one it was, a role nobody holds among them,
		// is unknown, so it is the failure a request that never got its answer is.
		return published{}, unreadAnswer("publish notice to "+topic, response.Status, readErr)
	}
	refusal := fmt.Errorf("publish notice to %s: listener returned %s: %s", topic, response.Status, excerpt(answered, cut))
	return published{}, publishRefusal(response.StatusCode, answered, refusal)
}

// storedFor is the session a publish's 200 names as the holder the listener stored the message
// for (listenerwire.PublishResponse.Holder, the listener's roleSend.delivered), read within
// answerBodyLimit. It is "" for an answer that names none - a topic that is no role's, and a
// listener that does not say - and for a body that cannot be read whole or does not decode: the
// 200 itself says the listener took the message, so only its recipient is unknown, and no caller
// sends a message again for that.
func storedFor(body io.Reader) string {
	read, cut, err := redact.ReadBounded(body, answerBodyLimit)
	if err != nil || cut {
		return ""
	}
	var answer listenerwire.PublishResponse
	if json.Unmarshal(read, &answer) != nil {
		return ""
	}
	return answer.Holder
}

// publishRefusal is the error a refused publish reads as: refusal, wrapping the error its body
// names where the body is the listener's own refusal for its status (listenerwire). A 404 is
// listenerwire.RoleRefusal (writeRoleHolderError, packages/envoy/cmd/listener): ErrNoHolder, or
// ErrHolderUnresponsive for a lapsed holder that is only unresponsive. A 504 is
// listenerwire.RoleSendFailure: ErrNotDelivered for either of its reasons. A 403 is
// listenerwire.CapabilityRefusal, ErrRefusedByHolder for reason capability, or else the
// listenerwire.APIError of a forward the listener's own NATS grant denied, ErrPublishDenied. A 400
// or a 413 is the listenerwire.APIError of a message the listener refused for itself,
// ErrMessageRefused, which no retry of the same message cures. A listener of an earlier release
// leaves some members out, which decodes as their zero values; a body that is not that JSON, as a
// proxy in front of the listener could write, and every other status, is the plain refusal.
func publishRefusal(status int, body []byte, refusal error) error {
	switch status {
	case http.StatusNotFound:
		var answer listenerwire.RoleRefusal
		if json.Unmarshal(body, &answer) != nil {
			return refusal
		}
		switch {
		case answer.Reason == ReasonHolderLapsed && answer.HolderState == StateUnresponsive:
			return fmt.Errorf("%w: %w", refusal, ErrHolderUnresponsive)
		case roleholder.IsNoHolderReason(string(answer.Reason)):
			return fmt.Errorf("%w: %w", refusal, ErrNoHolder)
		}
	case http.StatusGatewayTimeout:
		var answer listenerwire.RoleSendFailure
		if json.Unmarshal(body, &answer) == nil && (answer.Reason == ReasonReceiptTimeout || answer.Reason == ReasonDeliveryFailed) {
			return fmt.Errorf("%w: %w", refusal, ErrNotDelivered{Reason: answer.Reason, Holder: answer.Holder, EventID: answer.EventID})
		}
	case http.StatusForbidden:
		var capability listenerwire.CapabilityRefusal
		if json.Unmarshal(body, &capability) == nil && capability.Reason == "capability" {
			return fmt.Errorf("%w: %w", refusal, ErrRefusedByHolder{Holder: capability.Holder})
		}
		var denied listenerwire.APIError
		if json.Unmarshal(body, &denied) == nil && strings.HasPrefix(denied.Error, publishDeniedPrefix) {
			return fmt.Errorf("%w: %w", refusal, ErrPublishDenied{Message: denied.Error})
		}
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
		var refused listenerwire.APIError
		if json.Unmarshal(body, &refused) == nil && refused.Error != "" {
			return fmt.Errorf("%w: %w", refusal, ErrMessageRefused{Status: status, Message: refused.Error})
		}
	}
	return refusal
}

// SessionDeleted is what the listener did with a conditional clean stop: Deleted is false only
// for a registration the listener kept because the condition the stop carried refused it, and
// Reason is the listener's own words for why (listenerwire.DeleteSessionResponse,
// packages/envoy/cmd/listener/api.go). A listener of an earlier release, which judges no
// condition and answers 200 with no body, deleted the registration and says nothing, which reads
// as Deleted with an empty Reason.
type SessionDeleted struct {
	Deleted bool
	Reason  string
}

// SessionRegistration is what the listener's registry holds for one session id at the moment it
// was read (GET /v1/registry/<session_id>?view=registration, listenerwire.SessionRegistration).
// Registered is false for the 404 that route answers: a listener carrying that selector writes it
// only where the session bucket holds no record at all, and one predating it writes it for a
// record past the gone horizon as well, since the full answer it falls back to still judges the
// record's state. ClientInstanceID names the client process whose registration it is, empty for
// an entry a client predating that field wrote and for every answer a listener predating the
// field gives, and LastSeen is that registration's own write in unix milliseconds.
type SessionRegistration struct {
	Registered       bool
	ClientInstanceID string
	LastSeen         int64
}

// answerBodyLimit bounds the body of a listener's answer this client decodes (a 200):
// ReadSessionRegistration's entry, RoleHolder's live holder, and the session a publish's 200 says
// it stored the message for (storedFor). It is deliberately not
// refusalBodyLimit, which bounds an error body. A listener that predates the registration view
// selector ignores it and answers the whole session row — its topics, its roles, its
// capabilities — and a role lookup's 200 carries the holder's title, dir and capabilities; nothing
// bounds a long-lived session's topic count or capability list, so an answer cut off at 4 KiB would
// fail to decode, and the stop of exactly the busiest sessions would be reported as a read that
// failed and send no delete at all, and a forget the role lookup admits would be refused as a
// lookup the listener never answered. It is bounded at all because the read drains the body, so
// the connection is reused for the call that follows rather than dropped mid-answer, and an
// unbounded read of a body this daemon did not write is memory it cannot refuse. 1 MiB is far past
// the largest answer the listener writes and far short of a body that could cost the daemon
// anything.
const answerBodyLimit = 1 << 20

// ReadSessionRegistration reads what the listener's registry holds for session, the read the
// daemon's clean stop makes before it deletes anything: the delete it then sends names the
// client instance the entry carries, so it can only take that process's registration and never
// its successor's (DeleteSession).
//
// The read asks include=unresponsive and view=registration together: view=registration is what a
// listener carrying it answers from the session bucket alone, cheaply and whatever state the
// record is in, while include=unresponsive is what a listener predating the selector needs in
// order to answer a record past its live window at all — it ignores the unknown selector and
// answers the full row, which carries no client_instance_id, so against that listener the stop
// rests on the moment alone. Which probe judged the death decides whether that matters: the one
// the shim's closing stream starts reads the record moments after the death, while it is still
// live, while the resync tick's can be a probe interval later, past the live window, and it is
// for the second that include=unresponsive is sent at all.
//
// A 404 is no failure and no error: there is no registration for the stop to name, which is the
// outcome the stop wanted, and Registered is false. Every other status is an error naming what
// the listener said, as a refused delete is, and the caller then sends nothing (sessionStop.send
// in packages/daemon/internal/daemon/daemon.go says why).
func (p *HTTPPublisher) ReadSessionRegistration(ctx context.Context, session string) (SessionRegistration, error) {
	target := fmt.Sprintf("%s/v1/registry/%s?include=unresponsive&view=registration", p.baseURL, url.PathEscape(session))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return SessionRegistration{}, fmt.Errorf("build the registration read for %s: %w", session, redact.RequestError(listenerServer, target, err))
	}
	if p.token != "" {
		request.Header.Set("Authorization", "Bearer "+p.token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return SessionRegistration{}, fmt.Errorf("read the registration of session %s: %w", session, redact.RequestError(listenerServer, target, err))
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		// Read whole within answerBodyLimit and then unmarshalled, rather than decoded off the
		// stream: the read drains the body, so this connection is reused for the delete that
		// follows.
		body, err := io.ReadAll(io.LimitReader(response.Body, answerBodyLimit))
		if err != nil {
			return SessionRegistration{}, fmt.Errorf("read the registration of session %s: %w", session, err)
		}
		var entry listenerwire.SessionRegistration
		if err := json.Unmarshal(body, &entry); err != nil {
			return SessionRegistration{}, fmt.Errorf("read the registration of session %s: %w", session, err)
		}
		return SessionRegistration{Registered: true, ClientInstanceID: entry.ClientInstanceID, LastSeen: entry.LastSeen}, nil
	case http.StatusNotFound:
		return SessionRegistration{}, nil
	}
	body, cut, _ := redact.ReadBounded(response.Body, refusalBodyLimit)
	return SessionRegistration{}, fmt.Errorf("read the registration of session %s: listener returned %s: %s",
		session, response.Status, excerpt(body, cut))
}

// RoleHolder reads the session the listener names as role's holder, with that holder's state (GET
// /v1/roles/<role>, roleGetHandler and writeRoleHolderError in packages/envoy/cmd/listener): on the
// 200 the live holder, its state `live`; on the 404 of a lapsed holder, that holder and its
// `holder_state`, `unresponsive` or `gone`, since the claim stands until the role claim reaper
// takes it, or `lapsed` where an older listener names no state; on the 404 of a role no claim
// names, reason roleholder.Unclaimed, no holder at all. A 200 is read within answerBodyLimit, an
// error body within refusalBodyLimit. Every other answer is an error, which the caller reads as
// an answer it does not have: the daemon's forget of a session its claim does not hold refuses on
// one, and on every holder it names that is that session (supervise.Deps.RoleHolder). An answer
// the listener gives the same way however often it is asked — a body read whole that does not
// decode, a 404 naming no holder under any reason but unclaimed, its own 500
// (listenerwire.FaultStatus, a claim record it cannot decode on this route), and any status but
// 200, 404 and an outage — is a *RoleLookupRefused, a fault an operator fixes. A listener it
// cannot reach and an answer whose body could not be read to its end (unreadAnswer) are plain
// errors, and every listener outage status (listenerwire.Outage, which says where each comes
// from) is a *RoleLookupOutage, which carries the status: asking again can clear each of them, and
// a caller that waits on one bounds the wait itself. The listener answers from a direct get of
// its role-claim bucket, which a lagging copy of the bucket can answer for the milliseconds after
// a claim write: the race any read of the bucket has, and a forget made on such an answer is no
// worse than one made a moment earlier.
func (p *HTTPPublisher) RoleHolder(ctx context.Context, role string) (holder, state string, err error) {
	target := fmt.Sprintf("%s/v1/roles/%s", p.baseURL, url.PathEscape(role))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", "", fmt.Errorf("build the role lookup for %s: %w", role, redact.RequestError(listenerServer, target, err))
	}
	if p.token != "" {
		request.Header.Set("Authorization", "Bearer "+p.token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return "", "", fmt.Errorf("look up the holder of role %s: %w", role, redact.RequestError(listenerServer, target, err))
	}
	defer response.Body.Close()
	refused := func(reason string) error {
		return fmt.Errorf("look up the holder of role %s: %w", role, &RoleLookupRefused{Status: response.StatusCode, Reason: reason})
	}
	if response.StatusCode == http.StatusOK {
		body, cut, readErr := redact.ReadBounded(response.Body, answerBodyLimit)
		if readErr != nil {
			return "", "", unreadAnswer("look up the holder of role "+role, response.Status, readErr)
		}
		var answer listenerwire.RoleHolder
		if json.Unmarshal(body, &answer) != nil || answer.Holder == "" {
			return "", "", refused("the listener's answer names no holder: " + excerpt(body, cut))
		}
		return answer.Holder, cmp.Or(string(answer.HolderState), StateLive), nil
	}
	body, cut, readErr := redact.ReadBounded(response.Body, refusalBodyLimit)
	if response.StatusCode == http.StatusNotFound {
		if readErr != nil {
			return "", "", unreadAnswer("look up the holder of role "+role, response.Status, readErr)
		}
		var refusal listenerwire.RoleRefusal
		if json.Unmarshal(body, &refusal) != nil {
			return "", "", refused("the listener's 404 is unreadable: " + excerpt(body, cut))
		}
		switch {
		case refusal.Holder != "":
			return refusal.Holder, cmp.Or(string(refusal.HolderState), "lapsed"), nil
		case refusal.Reason == roleholder.Unclaimed:
			return "", "", nil
		}
		return "", "", refused(fmt.Sprintf("the listener's 404 names no holder and gives reason %q, not %q: %s", refusal.Reason, roleholder.Unclaimed, excerpt(body, cut)))
	}
	if listenerwire.Outage(response.StatusCode) {
		return "", "", fmt.Errorf("look up the holder of role %s: %w", role, &RoleLookupOutage{Status: response.StatusCode, Answer: response.Status + ": " + excerpt(body, cut)})
	}
	return "", "", refused(fmt.Sprintf("listener returned %s: %s", response.Status, excerpt(body, cut)))
}

// RoleLookupRefused is a role lookup the listener answered the same way however often it is
// asked (RoleHolder): a wrong bearer (401, 403), a claim record it cannot decode (500), a body read
// whole that does not decode, a 404 naming no holder under a reason it does not know, or any other
// status that is neither an answer it reads nor an outage. Status is the answer's HTTP status and
// Reason what was wrong with it. Asking again changes nothing until an operator fixes the listener
// or the daemon's bearer, so a caller that retries on a backoff logs it as the fault it is rather
// than as a wait.
type RoleLookupRefused struct {
	Status int
	Reason string
}

func (e *RoleLookupRefused) Error() string {
	return fmt.Sprintf("the Envoy listener refuses the role lookup (status %d): %s", e.Status, e.Reason)
}

// RoleLookupOutage is a role lookup the listener, or a server in front of it, answered with an
// outage status (listenerwire.Outage, which says where each comes from), which asking again a
// little later can clear (RoleHolder). Status is the answer's HTTP status, so a caller that waits
// out only some of those statuses can tell which one it got, and Answer is the answer's status
// line and an excerpt of its body, which the error names.
type RoleLookupOutage struct {
	Status int
	Answer string
}

func (e *RoleLookupOutage) Error() string { return "listener returned " + e.Answer }

// excerpt is body as an error names it, where cut says whether its read was cut
// (redact.ReadBounded): trimmed, and no longer than refusalBodyLimit. The body is the listener's,
// so it is cut only once the URL rule has read it: redact.Read drops the run a read that was cut
// stopped inside where it holds a "://", as a URL whose "@" was never read does, and redact.Bytes
// cuts what the rule leaves where that is longer than refusalBodyLimit, as only a 200's body read
// to answerBodyLimit can be.
func excerpt(body []byte, cut bool) string {
	text := redact.Read(string(body), cut)
	if len(text) > refusalBodyLimit {
		text, _ = redact.Bytes(text, refusalBodyLimit)
	}
	return strings.TrimSpace(text)
}

// unreadAnswer is a listener answer of status whose body could not be read to its end (err), for
// the call what names: a connection reset mid-body, or the caller's deadline between the headers
// and the body. What the listener said is unknown, so it is a plain error that asking again can
// clear, never a refusal or an outcome read from part of a body (RoleHolder, Publish,
// DeleteSession).
func unreadAnswer(what, status string, err error) error {
	return fmt.Errorf("%s: the listener answered %s, and its answer could not be read to its end: %w", what, status, err)
}

// DeleteConditions is what one clean stop of the session of a role whose process has ended — a
// death a probe judged, or a suspension's stop — holds under, and where this daemon's code argues
// the rule in full: its other comments point here.
//
// The delete must take the ended process's registration and never the registration a relaunch of
// the same claim writes under the same session id — the relaunch of a death in the same decision,
// or a later wake's resume of a suspended claim — so it carries both conditions at once. The
// listener keeps the entry when either refuses it (session.DeleteConditions.keeps,
// packages/envoy/internal/session/delete.go), so neither widens what the other admits; each is
// there to make the other's weakness bearable.
//
// NotRegisteredAfter is the moment the machine told the daemon the process had ended — its probe
// judged it gone, or the runtime's stop of a suspension returned — and rides as
// if_not_registered_after with nothing subtracted from it. Either comes after the process's last
// heartbeat, so on clocks that agree the listener stamped that heartbeat at or before this moment
// and the registration goes; a listener clock ahead of this daemon's by more than the time between
// that heartbeat and the moment keeps it. A moment dated earlier, to cover a clock, puts that
// heartbeat after it and refuses the stop that is owed, because UpdatedAt is the listener's own
// stamp at every write (packages/envoy/internal/session/registry.go) and tells an ended process's
// heartbeat from a successor's registration not at all.
//
// ClientInstanceID is the id the entry itself carried when the stop read it
// (ReadSessionRegistration), and names that one client process, which no comparison of moments
// can. It is what makes carrying the moment undated safe: where the read answered the ended
// process's own entry, a relaunch's registration is refused by its own identity, whatever the
// daemon's clock and the listener's say about the moment. Where the read was answered after the
// relaunch had registered, the id handed back is the successor's and only the moment keeps that
// registration — the listener judges both at the revision it deletes, under its own
// compare-and-swap (session.SessionRegistry.DeleteIf), so what is stored when the delete lands
// decides it, whatever this daemon knew when it sent it. Against a listener that answers no
// client_instance_id at all the id is empty and the moment judges alone, which is the whole of
// the condition until that listener is upgraded.
//
// An empty ClientInstanceID is left out of the request rather than sent empty: the listener
// compares no instance for an empty value as for an absent one (session.InstanceMatches), so the
// two are the same delete and the shorter query states only what the stop really holds.
type DeleteConditions struct {
	ClientInstanceID   string
	NotRegisteredAfter time.Time
}

// DeleteSession removes session's registration from the listener's registry (DELETE
// /v1/sessions/<session>), the clean stop the daemon sends for a Legion role whose agent process
// has ended, found dead or stopped by a suspension. The listener then reads the session `gone` at
// once rather than at the end of its live window, so its issue claims are free without the wait a
// stopped process would otherwise cost (dispatch://INFRA-392), and a message to it raises the wake
// rather than being stored for a session nothing reads. The role claim it held stays until the listener's role claim reaper
// finds the claim unanswered for the live window (store.Registry.ClaimRenewedWithin). A
// registry that holds no record for the session answers 404: it is already gone, which is the
// outcome asked for, so that is no failure.
//
// The two conditions it carries, and why neither alone would do, are on DeleteConditions.
func (p *HTTPPublisher) DeleteSession(ctx context.Context, session string, conditions DeleteConditions) (SessionDeleted, error) {
	target := fmt.Sprintf("%s/v1/sessions/%s?if_not_registered_after=%d",
		p.baseURL, url.PathEscape(session), conditions.NotRegisteredAfter.UnixMilli())
	if conditions.ClientInstanceID != "" {
		target += "&client_instance_id=" + url.QueryEscape(conditions.ClientInstanceID)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	if err != nil {
		return SessionDeleted{}, fmt.Errorf("build the session delete for %s: %w", session, redact.RequestError(listenerServer, target, err))
	}
	if p.token != "" {
		request.Header.Set("Authorization", "Bearer "+p.token)
	}
	response, err := p.client.Do(request)
	if err != nil {
		return SessionDeleted{}, fmt.Errorf("delete session %s: %w", session, redact.RequestError(listenerServer, target, err))
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
		// Only an answer that says whether it deleted is read as one: a 200 with no body at
		// all is the unconditional delete of a listener that judges no condition, which
		// removed the registration, and so is any other body this route never writes. A body
		// that could not be read to its end is neither: it may have said the listener kept the
		// registration, so what the stop did is unknown (unreadAnswer).
		body, readErr := io.ReadAll(io.LimitReader(response.Body, refusalBodyLimit))
		if readErr != nil {
			return SessionDeleted{}, unreadAnswer("delete session "+session, response.Status, readErr)
		}
		var kept listenerwire.DeleteSessionResponse
		if json.Unmarshal(body, &kept) == nil && kept.Deleted != nil {
			return SessionDeleted{Deleted: *kept.Deleted, Reason: kept.Reason}, nil
		}
		return SessionDeleted{Deleted: true}, nil
	case http.StatusNoContent, http.StatusNotFound:
		return SessionDeleted{Deleted: true}, nil
	}
	body, cut, _ := redact.ReadBounded(response.Body, refusalBodyLimit)
	return SessionDeleted{}, fmt.Errorf("delete session %s: listener returned %s: %s", session, response.Status, excerpt(body, cut))
}
