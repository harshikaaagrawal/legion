package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"maps"
	"mime"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/sjawhar/envoy/httpoutage"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/accesslog"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// One keyed path for every write (INFRA-258). A caller names the intent behind a write with an
// Idempotency-Key header, the same on every retry of that intent (the IETF Idempotency-Key
// draft; Google AIP-155): the dashboard mints one per press and the agents' client one per command,
// and both retry a failed fetch, a timeout, a 5xx, a 408, a 429 and a 409 KEY_IN_FLIGHT under it
// (retriesUnderKey in packages/contracts), none of which says whether the first attempt ran.
// keyedWrites, which register wraps around every route keyedMethod keys - every POST and PATCH,
// and every PUT and DELETE of a route the rules of /api/v2 bind (apiRoute.v2Bound) - makes that
// retry safe with one request_keys row per key (migration 0137):
//
//   - The row is inserted in flight, in a statement of its own, before the handler runs, and on a
//     context the client's cancellation does not reach. A repeat that finds it answers from it
//     instead: a different request under the key is 422 KEY_REUSED, naming the request that used
//     it; a first request still running (its lease, IdempotencyLease, renewed every
//     keyedLeaseRenewal while it runs) is 409 KEY_IN_FLIGHT with Retry-After: 1; a finished one is
//     answered with Idempotency-Replayed: ?1, and the handler does not run again. A route that
//     commits a recovery point answers what it made, read now (keyedReplays), except the status
//     change, which answers what its steps stored, each issue as its step's write answered it
//     (replayStatusChange); a route whose answer is one comment or issue message answers that
//     post, read now (keyedRereads); any other answers its stored status and body - unless that
//     answer is a success holding a comment or a message that is deleted now, or a document
//     version a delete renamed (answerEndedByDelete), whenever the delete began, and is then
//     never replayed: a delete is timed from before it waited for the lock a keyed write may
//     hold, so no time says which of the two read the post first. A repeat that arrives while its
//     first request still runs is never spooled (requestKeyInFlight): its body is read off the
//     connection and discarded, and the repeat is judged by its digest once that body has
//     arrived, by what the key holds then (answerDrainedRepeat). A refusal the layer answers
//     itself takes its route's shape (keyedRoute.refuse): the status change's carries changed,
//     the entries of the request's recovery point for a KEY_IN_FLIGHT - the holder's, answered
//     while it runs, and an abandoned run's for a freed key - and for an ANSWER_NOT_KEPT, and []
//     for every other (refuseStatusChangeKey).
//   - The handler finishes whatever its client does: it runs on the request's context with the
//     client's cancellation taken off, bounded by keyedHandlerLimit and counted in the server's
//     background wait, so a client that gives up and asks again waits on the first run rather than
//     starting over. The lease is renewed until that bound and no further, so a handler that runs
//     on past it holds its key a lease longer at most.
//   - The handler runs on a writer that keeps its answer (keyedAnswer). A 2xx or a 4xx is stored and
//     the row finished in one statement; a 5xx, a 401 (a session that lapsed mid-write), a 408, a 429
//     and a panic release the key, so the next attempt runs the handler again - unless the request
//     committed a write (below).
//   - Every transaction the handler commits marks the key committed in that same transaction, when
//     it wrote anything (markRequestKeyCommitted, through the pool's store.WithBeforeCommit). A row
//     whose holder never answered - its process died - can be taken over by a repeat past the
//     lease if it holds no mark or recovery point. A mark with no point is answered 409
//     KEY_COMMITTED, since the write landed and its answer was lost. Every write the holder
//     makes to the row is scoped to its own attempt number, so a holder that was only slow and lost
//     its key commits nothing more: its next commit is refused.
//   - A write that also delivers to sessions keeps its own recovery point (Brandur Leach,
//     "Implementing Stripe-like Idempotency Keys in Postgres"): it commits what it made into the
//     row in its own transaction (bindRequestKeyRecovery, or queueRequestKeyRecovery where that
//     transaction sends its writes as one batch), and a repeat that finds that point is
//     answered by its route's keyedReplay - whatever delivery is still owed put on its way, then
//     what it made read again - rather than from the stored bytes or KEY_COMMITTED, however its
//     first request ended: the single-session send, the broadcast, an issue message and a comment,
//     whose mentions deliver it. Their first answer shows deliveries the repeat must report as they
//     stand now. A delivery a dead process owed is made once whether anyone asks again or not: the
//     delivery sweep resumes it (resumeOwedDeliveries), and a repeat only sooner.
//   - An upload keeps its artifact id and version number in its recovery point. A repeat
//     returns the kept answer byte for byte, or reads that version if the answer is unavailable.
//   - A write made of steps that each commit in a transaction of their own, the status change
//     (status_change.go), keeps its progress as its recovery point instead: each step adds what it
//     made in its own transaction - the ids of its events and of the asks it withdrew to the head
//     on the key's row, and its entry, with its issue as the step answered it, and what a step of
//     an option changed, as a row of request_key_steps - and once the last step has run the write
//     marks the point finished, with the answer's issue. A repeat that finds the point finished, or
//     beside a stored success, is answered from it by the route's keyedReplay. A repeat that finds
//     no answer and no mark, its holder gone, takes the key over as a new attempt, whatever the
//     holder committed, and that attempt runs only the steps the point does not hold
//     (keyedRoute.resumes). A stored answer that is not a success is replayed as it was stored.
//     Every reader of a point reads it with the steps' entries and their moves (recoveryPointRead).
//   - Every answer to a keyed request the layer judged carries the key back in the Idempotency-Key
//     response header, a 5xx included: an earlier Dispatch ignores the header and answers without
//     it, so a check can tell a Dispatch that judges the key from one that does not. The agents'
//     client reads no /healthz, and every Dispatch that carries b1c42d1d7d runs this layer, so it
//     sends a failed write again under its key whatever the echo says. It reads the echo to settle
//     an answer (answerEvent, packages/envoy-client): a 2xx that names no key back, or another
//     request's, is no answer of Dispatch's and leaves the write unsettled; an echoed 401 may
//     follow a commit; and a non-2xx is final only where it echoes exactly its key - a replay, a
//     409 KEY_COMMITTED, a 422 KEY_REUSED, or a fresh 4xx the handler stored. So a change that
//     drops or moves the echo turns every stored write, and every such refusal, back into an
//     unsettled one.
//
// A write without the header runs as it always did, unkeyed, and is logged at DEBUG: a script, a
// test and the Legion daemon's outbox send writes that name no intent, and are expected to. A write
// with the header never runs unkeyed: a caller the layer cannot resolve is answered that refusal,
// and a body past its route's limit the route's 413, and neither runs the handler.

const (
	// keyedAnswerKept is the largest answer a key keeps. A larger one is still answered in full, but
	// stored as its status alone, and its replay says so (IdempotencyAnswerNotKept).
	keyedAnswerKept = 1 << 20
	// keyedBodyInMemory is how much of a keyed request's body is held in memory while its digest is
	// judged; the rest of an upload's body waits in a temporary file, as the multipart parser's own
	// spill does, so a keyed 25 MiB upload costs no more memory than an unkeyed one.
	keyedBodyInMemory = 1 << 20
	// keyedBodyMax is the largest body an upload route reads: an upload's file and a megabyte of
	// fields (uploadArtifactFor). The handoff write reads handoffRequestLimit, the inline and the
	// file round trips markdownRoundTripLimit and fileRoundTripLimit, and every other route a JSON
	// body of at most maxJSONRequestBytes (routeBody).
	keyedBodyMax = maxArtifactBlobSize + 1<<20
	// keyedBookkeeping bounds the layer's work around the handler - the claim before it, and each
	// statement recording its answer after it - which runs on past a client that went away, since
	// its retry needs the key claimed and the answer recorded.
	keyedBookkeeping = 10 * time.Second
	// keyedClaimTries bounds how often one request goes round the claim's insert, read and takeover
	// when another request moves the row between them; each pass is one such move.
	keyedClaimTries = 4
	// keyedHandlerLimit bounds a keyed handler's run once its client's cancellation no longer
	// does (keyedWrites): past it the run's context ends, its work rolls back, and the key is
	// released as for a 5xx. It is far past what any route takes - an architecture refresh's
	// imports each end at two minutes - and only stops a run that would otherwise hold its key,
	// its connections and the shutdown wait for ever. The bound runs on the server's clock
	// (server.clock): a test whose server runs on a fake ends the run by moving the fake to it.
	keyedHandlerLimit = 10 * time.Minute
	// keyedLeaseRenewal is how often a running keyed handler renews its key's lease, a third of
	// IdempotencyLease, so two renewals can fail in a row before a repeat presumes the run dead.
	keyedLeaseRenewal = 20 * time.Second
)

// requestKeyAgentToken is whom a key sent with the shared agent token belongs to: that token names
// no person.
const requestKeyAgentToken = "agent-token"

var requestKeyPattern = regexp.MustCompile(contracts.IdempotencyKeyPattern)

// maskedBoundary stands in a multipart body's digest for every occurrence of its boundary, which a
// client mints afresh for every attempt of one upload. NUL cannot appear in a boundary.
var maskedBoundary = []byte("\x00boundary\x00")

// errRequestKeyTakenOver is a holder's refusal to commit what it made once a repeat past the lease
// has taken its key over: the transaction rolls back, so the key's request is made once.
var errRequestKeyTakenOver = errorf(apicode.KeyInFlight,
	"another attempt under this %s took the request over; this attempt was not run: ask again under the same key",
	contracts.IdempotencyKeyHeader)

// keyedReplay answers a repeat of a keyed write whose first run committed recovery
// (bindRequestKeyRecovery): it puts on its way whatever the write still owes, then answers what the
// write made as it stands now, with the status the route's write answers - a stale success, in
// Google AIP-155's words, never a second write. The status change's replay answers what its steps
// stored instead, each issue as its step's write answered it (replayStatusChange). held is the
// key's row, including its recovery point and the metadata needed to replay a kept answer
// (replayKeptOrRecovered). stored is the first answer's body, or nil in five cases: when the first
// request never answered, when it answered a refusal, when it answered more than a key keeps
// (storedSuccess), when a delete ended the success it answered (answerEndedByDelete), and on a
// route that resumes (answerHeldKey).
type keyedReplay func(w http.ResponseWriter, r *http.Request, held heldRequestKey, stored []byte)

// keyedRoute is what the keyed layer knows of a keyed route. For a route that commits a recovery
// point, it holds the route's keyedReplay, and whether a repeat resumes the route's write
// (resumes), which a write made of steps that each commit does. A repeat of such a route whose
// holder is gone before the point's mark takes the key over as a new attempt, which runs the steps
// the point does not hold, and a stored refusal is replayed as it was stored
// (heldRequestKey.resumedState). It also holds how the route answers a refusal the layer decides
// itself (refuse), and how it answers a repeat whose kept answer is a post (reread). The zero value
// is a route that commits no recovery point, rereads no post, and answers those refusals as every
// route does.
type keyedRoute struct {
	replay  keyedReplay
	resumes bool
	// refuse answers err, a refusal the keyed layer decides itself, in the route's own shape, with
	// recovery the point the key held when the layer decided it. A KEY_IN_FLIGHT answered before
	// the repeat's body is judged (answerDrainedRepeat's Expect: 100-continue and drain-error
	// answers) names the running request's point whatever the repeat's body; elsewhere a point is
	// passed only once the digest matched. recovery is nil where the layer read none, where the
	// row is another request's (KEY_REUSED), and where it is past its window. A nil refuse answers
	// as every route does (refuseKeyed).
	refuse func(w http.ResponseWriter, r *http.Request, err error, recovery json.RawMessage)
	// reread is the route's row of keyedRereads, which keyedWrites sets; nil for a route that
	// rereads no post.
	reread keyedReread
}

// keyedReplays lists the /api/v1 routes whose write commits a recovery point: writes that also
// deliver to sessions, whose deliveries a repeat finishes; uploads, whose stored version a repeat
// can read; and the status change, whose steps a repeat finishes.
// Each key names a registered route (TestEveryKeyedRouteTableNamesARoute).
func (s *server) keyedReplays() map[string]keyedRoute {
	upload := replayKeptOrRecovered(s, s.replayUpload(func(_ context.Context, _ *http.Request, a model.Artifact, v model.Version) (any, error) {
		return uploadBodyV1(a, v), nil
	}))
	return map[string]keyedRoute{
		http.MethodPost + " /api/v1/agents/{session_id}/messages":  {replay: replayRecovered(s, s.replayAgentMessage)},
		http.MethodPost + " /api/v1/broadcasts":                    {replay: replayRecovered(s, s.replayBroadcast)},
		http.MethodPost + " /api/v1/issues/{key}/messages":         {replay: replayRecovered(s, s.replayIssueMessage)},
		http.MethodPost + " /api/v1/issues/{key}/comments":         {replay: replayRecovered(s, s.replayComment)},
		http.MethodPost + " /api/v1/artifacts/{id}/comments":       {replay: replayRecovered(s, s.replayComment)},
		http.MethodPost + " /api/v1/agents/{session_id}/artifacts": {replay: upload},
		issueUploadRoute: {replay: upload},
		http.MethodPost + " /api/v1/projects/{key}/artifacts": {replay: upload},
		statusChangeRoute: s.statusChangeKeyedRoute(),
	}
}

func (s *server) statusChangeKeyedRoute() keyedRoute {
	return keyedRoute{replay: replayRecovered(s, s.replayStatusChange), resumes: true, refuse: s.refuseStatusChangeKey}
}

// refuseKeyed answers err, a refusal the keyed layer decides itself, as route answers one
// (keyedRoute.refuse), with recovery the point the key held when the layer decided it. A route
// that sets no refuse answers it as every route does (writeAuthenticationError, which answers
// every error that is not an identity's as writeHandlerError does).
func (s *server) refuseKeyed(w http.ResponseWriter, r *http.Request, route keyedRoute, err error, recovery json.RawMessage) {
	if route.refuse != nil {
		route.refuse(w, r, err, recovery)
		return
	}
	s.writeAuthenticationError(w, r, err)
}

// keyedReread answers a repeat of a keyed write whose first answer the key kept and which is a
// post, a comment or a message: it reads that post again, id, the one the stored answer names,
// and answers it as it stands now in the first answer's shape and under its status (status),
// keeping the replayKeptMembers of stored, the first answer's body (writeRefreshed). A post
// deleted since its first answer is answered as every read of it gives it, with no body and
// with its mark, and never as the stored answer holds it.
type keyedReread func(s *server, w http.ResponseWriter, r *http.Request, id string, status int, stored []byte)

// keyedRereads is every /api/v1 keyed route whose kept answer is one comment or one issue message,
// the post the write acted on or made, by method and pattern, with the reread a repeat of its key
// is answered by (v1Route copies it onto the route's Reread; a /api/v2 row names its own): an
// edit, the resolve, reopen, accept and reject of a comment, and a mentioned or targeted
// session's reply. Such a post can be edited or deleted after the answer was kept, so the
// bytes the key holds are not what a read of the post gives any more. Other routes' kept answers
// can carry a post's text too - a related-item check's snippet, a write's advice, a document
// version an accept named - and are never replayed once the post is deleted or the version
// renamed (answerEndedByDelete). The creates are not here: each commits a recovery point and is
// answered from it (keyedReplays). An answer that is no post - a delivery attempt, which a
// delivery retry answers and a reply route answers for an error report - names its post by
// comment_id or message_id and holds no body, and is replayed as it was kept (keyedAnswerPost),
// its post deleted or not. So is the accept of a delivery, which holds the body of a direct
// message: only a message on an issue is edited or deleted (lockedMessageForCorrection), so that
// body is the one the message holds. Each key names a registered route
// (TestEveryKeyedRouteTableNamesARoute).
var keyedRereads = map[string]keyedReread{
	http.MethodPatch + " /api/v1/comments/{id}":        (*server).rereadComment,
	http.MethodPost + " /api/v1/comments/{id}/resolve": (*server).rereadComment,
	http.MethodPost + " /api/v1/comments/{id}/reopen":  (*server).rereadComment,
	http.MethodPost + " /api/v1/comments/{id}/accept":  (*server).rereadComment,
	http.MethodPost + " /api/v1/comments/{id}/reject":  (*server).rereadComment,
	http.MethodPost + " /api/v1/comments/{id}/reply":   (*server).rereadCommentReply,
	http.MethodPatch + " /api/v1/messages/{id}":        (*server).rereadMessage,
	http.MethodPost + " /api/v1/messages/{id}/reply":   (*server).rereadMessageReply,
}

// keyedAnswerPost is the id of the post a kept success answer is, and "" for any other answer:
// none kept, or a delivery attempt, which names its post by comment_id or message_id and holds no
// body. A post's answer carries both its id and its body, the empty body of a deleted post
// included.
func keyedAnswerPost(stored []byte) string {
	var post struct {
		ID   string          `json:"id"`
		Body json.RawMessage `json:"body"`
	}
	if len(stored) == 0 || json.Unmarshal(stored, &post) != nil || post.Body == nil {
		return ""
	}
	return post.ID
}

// replayKeptMembers are the members of a write's first answer a replay keeps beside the resource
// as it stands now: what the write's answer carried that a read of the resource does not - a
// write's advice, a reply's ask_waiting_on, whether an accept's text was already gone from the
// live document (lost), and whether a reply route posted nothing (duplicate). A recovery replay
// keeps none of them from an answer a delete ended (answerHeldKey); a reread keeps them
// from any, as none of a reread route's holds the text of a post.
var replayKeptMembers = []string{"advice", "ask_waiting_on", "lost", "duplicate"}

// writeRefreshed answers a keyed replay with fresh, the resource as it stands now, in the first
// answer's shape: the replayKeptMembers stored holds and fresh does not kept, and nothing else of
// stored, so a member the fresh read leaves out is never answered stale. With no stored answer it
// answers fresh alone. Its status is the write's own, status.
func (s *server) writeRefreshed(w http.ResponseWriter, r *http.Request, status int, stored []byte, fresh any) {
	encoded, err := json.Marshal(fresh)
	if err != nil {
		s.writeHandlerError(w, r, fmt.Errorf("encode a replayed resource: %w", err))
		return
	}
	var current map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &current); err != nil {
		s.writeHandlerError(w, r, fmt.Errorf("read a replayed resource: %w", err))
		return
	}
	var answer map[string]json.RawMessage
	if len(stored) > 0 && json.Unmarshal(stored, &answer) == nil {
		for _, name := range replayKeptMembers {
			if value, kept := answer[name]; kept {
				if _, fresher := current[name]; !fresher {
					current[name] = value
				}
			}
		}
	}
	WriteJSON(w, status, current)
}

// keyedMethod reports whether register keys route: every write method of a route the rules of
// /api/v2 bind (dispatch://INFRA-4071/spec R8), a POST, a PATCH, a PUT and a DELETE, and a POST or a
// PATCH of every other route. On /api/v1 a PUT and a DELETE are idempotent already and stay unkeyed,
// so no /api/v1 answer changes (R3); so do a test hook's and a row of the INFRA-979 tree's at either
// version, which no rule of /api/v2 binds (apiRoute.v2Bound). A GET writes nothing.
//
// The idempotency fingerprint holds the route's whole pattern (writeRequestFields), so one key sent
// to a /api/v1 route and then to its /api/v2 route is two requests under one key, 422 KEY_REUSED.
func keyedMethod(route apiRoute) bool {
	if route.NoRequestKey {
		return false
	}
	switch route.Method {
	case http.MethodPost, http.MethodPatch:
		return true
	case http.MethodPut, http.MethodDelete:
		return route.v2Bound()
	}
	return false
}

// answerHoldsSecret is every route whose answer carries a credential, by method and pattern. A key
// never keeps such an answer: request_keys would hold the plaintext for a day where the route's own
// table holds only its hash. The request is released as a 5xx's is, so a write it committed answers
// a repeat with 409 KEY_COMMITTED - made, and not shown again - and one it did not runs again.
var answerHoldsSecret = map[string]bool{
	http.MethodPost + " /api/v1/me/agent-tokens": true,
}

// requestKeyClaim is a keyed request's hold on its key: whose key, which key, and the attempt that
// holds it now.
type requestKeyClaim struct {
	login   string
	key     string
	attempt int
}

// requestKeyClaimKey carries a request's requestKeyClaim to its handler, for
// bindRequestKeyRecovery.
type requestKeyClaimKey struct{}

// resolvedCallerKey carries a caller already decided to the layers behind it, so optionalActor
// neither verifies one bearer twice in a request nor presents one DPoP proof twice: keyedWrites
// resolves before its handler, and decideBrokerToken decides a DPoP presentation before any of
// them (broker_token.go).
type resolvedCallerKey struct{}

// resolvedCaller is that decision. err is the refusal where the credential did not resolve,
// which only a decision made before the request's own layers carries: a caller refused once is
// told why rather than told its spent proof did not verify.
type resolvedCaller struct {
	actor model.Actor
	human bool
	err   error
}

// resolvedCredential is the credential of the caller ctx carries (resolvedCallerKey) where that
// caller resolved, and nil otherwise: for a context that carries no caller, for a caller whose
// credential did not resolve (resolvedCaller.err), and for a caller with no credential. It is the
// one read of the caller the limited-token gate's three checks share (refuseLimitedToken):
// readOnlyCredential, approveOnlyRequest and resultsOnlyRequest.
func resolvedCredential(ctx context.Context) *model.Credential {
	caller, _ := ctx.Value(resolvedCallerKey{}).(resolvedCaller)
	if caller.err != nil {
		return nil
	}
	return caller.actor.Credential
}

// readOnlyCredential is the credential of the caller ctx carries where that caller resolved and
// its credential is read-only (model.Credential.ReadOnly), and nil otherwise (resolvedCredential).
// The read-only gate (refuseLimitedToken) and a results read (newComparisonReader) both read the
// caller by it: the one the gate found decided or resolved itself.
func readOnlyCredential(ctx context.Context) *model.Credential {
	if credential := resolvedCredential(ctx); credential != nil && credential.ReadOnly {
		return credential
	}
	return nil
}

// keyedWrites wraps the write using the mounted route's fingerprint, body limit, replay and
// reread rules. The issue PATCH chooses status-change recovery only for the decoded status-change
// form, so the ordinary PATCH still replays its saved answer.
//
// A keyed request's handler finishes on the server whatever its client does: it runs on its
// request's context with the client's cancellation taken off (context.WithoutCancel), bounded by
// keyedHandlerLimit instead, and counted in the server's background wait, so a shutdown lets it
// finish as it lets a delivery finish. A client that gives up - the page's attempt cut off by its
// own silence bound, a closed tab, a proxy's timeout - asks again under its key and is answered
// 409 KEY_IN_FLIGHT for as long as the first run lives, then that run's stored answer. While the
// handler runs its key's lease is renewed every keyedLeaseRenewal, so only a run whose process
// died is taken over, once its lease lapses. A handler cut off with its client would roll its
// transactions back and leave the next attempt to start again from nothing, so a write that takes
// the server longer than the client waits could never land.
func (s *server) keyedWrites(mounted apiRoute, handler http.HandlerFunc) http.HandlerFunc {
	method, pattern := mounted.Method, mounted.Pattern
	wildcards := patternWildcards(pattern)
	keepsAnswer := !mounted.AnswerHoldsSecret
	bodyLimit, tooLarge := mounted.BodyLimit.Bytes, mounted.BodyLimit.TooLarge
	run := handler
	if s.deps.TestHooksEnabled {
		run = s.slowedByTestHook(handler)
	}
	base := keyedRoute{replay: mounted.Replay, reread: mounted.Reread, resumes: mounted.Resumes, refuse: mounted.RefuseKey}
	return func(w http.ResponseWriter, r *http.Request) {
		route := base
		if mounted.KeyedFor != nil {
			if selected, ok := mounted.KeyedFor(r); ok {
				route = selected
			}
		}
		if refused, ok := r.Context().Value(goingRunRefusedKey{}).(goingRunRefused); ok {
			// A request whose run withinGoingRun refused, left to its key: answered from the key
			// or refused, and never run.
			s.answerRefusedRun(w, r, mounted, wildcards, refused.login, refused.key, route)
			return
		}
		key, present, err := requestKeyHeader(r)
		if !present {
			slog.Debug("dispatch: a write without an Idempotency-Key runs unkeyed", "method", method, "route", pattern)
			handler(w, r)
			return
		}
		if err != nil {
			s.refuseKeyed(w, r, route, err, nil)
			return
		}
		actor, human, err := s.optionalActor(r)
		if err != nil {
			s.refuseKeyed(w, r, route, err, nil)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), resolvedCallerKey{}, resolvedCaller{actor: actor, human: human}))
		if r.ContentLength > bodyLimit {
			s.refuseKeyed(w, r, route, tooLarge, nil)
			return
		}
		login := requestKeyLogin(actor, human)
		// A repeat whose first request still runs is not spooled: a slow upload's repeats would
		// each be written to disk again only to be told to wait. Its body is read off the
		// connection and discarded, and the repeat is judged once it has arrived.
		inFlight, err := s.requestKeyInFlight(r.Context(), login, key)
		if err != nil {
			w.Header().Set(contracts.IdempotencyKeyHeader, key)
			s.refuseKeyed(w, r, route, err, nil)
			return
		}
		if inFlight {
			if s.repeatFoundInFlight != nil {
				s.repeatFoundInFlight()
			}
			s.answerDrainedRepeat(w, r, mounted, wildcards, login, key, route)
			return
		}
		digest := sha256.New()
		writeRequestFields(digest, r, method, pattern, wildcards)
		body, err := readKeyedBody(r.Body, digest, r.Header.Get("Content-Type"), bodyLimit)
		defer body.close()
		var spill *keyedSpillError
		switch {
		case errors.As(err, &spill):
			// Dispatch's own failure, not the request's: answered as a 5xx under the key, which
			// nothing has claimed, so the client asks again under it.
			w.Header().Set(contracts.IdempotencyKeyHeader, key)
			s.refuseKeyed(w, r, route, err, nil)
			return
		case err != nil:
			s.refuseKeyed(w, r, route, errorf(apicode.RequestBodyUnreadable, "could not read the request body: %v", err), nil)
			return
		}
		replayable, err := body.reader()
		if err != nil {
			w.Header().Set(contracts.IdempotencyKeyHeader, key)
			s.refuseKeyed(w, r, route, fmt.Errorf("reread a keyed request's body: %w", err), nil)
			return
		}
		if body.size > bodyLimit {
			// A body that declared no length and ran past the limit as it was spooled: refused as
			// the declared one is, and no handler runs without the key.
			s.refuseKeyed(w, r, route, tooLarge, nil)
			return
		}
		r.Body = io.NopCloser(replayable)

		// Every answer from here on - run, replayed or refused, stored or not, a 5xx included - names
		// the key back, so a check can tell a Dispatch that judged its key from one that ignored the
		// header.
		w.Header().Set(contracts.IdempotencyKeyHeader, key)
		claim, answered := s.claimRequestKey(w, r, login, key, hex.EncodeToString(digest.Sum(nil)), route)
		if answered {
			return
		}
		s.detached.start()
		defer s.detached.done()
		detached, stop := s.clock().WithTimeout(context.WithoutCancel(r.Context()), s.keyedRunLimit())
		defer stop()
		stopRenewing := s.renewRequestKeyLease(detached, claim)
		answer := &keyedAnswer{w: w}
		// running bounds the commit step to the handler: a delivery the handler detached (a
		// broadcast's recipients) commits after the answer, and is not the request's write.
		var running atomic.Bool
		running.Store(true)
		settled := false
		defer func() {
			stopRenewing()
			running.Store(false)
			// A handler that panicked answered nothing worth keeping: the key is released, so the
			// next attempt runs again unless the request had committed a write. The panic itself
			// carries on to net/http with its own stack.
			if !settled {
				s.releaseRequestKey(detached, claim)
			}
		}()
		runs := context.WithValue(detached, requestKeyClaimKey{}, claim)
		runs = store.WithBeforeCommit(runs, markRequestKeyCommitted(claim, &running))
		run(answer, r.WithContext(runs))
		// The lease stops moving before the answer is kept, so a renewal never lands on a row the
		// answer released and holds a repeat at KEY_IN_FLIGHT for a lease it no longer has.
		stopRenewing()
		running.Store(false)
		s.settleRequestKey(detached, r, claim, answer, keepsAnswer)
		settled = true
		answer.deliver()
	}
}

// routeBody is the largest body a route reads and the 413 it answers one past that with: an
// upload's file and a megabyte of fields (uploadArtifactFor) for an upload route, a handoff
// write's own limit (handoffRequestLimit) for that one, each round trip's (markdownRoundTripLimit,
// fileRoundTripLimit) for those two, and a JSON body (decodeJSON) for every other. The
// limit is the most the keyed layer spools before its handler runs - a body past it is
// refused whatever its key, so the layer answers the 413 itself rather than spool it - and
// the most an early answer discards before it is written (drainBeforeAnswer). One answer serves
// all three layers and the handler, so none of them can disagree with another.
func routeBody(method, pattern string) (limit int64, tooLarge *apiError) {
	switch route := method + " " + pattern; {
	case keyedUploads[route]:
		return keyedBodyMax, errUploadTooLarge
	case route == handoffWriteRoute:
		return handoffRequestLimit, errHandoffTooLarge
	case route == markdownRoundTripRoute:
		return markdownRoundTripLimit, errMarkdownRoundTripTooLarge
	case route == fileRoundTripRoute:
		return fileRoundTripLimit, errFileRoundTripTooLarge
	default:
		return maxJSONRequestBytes, errJSONTooLarge
	}
}

// keyedUploads is every keyed route whose body may hold a file (uploadArtifactFor).
var keyedUploads = map[string]bool{
	issueUploadRoute: true,
	http.MethodPost + " /api/v1/projects/{key}/artifacts":      true,
	http.MethodPost + " /api/v1/agents/{session_id}/artifacts": true,
}

// keyLease is how long a keyed request holds its key without a renewal before a repeat presumes
// its process died (IdempotencyLease; requestKeyLease in a test).
func (s *server) keyLease() time.Duration {
	if s.requestKeyLease > 0 {
		return s.requestKeyLease
	}
	return contracts.IdempotencyLease
}

// keyedRunLimit is how long a keyed handler runs once its client's cancellation no longer bounds
// it (keyedHandlerLimit; requestKeyRunLimit in a test), on the server's clock (server.clock).
func (s *server) keyedRunLimit() time.Duration {
	if s.requestKeyRunLimit > 0 {
		return s.requestKeyRunLimit
	}
	return keyedHandlerLimit
}

// renewRequestKeyLease renews claim's lease every keyedLeaseRenewal until the returned stop is
// called or run - the handler's own context, which keyedRunLimit bounds - ends, and stops by
// itself once a renewal finds the key no longer its own. A handler that runs on past its limit,
// ignoring its context, so holds its key for a lease past the limit and no longer: a repeat then
// takes the key over, or is answered KEY_COMMITTED for a write the run made. stop waits for a
// renewal under way and may be called more than once. Each renewal is its own statement on a
// connection of its own, beside whatever transaction the handler holds.
func (s *server) renewRequestKeyLease(run context.Context, claim requestKeyClaim) (stop func()) {
	every := keyedLeaseRenewal
	if s.requestKeyRenewal > 0 {
		every = s.requestKeyRenewal
	}
	stopped, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		ticker := clock.NewTicker(s.clock(), every, false)
		defer ticker.Stop()
		for {
			select {
			case <-stopped:
				return
			case <-run.Done():
				return
			case <-ticker.C():
				ticker.Took()
				if !s.renewRequestKey(claim) {
					return
				}
				ticker.Next()
			}
		}
	}()
	return sync.OnceFunc(func() {
		close(stopped)
		<-finished
	})
}

// renewRequestKey moves claim's lease to now and reports whether the key is still claim's: a row
// another attempt took over, or one already answered or released, is left as it is. A renewal that
// fails is logged and tried again at the next tick: the lease lapses only once renewals have
// failed for all of it.
func (s *server) renewRequestKey(claim requestKeyClaim) bool {
	ctx, cancel := context.WithTimeout(store.WithTransactionTracking(context.Background()), keyedBookkeeping)
	defer cancel()
	tag, err := s.deps.Store.Pool.Exec(ctx, `
		update request_keys set leased_at = now()
		where login = $1 and idempotency_key = $2 and attempt = $3 and status is null and leased_at is not null
	`, claim.login, claim.key, claim.attempt)
	if err != nil {
		slog.Warn("dispatch: renew a keyed request's lease", "error", err)
		return true
	}
	return tag.RowsAffected() == 1
}

// requestKeyHeader reads a request's Idempotency-Key, bare or as a structured-field string (in
// double quotes). present is false when the request names none; a header sent twice, or one that
// is not 1 to IdempotencyKeyMax letters, digits, '.', '_', ':' or '-', is
// 400 IdempotencyKeyInvalid.
func requestKeyHeader(r *http.Request) (key string, present bool, err error) {
	values := r.Header.Values(contracts.IdempotencyKeyHeader)
	if len(values) == 0 {
		return "", false, nil
	}
	invalid := errorf(apicode.KeyInvalid,
		"%s must be sent once, as 1 to %d letters, digits, '.', '_', ':' or '-', bare or in double quotes",
		contracts.IdempotencyKeyHeader, contracts.IdempotencyKeyMax)
	if len(values) != 1 {
		return "", true, invalid
	}
	key = strings.TrimSpace(values[0])
	if len(key) >= 2 && key[0] == '"' && key[len(key)-1] == '"' {
		key = key[1 : len(key)-1]
	}
	if !requestKeyPattern.MatchString(key) {
		return "", true, invalid
	}
	return key, true, nil
}

// serviceLoginPrefix starts the login of a caller that is a service and names no person: a service
// token's keys (requestKeyLogin) and a broker token's writer on the access-log line
// (brokerTokenActor), so one field never reads a fleet's name or an account as a person's login.
const serviceLoginPrefix = "service:"

// requestKeyLogin is whom a caller's keys belong to: a person's canonical login, whether they write
// from the dashboard or through an agent's personal token, a CI job's run for its results token,
// a service token's subject, or the shared agent token, which names nobody. A results token names
// its result entry's person, who sent nothing (R12), so its keys are its run's,
// `ci-run:<repository>#<check run>`: the repository and the check run of the job, which no other
// job of any run shares, and two jobs of one entry never replay each other's writes.
func requestKeyLogin(actor model.Actor, human bool) string {
	switch {
	case human:
		return model.CanonicalLogin(actor.ID)
	case actor.Credential != nil && actor.Credential.ResultsOnly && actor.Credential.CI != nil:
		return "ci-run:" + actor.Credential.CI.Repository + "#" + strconv.FormatInt(actor.Credential.CI.CheckRun, 10)
	case actor.Owner != nil:
		return model.CanonicalLogin(*actor.Owner)
	case actor.Service != nil:
		return serviceLoginPrefix + *actor.Service
	default:
		return requestKeyAgentToken
	}
}

// patternWildcards names a route pattern's wildcards in order, the path values a request's digest
// covers.
func patternWildcards(pattern string) []string {
	var names []string
	for segment := range strings.SplitSeq(pattern, "/") {
		if len(segment) < 3 || segment[0] != '{' || segment[len(segment)-1] != '}' {
			continue
		}
		if name := strings.TrimSuffix(segment[1:len(segment)-1], "..."); name != "$" {
			names = append(names, name)
		}
	}
	return names
}

// writeRequestFields writes to digest everything a keyed request is judged by but its body: the
// run of the command bar it is made for, where it names one, the method, the route pattern, its
// path values, the query, and the media type with its parameters, less a multipart boundary. Each
// is length-prefixed, so no two requests' fields run together into one digest.
func writeRequestFields(digest hash.Hash, r *http.Request, method, pattern string, wildcards []string) {
	field := func(value string) {
		var length [binary.MaxVarintLen64]byte
		digest.Write(length[:binary.PutUvarint(length[:], uint64(len(value)))])
		io.WriteString(digest, value)
	}
	// The run (contracts.GoingRunHeader), so a repeat under the key that names another run, or
	// none, is the key reused (spec R4), spelled as withinGoingRun admits it (goingRunNamed) where
	// it names one, and as sent, its values joined, where it names none withinGoingRun admits. It
	// comes first, and only where the request names a run: a request that names none is judged by
	// exactly the fields it always was, so a key a build before this one claimed still answers its
	// repeat; and a request naming a run cannot run into one naming none, since that would take a
	// method equal to a route pattern.
	if runs := r.Header.Values(contracts.GoingRunHeader); len(runs) > 0 {
		run, ok := goingRunNamed(runs)
		if !ok {
			run = strings.Join(runs, ", ")
		}
		field(run)
	}
	field(method)
	field(pattern)
	for _, name := range wildcards {
		field(r.PathValue(name))
	}
	field(r.URL.Query().Encode())
	contentType := strings.TrimSpace(r.Header.Get("Content-Type"))
	if mediaType, parameters, err := mime.ParseMediaType(contentType); err == nil {
		delete(parameters, "boundary")
		contentType = mime.FormatMediaType(mediaType, parameters)
	}
	field(contentType)
}

// keyedBody is a keyed request's body, read whole before its handler runs so its digest can be
// judged: its first keyedBodyInMemory bytes in memory, and the rest, if any, in a temporary file.
type keyedBody struct {
	head  []byte
	spill *os.File
	size  int64
}

// keyedSpillError is a keyed body's spill to its temporary file failing: Dispatch's own fault (a
// full disk, a temporary directory it cannot write), answered as a 5xx, where a body the client
// did not finish sending is the request's and answered 400.
type keyedSpillError struct{ err error }

func (e *keyedSpillError) Error() string {
	return "spool a keyed request's body to a temporary file: " + e.err.Error()
}

func (e *keyedSpillError) Unwrap() error { return e.err }

// spillWriter is a keyed body's temporary file, whose write failures are keyedSpillErrors.
type spillWriter struct{ file *os.File }

func (w spillWriter) Write(p []byte) (int, error) {
	n, err := w.file.Write(p)
	if err != nil {
		return n, &keyedSpillError{err: err}
	}
	return n, nil
}

// readKeyedBody reads body into a keyedBody, at most one byte past limit, the route's own
// (routeBody), writing it to digest as it goes (bodyDigest). A body that fits in
// keyedBodyInMemory never touches the disk: a route whose limit is no more than that holds even its
// one byte past the limit in memory.
func readKeyedBody(body io.Reader, digest io.Writer, contentType string, limit int64) (*keyedBody, error) {
	read := &keyedBody{}
	target, flush := bodyDigest(digest, contentType)
	source := io.TeeReader(io.LimitReader(body, limit+1), target)
	inMemory := int64(keyedBodyInMemory)
	if limit <= inMemory {
		inMemory = limit + 1
	}
	var head bytes.Buffer
	n, err := io.CopyN(&head, source, inMemory)
	read.head, read.size = head.Bytes(), n
	switch {
	case err != nil && !errors.Is(err, io.EOF):
		return read, err
	case err == nil && n <= limit:
		// The head is full and the limit not reached: the rest waits in a temporary file.
		spill, err := os.CreateTemp("", "dispatch-keyed-body-*")
		if err != nil {
			return read, &keyedSpillError{err: err}
		}
		read.spill = spill
		rest, err := io.Copy(spillWriter{file: spill}, source)
		read.size += rest
		if err != nil {
			return read, err
		}
	}
	flush()
	return read, nil
}

// digestKeyedBody reads body to its end, at most one byte past limit, writing it to digest as
// readKeyedBody does and keeping none of it, and answers how much it read: a repeat judged by its
// digest alone (answerDrainedRepeat).
func digestKeyedBody(body io.Reader, digest io.Writer, contentType string, limit int64) (int64, error) {
	target, flush := bodyDigest(digest, contentType)
	n, err := io.Copy(io.Discard, io.TeeReader(io.LimitReader(body, limit+1), target))
	if err != nil {
		return n, err
	}
	flush()
	return n, nil
}

// bodyDigest is what a keyed body is written to for its digest: digest itself, or for a multipart
// contentType a boundaryMask over it, whose flush writes the tail it holds back once the body has
// ended.
func bodyDigest(digest io.Writer, contentType string) (target io.Writer, flush func()) {
	if mediaType, parameters, err := mime.ParseMediaType(contentType); err == nil &&
		strings.HasPrefix(mediaType, "multipart/") && parameters["boundary"] != "" {
		mask := &boundaryMask{w: digest, boundary: []byte(parameters["boundary"])}
		return mask, mask.flush
	}
	return digest, func() {}
}

// reader is the body again, from its first byte.
func (b *keyedBody) reader() (io.Reader, error) {
	if b.spill == nil {
		return bytes.NewReader(b.head), nil
	}
	if _, err := b.spill.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	return io.MultiReader(bytes.NewReader(b.head), b.spill), nil
}

// close removes the body's temporary file, if it has one.
func (b *keyedBody) close() {
	if b == nil || b.spill == nil {
		return
	}
	name := b.spill.Name()
	_ = b.spill.Close()
	_ = os.Remove(name)
}

// boundaryMask writes what it is given to w with every occurrence of boundary replaced by
// maskedBoundary, holding back the tail that could still begin one until the next write or flush.
type boundaryMask struct {
	w        io.Writer
	boundary []byte
	pending  []byte
}

func (m *boundaryMask) Write(p []byte) (int, error) {
	m.pending = append(m.pending, p...)
	for {
		at := bytes.Index(m.pending, m.boundary)
		if at < 0 {
			break
		}
		m.w.Write(m.pending[:at])
		m.w.Write(maskedBoundary)
		m.pending = m.pending[at+len(m.boundary):]
	}
	if keep := len(m.boundary) - 1; len(m.pending) > keep {
		m.w.Write(m.pending[:len(m.pending)-keep])
		m.pending = append(m.pending[:0], m.pending[len(m.pending)-keep:]...)
	}
	return len(p), nil
}

func (m *boundaryMask) flush() {
	m.w.Write(m.pending)
	m.pending = nil
}

type filePickerUpload struct {
	artifactID string
	version    int
}

// storedFilePickerUpload marks a kept file-picker upload and holds its committed ID and version.
// The private prefix makes it an invalid HTTP header name and lets older readers strip it.
// The suffix is not a successor path value.
const storedFilePickerUpload = storedSuccessorValue + "file-picker upload"

func takeFilePickerUpload(headers http.Header) filePickerUpload {
	values, ok := headers[storedFilePickerUpload]
	if !ok {
		return filePickerUpload{}
	}
	delete(headers, storedFilePickerUpload)
	if len(values) != 2 || values[0] == "" {
		return filePickerUpload{}
	}
	version, err := strconv.Atoi(values[1])
	if err != nil || version <= 0 {
		return filePickerUpload{}
	}
	return filePickerUpload{artifactID: values[0], version: version}
}

// heldRequestKey is the row a repeat found under its key. Its headers column holds the first
// answer's headers, the values its handler recorded for a /api/v1 answer's Link, and the facts of
// a marked file-picker upload if it kept that answer. readHeldRequestKey separates those values
// from the headers. It holds no time of the key's claim: whether a delete ended the key's answer
// is not timed against it (answerEndedByDelete says why).
// finished is the recovery point's mark that every step ran (keyedRoute.resumes).
type heldRequestKey struct {
	digest           string
	method           string
	path             string
	attempt          int
	status           *int
	headers          http.Header
	linkValues       map[string][]string
	filePickerUpload filePickerUpload
	response         []byte
	kept             bool
	recovery         json.RawMessage
	finished         bool
	committed        bool
	lapsed           bool
	expired          bool
}

// keyState is what a repeat finds its key holding, decided once from the row (heldRequestKey.state)
// so each answer below reads only what its state guarantees.
type keyState int

const (
	// keyExpired is a key past its window, not yet swept: unused again.
	keyExpired keyState = iota
	// keyReused is a key another request used: refused 422 KEY_REUSED.
	keyReused
	// keyRecovered is a write that committed a recovery point its route replays, answered or
	// abandoned by its holder: answered by the route's keyedReplay. On a route that resumes, it
	// is a point beside a stored success, or a point that carries the mark with its holder gone.
	keyRecovered
	// keyAnswered is a key that holds its first answer: status is set.
	keyAnswered
	// keyInFlight is a key whose holder is alive inside its lease: 409 KEY_IN_FLIGHT.
	keyInFlight
	// keyCommitted is a key whose holder is gone after committing a write it never answered:
	// 409 KEY_COMMITTED.
	keyCommitted
	// keyAbandoned is a key whose holder is gone with nothing committed: taken over. On a route
	// that resumes, it is a key whose holder is gone with no answer and no mark, whatever the
	// holder committed: taken over as a new attempt, which runs what the point does not hold.
	keyAbandoned
)

// state is what held's row says, for a repeat judged by digest on route. The row's constraints
// (migration 0137) keep an answered row's lease released and its response under its status.
func (held heldRequestKey) state(digest string, route keyedRoute) keyState {
	switch {
	case held.expired:
		return keyExpired
	case held.digest != digest:
		return keyReused
	case route.resumes:
		return held.resumedState()
	case held.recovery != nil && route.replay != nil && (held.status != nil || held.lapsed):
		return keyRecovered
	case held.status != nil:
		return keyAnswered
	case !held.lapsed:
		return keyInFlight
	case held.committed || held.recovery != nil:
		return keyCommitted
	default:
		return keyAbandoned
	}
}

// resumedState is state on a route that resumes (keyedRoute.resumes), whose write is made of steps
// that each commit. A success beside a recovery point is answered from the point, and any other
// stored answer, a refusal midway among them, as it was stored: a refusal hands a keyedReplay
// nothing (storedSuccess). A holder still inside its lease is in flight. A holder gone after its
// point's mark, which follows the last step, is answered from the point too. A holder gone with no
// answer and no mark, whatever it committed, leaves its key to be taken over: the new attempt runs
// the steps the point does not hold, since each step decides its write under its own lock and no
// step's write is made twice.
func (held heldRequestKey) resumedState() keyState {
	switch {
	case held.status != nil && held.recovery != nil && *held.status >= 200 && *held.status <= 299:
		return keyRecovered
	case held.status != nil:
		return keyAnswered
	case !held.lapsed:
		return keyInFlight
	case held.finished:
		return keyRecovered
	default:
		return keyAbandoned
	}
}

// storedSuccess is the first request's body as the key kept it when that answer was a success, for
// a route's keyedReplay to keep its members; nil when the first request never answered, answered a
// refusal, or answered more than a key keeps.
func (held heldRequestKey) storedSuccess() []byte {
	if held.status == nil || *held.status < 200 || *held.status > 299 || !held.kept {
		return nil
	}
	return held.response
}

// requestKeyInFlight reports whether login's key is held by a first request still running: a row
// inside the key's window, unanswered, its lease live - the KEY_IN_FLIGHT claimRequestKey would
// answer, looked up before the request's body is spooled. It names no digest: the repeat it finds
// is judged by its digest once its body has arrived (answerDrainedRepeat).
func (s *server) requestKeyInFlight(ctx context.Context, login, key string) (bool, error) {
	var inFlight bool
	err := s.deps.Store.Pool.QueryRow(ctx, `
		select status is null and coalesce(leased_at >= now() - make_interval(secs => $3), false)
		from request_keys
		where login = $1 and idempotency_key = $2 and created_at >= now() - make_interval(secs => $4)
	`, login, key, s.keyLease().Seconds(), contracts.IdempotencyKeyTTL.Seconds()).Scan(&inFlight)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up an idempotency key: %w", err)
	}
	return inFlight, nil
}

// requestKeyAnswersItself reports whether login's key holds a row this layer answers without
// running the handler: an answer it replays (or refuses as KEY_REUSED), a first request still
// running inside its lease (KEY_IN_FLIGHT), or one that committed a write and lost its holder
// (KEY_COMMITTED, or its recovery point). A key no row holds, one past its window and one whose
// holder died with nothing committed report false: a repeat of the first request runs the handler
// there. It judges no digest, since it runs before the body is spooled. It is how a check ahead of
// this layer (withinGoingRun, refuseUploadToAClosedIssue) leaves a repeat to be answered as its
// first request was, through lookUpRequestKeyAnswers.
func (s *server) requestKeyAnswersItself(ctx context.Context, login, key string) (bool, error) {
	var answers bool
	err := s.deps.Store.Pool.QueryRow(ctx, `
		select status is not null or coalesce(leased_at >= now() - make_interval(secs => $3), false)
		       or committed_at is not null or recovery is not null
		from request_keys
		where login = $1 and idempotency_key = $2 and created_at >= now() - make_interval(secs => $4)
	`, login, key, s.keyLease().Seconds(), contracts.IdempotencyKeyTTL.Seconds()).Scan(&answers)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up an idempotency key: %w", err)
	}
	return answers, nil
}

// lookUpRequestKeyAnswers is requestKeyAnswersItself on ctx for a check ahead of this layer, which
// answers a lookup that fails to r as this layer answers its own: under the key, which nothing has
// claimed, so the client asks again under it. failed reports that it answered so, and that the
// check must answer nothing more.
func (s *server) lookUpRequestKeyAnswers(ctx context.Context, w http.ResponseWriter, r *http.Request, login, key string) (answers, failed bool) {
	answers, err := s.requestKeyAnswersItself(ctx, login, key)
	if err != nil {
		w.Header().Set(contracts.IdempotencyKeyHeader, key)
		s.writeHandlerError(w, r, err)
		return false, true
	}
	return answers, false
}

// claimRequestKey takes login's key for r, whose digest is digest, and answers whatever the key
// already holds instead: answered reports that it did, and that the handler must not run. Every
// statement is its own transaction, so no lock outlives it; a row another request moved between
// two of them sends this one round again. The statements run whatever the client does, bounded
// by keyedBookkeeping: a claim the database made, cut off with its client before its answer was
// read, would leave the key in flight with no handler behind it, and every repeat told
// KEY_IN_FLIGHT until its lease lapsed. route is the route's keyedRoute, which says how a key
// whose holder is gone is judged and taken over, how a repeat is answered from what the key
// holds (answerHeldKey), and how a refusal is answered.
func (s *server) claimRequestKey(
	w http.ResponseWriter, r *http.Request, login, key, digest string, route keyedRoute,
) (claim requestKeyClaim, answered bool) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), keyedBookkeeping)
	defer cancel()
	pool := s.deps.Store.Pool
	// recovery is the point of the row the last round found and could not take over, which a
	// KEY_IN_FLIGHT names once every round has found the row moved.
	var recovery json.RawMessage
	for range keyedClaimTries {
		claim = requestKeyClaim{login: login, key: key}
		recovery = nil
		err := pool.QueryRow(ctx, `
			insert into request_keys (login, idempotency_key, request_digest, method, path)
			values ($1, $2, $3, $4, $5)
			on conflict do nothing
			returning attempt
		`, login, key, digest, r.Method, r.URL.Path).Scan(&claim.attempt)
		if err == nil {
			return claim, false
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			s.refuseKeyed(w, r, route, fmt.Errorf("claim an idempotency key: %w", err), nil)
			return claim, true
		}
		held, found, err := s.readHeldRequestKey(ctx, login, key)
		if err != nil {
			s.refuseKeyed(w, r, route, err, nil)
			return claim, true
		}
		if !found {
			continue
		}
		state := held.state(digest, route)
		if s.answerHeldKey(w, r, key, held, state, route) {
			return claim, true
		}
		if state == keyExpired {
			if _, err := pool.Exec(ctx, `
				delete from request_keys
				where login = $1 and idempotency_key = $2 and created_at < now() - make_interval(secs => $3)
			`, login, key, contracts.IdempotencyKeyTTL.Seconds()); err != nil {
				s.refuseKeyed(w, r, route, fmt.Errorf("expire an idempotency key: %w", err), nil)
				return claim, true
			}
			continue
		}
		// The holder's lease lapsed with nothing committed: its process died before its write did,
		// so this attempt takes the key over and runs the request. On a route that resumes, the
		// holder's lease lapsed with no answer and no mark, whatever it committed: this attempt
		// takes the key over and runs the steps its point does not hold. The update requires the
		// point to carry no mark still, so a slow holder that wrote the mark since the read leaves
		// it no row, and the next round answers the key from its point. The row's digest is this
		// request's, since a row of another request's was answered KEY_REUSED above.
		recovery = held.recovery
		var tag pgconn.CommandTag
		if route.resumes {
			tag, err = pool.Exec(ctx, `
				update request_keys set attempt = attempt + 1, leased_at = now()
				where login = $1 and idempotency_key = $2 and attempt = $3 and status is null
				  and (recovery is null or not coalesce((recovery->>'`+pointFinished+`')::boolean, false))
			`, login, key, held.attempt)
		} else {
			tag, err = pool.Exec(ctx, `
				update request_keys set attempt = attempt + 1, leased_at = now()
				where login = $1 and idempotency_key = $2 and attempt = $3
				  and status is null and recovery is null and committed_at is null
			`, login, key, held.attempt)
		}
		if err != nil {
			s.refuseKeyed(w, r, route, fmt.Errorf("take over an idempotency key: %w", err), nil)
			return claim, true
		}
		if tag.RowsAffected() == 1 {
			claim.attempt = held.attempt + 1
			return claim, false
		}
	}
	s.writeKeyInFlight(w, r, route, key, recovery)
	return claim, true
}

// readHeldRequestKey reads the row login's key holds, its recovery point as every reader reads it
// (recoveryPointRead); found is false when it holds none.
func (s *server) readHeldRequestKey(ctx context.Context, login, key string) (held heldRequestKey, found bool, err error) {
	err = s.deps.Store.Pool.QueryRow(ctx, `
		select request_digest, method, path, attempt, status, headers, response,
		       response is not null, `+recoveryPointRead+`, coalesce((recovery->>'`+pointFinished+`')::boolean, false),
		       committed_at is not null,
		       leased_at is null or leased_at < now() - make_interval(secs => $3),
		       created_at < now() - make_interval(secs => $4)
		from request_keys where login = $1 and idempotency_key = $2
	`, login, key, s.keyLease().Seconds(), contracts.IdempotencyKeyTTL.Seconds()).Scan(
		&held.digest, &held.method, &held.path, &held.attempt, &held.status, &held.headers,
		&held.response, &held.kept, &held.recovery, &held.finished, &held.committed, &held.lapsed, &held.expired,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return held, false, nil
	}
	if err != nil {
		return held, false, fmt.Errorf("read an idempotency key: %w", err)
	}
	held.linkValues = takeSuccessorValues(held.headers)
	held.filePickerUpload = takeFilePickerUpload(held.headers)
	return held, true, nil
}

// answerHeldKey answers a repeat from the row its key holds, in state, and reports that it did: a
// different request under the key is refused, a recovery point replayed by its route, an answer
// replayed - the post it is read again where its route rereads one (replayAnswer) - a first
// request still running told so, and a write that landed and lost its answer said to have landed.
// A key past its window and one whose holder died with nothing committed answer nothing: the
// repeat runs the request there. route is the route's keyedRoute, whose replay answers a recovery
// point, whose reread a kept post (nil for a route that rereads no post), and whose refuse a
// refusal.
//
// A recovery replay answers what the write made as it stands now and keeps beside it the
// replayKeptMembers of the stored answer (writeRefreshed), or, for an upload, the stored answer
// whole. An answer a delete ended (answerEndedByDelete) is not passed to the replay, as when
// the first request never answered. The status change's replay, on the one route that resumes,
// answers what its steps stored instead, each issue as its step's write answered it
// (replayStatusChange), and is handed no stored answer.
func (s *server) answerHeldKey(
	w http.ResponseWriter, r *http.Request, key string, held heldRequestKey, state keyState, route keyedRoute,
) bool {
	switch state {
	case keyReused:
		// Nothing ran under this request, and the row's point is another request's: it names none.
		s.refuseKeyed(w, r, route, errorf(apicode.KeyReused,
			"%s %q was already used for %s %s with different content; this request was not run: a changed request needs a new key",
			contracts.IdempotencyKeyHeader, key, held.method, held.path), nil)
	case keyRecovered:
		// A route that resumes answers from its point alone (replayStatusChange), so it is handed
		// no stored answer and no delete is read for one.
		var stored []byte
		if !route.resumes {
			stored = held.storedSuccess()
		}
		if stored != nil {
			ended, err := s.answerEndedByDelete(r.Context(), held)
			if err != nil {
				s.refuseKeyed(w, r, route, err, nil)
				return true
			}
			if ended {
				stored = nil
			}
		}
		w.Header().Set(contracts.IdempotencyReplayedHeader, "?1")
		route.replay(w, r, held, stored)
	case keyAnswered:
		s.replayAnswer(w, r, route, held)
	case keyInFlight:
		s.writeKeyInFlight(w, r, route, key, held.recovery)
	case keyCommitted:
		// The holder committed its write and its process died, or it failed, before its answer
		// was kept: running the request again would make the write twice.
		s.writeKeyCommitted(w, r, route, key, held)
	default:
		return false
	}
	return true
}

// answerDrainedRepeat answers a repeat whose key a first request still running held when it
// arrived (requestKeyInFlight), from that key alone (answerFromKeyAlone), since a body that takes a
// while to arrive outlives what the key held when it began: a first request that answered
// meanwhile is replayed, a request whose body differs is 422 KEY_REUSED whether the first has
// answered or not, and a first still running is 409 KEY_IN_FLIGHT. A key its first request gave up
// meanwhile - released after a 5xx, its holder dead with nothing committed, on a route that resumes
// its holder dead before its point's mark, its window past - would run the request, which this one
// cannot, its body gone: it is told to ask again (writeKeyFreed), and that ask runs it. route is the
// route's keyedRoute, so the key is judged and answered as claimRequestKey judges and answers it.
//
// A client that asked to be told to continue before it sends its body (Expect: 100-continue) is
// answered 409 KEY_IN_FLIGHT at once, with nothing read: it has sent nothing, so the answer is as
// fresh as the key, and a read would ask it for its whole body only to judge it. A body that stops
// arriving is answered 409 KEY_IN_FLIGHT too, which is what the key said. Neither of those two
// answers reads the key again to judge the repeat; each names the recovery point the key holds
// when it is answered (writeUnjudgedKeyInFlight).
func (s *server) answerDrainedRepeat(
	w http.ResponseWriter, r *http.Request, mounted apiRoute, wildcards []string, login, key string, route keyedRoute,
) {
	if expectsContinue(r) {
		w.Header().Set(contracts.IdempotencyKeyHeader, key)
		s.writeUnjudgedKeyInFlight(w, r, route, login, key)
		return
	}
	s.answerFromKeyAlone(w, r, mounted, wildcards, login, key, route, func(w http.ResponseWriter, stopped bool, freed json.RawMessage) {
		if stopped {
			s.writeUnjudgedKeyInFlight(w, r, route, login, key)
			return
		}
		s.writeKeyFreed(w, r, route, key, freed)
	})
}

// answerRefusedRun answers a keyed request whose run withinGoingRun refused and left to this
// layer, login's key holding an answer when it looked (requestKeyAnswersItself): from that key
// alone (answerFromKeyAlone) and never by its handler, so no write is made for a run withinGoingRun
// refused. A repeat of a write already answered is answered what the key holds - its stored
// answer, its route's keyedReplay of what it made, or the post it acted on as it stands now where
// its route rereads one (keyedRereads) - so a retry after its run ended reads the write it made
// (spec R4) and never the text of a post deleted since; one that names another run, or none, is
// 422 KEY_REUSED, since the run is part of the digest (writeRequestFields); and a first still
// running is 409 KEY_IN_FLIGHT, whose retry is judged again. A key that no longer holds an answer
// - released after a 5xx since withinGoingRun looked, its holder dead with nothing committed, on a
// route that resumes its holder dead before its point's mark, its window past - and a body that
// stops arriving are answered the run's refusal, as withinGoingRun answers a refused run whose key
// holds nothing, and the key is not claimed.
func (s *server) answerRefusedRun(
	w http.ResponseWriter, r *http.Request, mounted apiRoute, wildcards []string, login, key string, route keyedRoute,
) {
	s.answerFromKeyAlone(w, r, mounted, wildcards, login, key, route, func(w http.ResponseWriter, _ bool, _ json.RawMessage) {
		writeGoingRequestNotFound(w, r)
	})
}

// answerFromKeyAlone answers a keyed request to the mounted route from what login's key holds, and
// neither runs its handler nor claims the key. Its body is read off the connection and discarded,
// never spooled, and written on the way into the digest any keyed request is judged by; then the
// key is read again and the request judged by that digest as claimRequestKey judges a repeat
// (answerHeldKey), by route, its keyedRoute, whose reread is its route's (apiRoute.Reread). Where
// the key holds nothing that answers it, unanswered answers instead, with freed the recovery point
// of a key its own first request gave up (keyAbandoned), which an ask again resumes from, and nil
// for a key past its window, whose point is a request's long gone, and for a key that holds no
// row.
//
// The body is read for at most bodyDrainLimit on Deps.BodyDrainClock (readFor): one that stops
// arriving is answered by unanswered with stopped set, and the connection closes after it. A body
// past the route's limit is answered the route's 413 (routeRow.BodyLimit), as a first request's
// body past it is, in the route's shape (refuseKeyed). Either keeps the read's deadline for
// net/http's own reads after the answer; only a body read to its end lifts it.
func (s *server) answerFromKeyAlone(
	w http.ResponseWriter, r *http.Request, mounted apiRoute, wildcards []string, login, key string, route keyedRoute,
	unanswered func(w http.ResponseWriter, stopped bool, freed json.RawMessage),
) {
	limit, tooLarge := mounted.BodyLimit.Bytes, mounted.BodyLimit.TooLarge
	digest := sha256.New()
	writeRequestFields(digest, r, mounted.Method, mounted.Pattern, wildcards)
	lift := s.readFor(w)
	size, err := digestKeyedBody(r.Body, digest, r.Header.Get("Content-Type"), limit)
	switch {
	case err != nil:
		w.Header().Set("Connection", "close")
		w.Header().Set(contracts.IdempotencyKeyHeader, key)
		unanswered(w, true, nil)
		return
	case size > limit:
		s.refuseKeyed(w, r, route, tooLarge, nil)
		return
	}
	lift()
	w.Header().Set(contracts.IdempotencyKeyHeader, key)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), keyedBookkeeping)
	defer cancel()
	held, found, err := s.readHeldRequestKey(ctx, login, key)
	if err != nil {
		s.refuseKeyed(w, r, route, err, nil)
		return
	}
	// A key its own first request gave up names the point that request left, which the ask again
	// resumes from; a key past its window names none, its point a request's long gone.
	var freed json.RawMessage
	if found {
		state := held.state(hex.EncodeToString(digest.Sum(nil)), route)
		if s.answerHeldKey(w, r, key, held, state, route) {
			return
		}
		if state == keyAbandoned {
			freed = held.recovery
		}
	}
	unanswered(w, false, freed)
}

// writeKeyFreed answers a repeat whose body was read and not kept while its first request gave the
// key up (answerDrainedRepeat): it was not run, and is told to ask again under the key, as a repeat
// whose first request still runs is, so the client's retry runs it. recovery is the point the key
// held when it was read, for the route's refuse.
func (s *server) writeKeyFreed(w http.ResponseWriter, r *http.Request, route keyedRoute, key string, recovery json.RawMessage) {
	refusal := errorf(apicode.KeyInFlight,
		"the first request under %s %q ended while this one's body arrived, and this one, whose body was not kept, was not run: ask again under the same key",
		contracts.IdempotencyKeyHeader, key)
	refusal.retryAfter = 1
	s.refuseKeyed(w, r, route, refusal, recovery)
}

// writeKeyInFlight answers a repeat whose first request still holds the key. recovery is the point
// the key held when it was read, for the route's refuse.
func (s *server) writeKeyInFlight(w http.ResponseWriter, r *http.Request, route keyedRoute, key string, recovery json.RawMessage) {
	refusal := errorf(apicode.KeyInFlight,
		"the first request under %s %q is still running; this one was not run: ask again under the same key",
		contracts.IdempotencyKeyHeader, key)
	refusal.retryAfter = 1
	s.refuseKeyed(w, r, route, refusal, recovery)
}

// writeUnjudgedKeyInFlight answers a repeat 409 KEY_IN_FLIGHT before its digest is judged
// (answerDrainedRepeat's Expect: 100-continue and drain-error answers), naming the recovery point
// login's key holds as it answers, as every reader reads it (recoveryPointRead), whatever the
// repeat's body; nil when the key holds no row. Only a route that shapes its refusals
// (keyedRoute.refuse) reads the point, and a read that fails is answered as the layer's other
// failed reads are. The read runs whatever the client does, bounded by keyedBookkeeping, as the
// drained repeat's read of the key does: net/http cancels the request's context once a read of its
// connection fails, which the drain-error answer follows.
func (s *server) writeUnjudgedKeyInFlight(w http.ResponseWriter, r *http.Request, route keyedRoute, login, key string) {
	var recovery json.RawMessage
	if route.refuse != nil {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), keyedBookkeeping)
		defer cancel()
		err := s.deps.Store.Pool.QueryRow(ctx, `
			select `+recoveryPointRead+` from request_keys where login = $1 and idempotency_key = $2
		`, login, key).Scan(&recovery)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			s.refuseKeyed(w, r, route, fmt.Errorf("read the recovery point of an idempotency key: %w", err), nil)
			return
		}
	}
	s.writeKeyInFlight(w, r, route, key, recovery)
}

// writeKeyCommitted answers a repeat whose first request committed its write and lost its answer:
// Dispatch does not run the request again, and has nothing to replay (Google AIP-155's lost
// answer; a route that commits a recovery point answers the resource instead). It names no point:
// nothing ran under this request.
func (s *server) writeKeyCommitted(w http.ResponseWriter, r *http.Request, route keyedRoute, key string, held heldRequestKey) {
	s.refuseKeyed(w, r, route, errorf(apicode.KeyCommitted,
		"the write under %s %q (%s %s) landed, but Dispatch lost its answer, so it is not run again and has no answer to replay: read what it wrote",
		contracts.IdempotencyKeyHeader, key, held.method, held.path), nil)
}

// replayAnswer answers a repeat whose key holds its first request's answer (keyAnswered). A kept
// success that is a post is answered by the route's reread, as the post stands now, with the
// original status and successor values. Otherwise the kept answer is used unless a delete ended it.
func (s *server) replayAnswer(w http.ResponseWriter, r *http.Request, route keyedRoute, held heldRequestKey) {
	if route.reread != nil {
		if id := keyedAnswerPost(held.storedSuccess()); id != "" {
			w.Header().Set(contracts.IdempotencyReplayedHeader, "?1")
			recordStoredSuccessorValues(r, held.linkValues)
			maps.Copy(w.Header(), held.headers)
			route.reread(s, w, r, id, *held.status, held.response)
			return
		}
	}
	ended, err := s.answerEndedByDelete(r.Context(), held)
	if err != nil {
		s.refuseKeyed(w, r, route, err, nil)
		return
	}
	s.replayStoredAnswer(w, r, route, held, ended)
}

// replayStoredAnswer answers a repeat with the first request's stored answer: its status, every
// header its handler set, and its body; on /api/v1, with the Link the first answer carried, from
// the values its handler recorded for it (recordStoredSuccessorValues). The read of the row keeps
// those values apart from the headers (readHeldRequestKey), so the two steps can run in either
// order and no stored value reaches the client. held has a stored status (keyAnswered, or a kept
// success passed by replayKeptOrRecovered). An answer the key did not keep, and one a delete ended
// (ended, answerEndedByDelete), is answered ANSWER_NOT_KEPT under the first answer's status instead,
// saying which of the two it is and
// what the request did as its key records it (committed, markRequestKeyCommitted): a request that
// wrote ran, and its caller reads what it wrote to see the answer, where one that wrote nothing
// can be sent again under a new key and answered afresh. A client takes a replayed 2xx reading
// that code for a write that ran, and asks a call that wrote nothing again under a new key
// (answerNotKept, packages/contracts). Each ANSWER_NOT_KEPT is refused through the route's refuse,
// with the row's point, which is this request's: the key's digest matched.
func (s *server) replayStoredAnswer(w http.ResponseWriter, r *http.Request, route keyedRoute, held heldRequestKey, ended bool) {
	w.Header().Set(contracts.IdempotencyReplayedHeader, "?1")
	if held.kept && !ended {
		recordStoredSuccessorValues(r, held.linkValues)
		maps.Copy(w.Header(), held.headers)
		w.WriteHeader(*held.status)
		if _, err := w.Write(held.response); err == nil && held.filePickerUpload.artifactID != "" {
			accesslog.NoteFilePickerUpload(r.Context(), held.filePickerUpload.artifactID, held.filePickerUpload.version)
		}
		return
	}
	cause := fmt.Sprintf("it was larger than the %d bytes a key keeps", keyedAnswerKept)
	if ended {
		cause = "it holds a comment or a message that was deleted, or a document version name a delete replaced"
	}
	if held.committed {
		message := fmt.Sprintf("Dispatch ran this request and answered %d, but that answer is not replayed, since %s: read what the request wrote to see it", *held.status, cause)
		s.refuseAnswerNotKept(w, r, route, held, message)
		return
	}
	message := fmt.Sprintf("Dispatch answered %d to this request, but that answer is not kept, since %s: the request wrote nothing, so it may be sent again under a new %s", *held.status, cause, contracts.IdempotencyKeyHeader)
	s.refuseAnswerNotKept(w, r, route, held, message)
}

// refuseAnswerNotKept keeps the original status, even for a successful write.
func (s *server) refuseAnswerNotKept(w http.ResponseWriter, r *http.Request, route keyedRoute, held heldRequestKey, message string) {
	if route.refuse == nil {
		writeErrorAt(w, r, apicode.AnswerNotKept, *held.status, message)
		return
	}
	err := errorf(apicode.AnswerNotKept, "%s", message)
	err.statusOverride = *held.status
	s.refuseKeyed(w, r, route, err, held.recovery)
}

// answerEndedQuery is answerEndedByDelete's statement: $1 is the id of every object the kept
// answer holds, and $2 and $3, pairwise, the document and the number of every version it lists
// (answerHoldings). It reads no time: a post deleted now, and a version a delete renamed, ends
// the answer whenever the delete began (answerEndedByDelete says why). Each arm reads by an
// index: the two primary keys, and artifact_versions' unique (artifact_id, number).
const answerEndedQuery = `
	select exists (select 1 from comments where id = any($1::uuid[]) and deleted_at is not null)
	    or exists (select 1 from messages where id = any($1::uuid[]) and deleted_at is not null)
	    or exists (
	        select 1 from unnest($2::uuid[], $3::bigint[]) held (artifact_id, number)
	        join artifact_versions v on v.artifact_id = held.artifact_id and v.number = held.number
	        where v.renamed_by_delete is not null
	    )
`

// answerEndedByDelete reports whether a delete ended the answer held's key kept. R3 of
// dispatch://INFRA-1523 holds every read of a deleted comment or issue message, and every read
// that quotes one, to no part of its body, and a replay answers its caller as a read does; so an
// answer that holds text a delete withdrew is never replayed (replayStoredAnswer, answerHeldKey),
// whatever route kept it.
//
// Only a kept success can end. A refusal names a post by its id at most, in its words, and is
// replayed as it was given. A success is read as JSON (answerHoldingsOf) at the repeat itself,
// so a delete that commits after the first answer was kept ends it all the same and the delete
// writes nothing to any key. It is ended when it holds:
//
//   - an object whose own id is a comment or a message that is deleted: the post itself, or a
//     related-item check's hit standing for it with its snippet (model.WriteSuggestion), in a
//     check of its own or in a write's advice;
//   - a version, listed in its document's versions, that a delete renamed
//     (artifact_versions.renamed_by_delete, renameAcceptedVersion): an accept named it after the
//     suggestion's body (acceptedVersionName), and the answer holds that name.
//
// An id that stands only in a text - a citation in markdown, a link - or in a member that names a
// post from another object (reply_to, comment_id) holds no part of the post, and ends nothing; a
// document named in an answer ends nothing either: its text, a deleted insert suggestion's words
// included, is the document's history, which a delete leaves (comment_delete.go). The block text
// a reply carries of the post it answers (reply_block) is left out: every keyed route whose answer
// can hold one answers a repeat with the post read again (keyedRereads, keyedReplays;
// TestEveryKeyedAnswerThatCanHoldAReplyBlockIsReadAfresh).
//
// It reads no time, neither the delete's nor the key's. A delete's deleted_at is when its
// transaction began (clearDeletedPostBody), before it waited for the owner's lock
// (lockedCommentForCorrection, lockedMessageForCorrection), so a keyed write that claimed its key
// after that, took the lock first and read the post before the delete committed keeps the body
// under a key newer than the delete. An answer kept after a delete committed holds the post
// without its body, or the version under its new name, so ending it as well costs only its
// replay: the stored answer is answered ANSWER_NOT_KEPT, and a recovery replay keeps none of its
// replayKeptMembers.
func (s *server) answerEndedByDelete(ctx context.Context, held heldRequestKey) (bool, error) {
	holdings := answerHoldingsOf(held.storedSuccess())
	if len(holdings.ids) == 0 {
		return false, nil
	}
	var ended bool
	if err := s.deps.Store.Pool.QueryRow(ctx, answerEndedQuery,
		holdings.ids, holdings.versionDocuments, holdings.versionNumbers,
	).Scan(&ended); err != nil {
		return false, fmt.Errorf("read whether a delete ended a kept answer: %w", err)
	}
	return ended, nil
}

// answerHoldings is what a kept answer holds that a delete can withdraw text from
// (answerEndedByDelete): the own id of every object in it, and every version a document in it
// lists, by the document's id and the version's number, pairwise.
type answerHoldings struct {
	ids              []string
	versionDocuments []string
	versionNumbers   []int64
}

// answerHoldingsOf is what stored, a kept answer's bytes, holds, read as JSON. An answer that is
// no JSON, none kept included, holds no object, and so no post and no version.
func answerHoldingsOf(stored []byte) answerHoldings {
	var holdings answerHoldings
	decoder := json.NewDecoder(bytes.NewReader(stored))
	decoder.UseNumber()
	var answer any
	if decoder.Decode(&answer) == nil {
		holdings.hold(answer)
	}
	return holdings
}

// hold adds what value, a part of the answer decoded with json.Decoder.UseNumber, holds. An
// object's own id is its `id` - a comment's, a message's, a related-item hit's - except for the
// accept of a delivery (acceptedDelivery), which carries a message's `body` beside its attempt
// and names the message by `message_id`. A document lists its versions in `versions`, each by
// its `number`. A value that is no uuid is the id of nothing a delete reaches, and is left out.
func (h *answerHoldings) hold(value any) {
	switch value := value.(type) {
	case []any:
		for _, item := range value {
			h.hold(item)
		}
	case map[string]any:
		id, named := answerID(value["id"])
		if _, carriesBody := value["body"]; !named && carriesBody {
			id, named = answerID(value["message_id"])
		}
		if named {
			h.ids = append(h.ids, id)
			versions, _ := value["versions"].([]any)
			for _, version := range versions {
				if number, numbered := versionNumber(version); numbered {
					h.versionDocuments = append(h.versionDocuments, id)
					h.versionNumbers = append(h.versionNumbers, number)
				}
			}
		}
		for _, member := range value {
			h.hold(member)
		}
	}
}

// answerID is value as the uuid it spells, and whether it spells one.
func answerID(value any) (string, bool) {
	text, ok := value.(string)
	if !ok {
		return "", false
	}
	id, err := uuid.Parse(text)
	return id.String(), err == nil
}

// versionNumber is the number of version, one entry of a document's versions, and whether it
// carries one.
func versionNumber(version any) (int64, bool) {
	fields, _ := version.(map[string]any)
	number, ok := fields["number"].(json.Number)
	if !ok {
		return 0, false
	}
	value, err := number.Int64()
	return value, err == nil
}

// storedStatus reports whether an answer of this status is a key's answer. An outage
// (httpoutage.Is: a 5xx, which says nothing of whether the write could succeed, a 408 or a 429)
// and a 401 (a session that lapsed mid-write) say only that this attempt was not heard: each
// leaves the next attempt to run the request again.
func storedStatus(status int) bool {
	return !httpoutage.Is(status) && status != http.StatusUnauthorized
}

// settleRequestKey records what claim's handler answered: a stored status finishes the row with
// it, and any other - or any answer of a route that never keeps one (answerHoldsSecret) - releases
// the key (releaseRequestKey). A row another attempt has taken over is left as it is. A failure is
// logged and the caller is still answered, since the handler has run: its row stays in flight, and
// a repeat past the lease is answered KEY_COMMITTED (or from its recovery point) when the request
// committed a write, and runs it again when it did not. The answer is kept with the values the
// handler recorded on r for a /api/v1 answer's Link and with the facts of a marked file-picker
// upload. Neither is part of the stored answer's public headers.
func (s *server) settleRequestKey(ctx context.Context, r *http.Request, claim requestKeyClaim, answer *keyedAnswer, keepsAnswer bool) {
	status := answer.finalStatus()
	if !storedStatus(status) || !keepsAnswer {
		s.releaseRequestKey(ctx, claim)
		return
	}
	var response []byte
	if !answer.passed {
		// Non-nil, so an empty answer is stored as empty rather than as one not kept.
		response = append([]byte{}, answer.body.Bytes()...)
	}
	bookkeeping, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyedBookkeeping)
	defer cancel()
	headers := withSuccessorValues(r, answer.Header())
	if response != nil {
		if artifactID, version := accesslog.FilePickerUpload(r.Context()); artifactID != "" && version > 0 {
			headers = maps.Clone(headers)
			headers[storedFilePickerUpload] = []string{artifactID, strconv.Itoa(version)}
		}
	}
	if _, err := s.deps.Store.Pool.Exec(bookkeeping, `
		update request_keys set status = $4, headers = $5, response = $6, leased_at = null
		where login = $1 and idempotency_key = $2 and attempt = $3 and status is null
	`, claim.login, claim.key, claim.attempt, status, headers, response); err != nil {
		slog.Error("dispatch: store a keyed request's answer", "status", status, "error", err)
	}
}

// releaseRequestKey gives up claim's key when its handler answered nothing worth keeping. A row
// whose request committed nothing is deleted, so the next attempt runs the request again. One
// whose request committed a write - its recovery point, or any write markRequestKeyCommitted
// marked - keeps it, and is released at once, so the next attempt is answered from that point, or
// KEY_COMMITTED, rather than making the write a second time.
func (s *server) releaseRequestKey(ctx context.Context, claim requestKeyClaim) {
	bookkeeping, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyedBookkeeping)
	defer cancel()
	if _, err := s.deps.Store.Pool.Exec(bookkeeping, `
		with released as (
			update request_keys set leased_at = null
			where login = $1 and idempotency_key = $2 and attempt = $3 and status is null
			  and (recovery is not null or committed_at is not null)
		)
		delete from request_keys
		where login = $1 and idempotency_key = $2 and attempt = $3 and status is null
		  and recovery is null and committed_at is null
	`, claim.login, claim.key, claim.attempt); err != nil {
		slog.Error("dispatch: release a keyed request's key", "error", err)
	}
}

// markRequestKeyCommitted is the step every transaction of claim's handler takes before its COMMIT
// (store.WithBeforeCommit), while running holds: a transaction that wrote - it holds the ROW
// EXCLUSIVE lock an INSERT, UPDATE, DELETE or MERGE takes on its target table, on any table but
// request_keys and request_key_steps, the key's own bookkeeping (a status change's point is both),
// and holds it until it ends - marks the key committed in that same transaction, so the mark
// commits with the request's write or not at all, and a repeat that finds the key in flight and its
// holder gone is answered KEY_COMMITTED instead of running the write again. A transaction that only
// read marks nothing, and nor does one that only locked rows: a SELECT ... FOR UPDATE is given a
// transaction id as a write is, but takes ROW SHARE, and a request whose claim's lock committed
// before its write failed has made nothing a repeat must not make again. A holder whose key a
// repeat has taken over is refused (errRequestKeyTakenOver) and its write rolls back, so the
// request's write is made once.
//
// running ends when the handler returns: a delivery the handler detached commits after its
// answer, and is no write of the request's.
//
// Only a transaction the pool opens takes the step: a write a handler makes as a bare pool
// statement commits on its own and marks nothing, so a keyed route writes inside s.begin, which
// TestEveryKeyedWriteCommitsInsideATransactionTheMarkHooks holds every POST and PATCH route to.
func markRequestKeyCommitted(claim requestKeyClaim, running *atomic.Bool) store.BeforeCommit {
	return func(ctx context.Context, tx pgx.Tx) error {
		if !running.Load() {
			return nil
		}
		// One statement: an update whose condition holds only for a transaction that wrote, and
		// the same question asked beside it, so a read-only transaction writes and asks nothing
		// more, and a written one learns whether its key is still its own. A transaction with no
		// transaction id wrote nothing, and is not asked further. The locks are this backend's,
		// which are this transaction's: a backend runs one transaction, and its locks end with it.
		var wrote, marked bool
		if err := tx.QueryRow(ctx, `
			with wrote as (
				select txid_current_if_assigned() is not null and exists (
					select 1 from pg_locks l join pg_class c on c.oid = l.relation
					where l.pid = pg_backend_pid() and l.locktype = 'relation' and l.mode = 'RowExclusiveLock'
					  and c.relkind in ('r', 'p') and c.oid not in ('request_keys'::regclass, 'request_key_steps'::regclass)
				) as yes
			), marked as (
				update request_keys set committed_at = coalesce(committed_at, now())
				where login = $1 and idempotency_key = $2 and attempt = $3 and (select yes from wrote)
				returning 1
			)
			select (select yes from wrote), exists (select 1 from marked)
		`, claim.login, claim.key, claim.attempt).Scan(&wrote, &marked); err != nil {
			return fmt.Errorf("mark an idempotency key committed: %w", err)
		}
		if wrote && !marked {
			return errRequestKeyTakenOver
		}
		return nil
	}
}

// outlivingTheClient is the context for work a handler does before it answers that must finish
// even if its client goes away. A keyed request already runs on such a context, with the keyed
// run's bound (keyedRunLimit), and context.WithoutCancel would drop that bound, so it is used as
// it is. An unkeyed request's context has the client's cancellation taken off, as before. Work
// that runs after the handler returns still takes context.WithoutCancel: the keyed run's context
// ends with the handler.
func outlivingTheClient(r *http.Request) context.Context {
	if _, keyed := r.Context().Value(requestKeyClaimKey{}).(requestKeyClaim); keyed {
		return r.Context()
	}
	return context.WithoutCancel(r.Context())
}

// recoveryPoint is every value a keyed write commits as its key's recovery point: the message a
// send to one session or an issue message made, the broadcast, the comment whose mentions deliver
// it, an upload's stored version, and the progress of a status change. A route binds one
// (bindRequestKeyRecovery), and its keyedReplay reads the same type back (replayRecovered),
// so the two cannot disagree about the point's shape. A status change's point is a head on
// the key's row - the ids of the events and
// the asks its steps made, then the mark and the answer's issue - and one row per step in
// request_key_steps holding the step's entry and what a step of an option changed, which every
// reader reads back under changed and moved (recoveryPointRead); status_change_recovery.go
// names each member once (pointChanged and the others). Each step writes its part in its own
// transaction, right after its write phase's batch (queueStatusChangeStep, which writeIssue
// queues through docs.Ledger.AfterWrites), since the step's issue as its write answered it is
// known only once that batch has run, and the call marks the point finished in the transaction
// that ends it, with the comment on the named issue where it owes one (statusChangeRun.finish,
// markStatusChangeFinished).
type recoveryPoint interface {
	messageRecovery | broadcastRecovery | commentRecovery | statusChangeRecovery | uploadRecovery
}

// recoveryPointRead is a request_keys row's recovery point as every reader of it reads it: the
// point the row holds, with, for a status change, the entry of each step that committed under
// pointChanged and the move of each step that holds one under pointMoved, each in the order the
// steps committed (request_key_steps, migration 20261121043859). A row that holds no point reads
// null, and one no step row names - every other route's - reads as it is stored. It is an
// expression over request_keys, which a statement that reads it names unaliased.
const recoveryPointRead = `recovery || coalesce((
		select jsonb_build_object(
			'` + pointChanged + `', jsonb_agg(s.entry order by s.id),
			'` + pointMoved + `', coalesce(jsonb_agg(s.moved order by s.id) filter (where s.moved is not null), '[]'))
		from request_key_steps s
		where s.login = request_keys.login and s.idempotency_key = request_keys.idempotency_key
		having count(*) > 0), '{}')`

// requestKeyRecoveryUpdate is the one statement a recovery point is bound with, run at once
// (bindRequestKeyRecovery) or queued in a write phase (queueRequestKeyRecovery). It writes the
// point only while the key is still this request's: a row another attempt took over, answered or
// bound already matches nothing, and no row affected is that refusal.
const requestKeyRecoveryUpdate = `
	update request_keys set recovery = $4
	where login = $1 and idempotency_key = $2 and attempt = $3 and status is null and recovery is null
`

// requestKeyRecoveryArgs are requestKeyRecoveryUpdate's arguments for point under the keyed request
// ctx carries; keyed is false for a request without a key, which binds nothing.
func requestKeyRecoveryArgs[T recoveryPoint](ctx context.Context, point T) (args []any, keyed bool, err error) {
	claim, ok := ctx.Value(requestKeyClaimKey{}).(requestKeyClaim)
	if !ok {
		return nil, false, nil
	}
	encoded, err := json.Marshal(point)
	if err != nil {
		return nil, false, fmt.Errorf("encode a recovery point: %w", err)
	}
	return []any{claim.login, claim.key, claim.attempt, encoded}, true, nil
}

// bindRequestKeyRecovery commits point as the recovery point of the keyed request ctx carries, in
// tx, the transaction that commits what the request made, so the two commit together or not at all.
// A request without a key binds nothing. A request whose key a repeat has taken over is refused
// (errRequestKeyTakenOver), and its transaction must roll back: the repeat makes the write instead.
// A transaction that writes in two phases queues the same statement in its write phase instead
// (queueRequestKeyRecovery), since this one would take a transaction id in the read phase.
func bindRequestKeyRecovery[T recoveryPoint](ctx context.Context, tx pgx.Tx, point T) error {
	args, keyed, err := requestKeyRecoveryArgs(ctx, point)
	if err != nil || !keyed {
		return err
	}
	tag, err := tx.Exec(ctx, requestKeyRecoveryUpdate, args...)
	if err != nil {
		return fmt.Errorf("commit a recovery point: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return errRequestKeyTakenOver
	}
	return nil
}

// queueRequestKeyRecovery is bindRequestKeyRecovery for a transaction whose writes go out as one
// pipelined batch (INFRA-636): the same statement, queued at the place the write makes it, whose
// refusal the batch reports as it reads that statement's result. The refusal comes back from the
// write phase rather than before it, so the statements queued after it have run by then and the
// transaction the caller abandons rolls them back with this one.
func queueRequestKeyRecovery[T recoveryPoint](ctx context.Context, b *store.WriteBatch, point T) error {
	args, keyed, err := requestKeyRecoveryArgs(ctx, point)
	if err != nil || !keyed {
		return err
	}
	b.Queue("commit a recovery point", requestKeyRecoveryUpdate, args...).Exec(func(tag pgconn.CommandTag) error {
		if tag.RowsAffected() == 0 {
			return errRequestKeyTakenOver
		}
		return nil
	})
	return nil
}

// replayRecovered is the keyedReplay of a route whose write binds a T: it reads the key's recovery
// point back as that T and hands it to replay.
func replayRecovered[T recoveryPoint](
	s *server, replay func(w http.ResponseWriter, r *http.Request, point T, stored []byte),
) keyedReplay {
	return func(w http.ResponseWriter, r *http.Request, held heldRequestKey, stored []byte) {
		var point T
		if err := json.Unmarshal(held.recovery, &point); err != nil {
			s.writeHandlerError(w, r, fmt.Errorf("read a recovery point: %w", err))
			return
		}
		replay(w, r, point, stored)
	}
}

// replayKeptOrRecovered replays a kept success through the ordinary keyed-answer path, preserving
// its status, headers, successor values and access-log attribution. It recovers from the point
// only when no replayable success remains. A route that still owes work before answering, such
// as delivery or resuming committed steps, uses replayRecovered instead.
func replayKeptOrRecovered[T recoveryPoint](
	s *server, replay func(w http.ResponseWriter, r *http.Request, point T, stored []byte),
) keyedReplay {
	recover := replayRecovered(s, replay)
	return func(w http.ResponseWriter, r *http.Request, held heldRequestKey, stored []byte) {
		if stored != nil {
			s.replayStoredAnswer(w, r, keyedRoute{}, held, false)
			return
		}
		recover(w, r, held, nil)
	}
}

// keyedAnswer is the writer a keyed request's handler answers on. It holds the answer until the
// key has stored it, so a client that is answered finds its key answered too; an answer past
// keyedAnswerKept is written through as it comes, and kept as its status alone. Its headers are
// its own, the ones the handler set, and the key keeps them with the answer, so a replay carries
// every header the first answer did (a Location as much as a Content-Type); they reach the client
// with the answer.
//
// It has no Flush, Hijack or Unwrap on purpose: a handler that streamed or took the connection
// would hand its client an answer the key had not kept, so http.ResponseController refuses it
// (ErrNotSupported) and every byte waits for the key.
type keyedAnswer struct {
	w      http.ResponseWriter
	header http.Header
	status int
	body   bytes.Buffer
	passed bool
}

func (a *keyedAnswer) Header() http.Header {
	if a.header == nil {
		a.header = http.Header{}
	}
	return a.header
}

func (a *keyedAnswer) WriteHeader(status int) {
	if a.status == 0 {
		a.status = status
	}
}

func (a *keyedAnswer) Write(p []byte) (int, error) {
	if a.status == 0 {
		a.status = http.StatusOK
	}
	if a.passed {
		return a.w.Write(p)
	}
	if a.body.Len()+len(p) <= keyedAnswerKept {
		return a.body.Write(p)
	}
	a.passed = true
	a.writeHeader()
	if _, err := a.w.Write(a.body.Bytes()); err != nil {
		return 0, err
	}
	a.body = bytes.Buffer{}
	return a.w.Write(p)
}

// writeHeader puts the handler's headers and status on the client's answer.
func (a *keyedAnswer) writeHeader() {
	maps.Copy(a.w.Header(), a.header)
	a.w.WriteHeader(a.finalStatus())
}

// finalStatus is the status the handler answered, 200 for one that wrote nothing.
func (a *keyedAnswer) finalStatus() int {
	if a.status == 0 {
		return http.StatusOK
	}
	return a.status
}

// deliver writes the held answer to the client.
func (a *keyedAnswer) deliver() {
	if a.passed {
		return
	}
	a.writeHeader()
	_, _ = a.w.Write(a.body.Bytes())
}

// sweepRequestKeys deletes every key older than IdempotencyKeyTTL, the window a key is kept for,
// and every row a process that died left in flight with it.
func sweepRequestKeys(ctx context.Context, pool *store.Pool) error {
	_, err := pool.Exec(ctx, `
		delete from request_keys where created_at < now() - make_interval(secs => $1)
	`, contracts.IdempotencyKeyTTL.Seconds())
	return err
}
