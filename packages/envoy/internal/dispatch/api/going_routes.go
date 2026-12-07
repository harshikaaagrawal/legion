package api

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/going"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/dispatch/access"
	"github.com/sjawhar/envoy/internal/dispatch/api/apicode"
	"github.com/sjawhar/envoy/internal/dispatch/graphstore"
	"github.com/sjawhar/envoy/internal/dispatch/itemblocks"
	"github.com/sjawhar/envoy/internal/dispatch/model"
	"github.com/sjawhar/envoy/internal/dispatch/searchorigin"
	"github.com/sjawhar/envoy/internal/dispatch/store"
)

// The three routes of an answer: the POST that asks a question, the stream that carries the
// answer, and the capability read. They are two requests rather than one because the server
// wraps every POST in its idempotency layer and that layer refuses to stream (keyedWrites), and
// because a deployment of more than one pod spreads the two across pods: everything a reader of
// the stream needs is the record's (going.go), so any pod serves the stream of a run another pod
// is answering, or of a run whose pod is gone.

// goingStreamPoll is how often an open stream reads the record for frames the run has stored
// since its last read. The frames are rows, so a reader learns of one by reading: this is the
// delay a reader may see on a frame, and at a few reads a second over a run's window it is a
// handful of reads per open stream.
const goingStreamPoll = 200 * time.Millisecond

// goingStreamGrace is how long past a run's ends_at a stream and the writes of a run may still
// run: enough for the terminal frame of a run reaching its deadline to be stored and written to
// whoever is reading, and no more, so neither outlives its run by much. A stream of a run
// already past its ends_at - the pod that took the POST is gone - gets that grace from now,
// which is the time this reader needs to end the run itself.
const goingStreamGrace = 5 * time.Second

// Answerer generates one answer from what Dispatch holds. It is declared here, with the one
// method the server calls, rather than taken as *going.Answerer, so a test injects a fake
// through Deps without an HTTP service behind it; nil is a deployment with no model configured
// (cmd/dispatch: DISPATCH_ANSWERER unset), where a run is still recorded and its stream carries
// the error frame contracts.GoingErrorNoModelConfigured.
type Answerer interface {
	// Run answers the request, handing emit each frame of the stream in order with exactly one
	// terminal frame last; the error it answers is emit's own.
	Run(ctx context.Context, request going.Request, emit func(going.Event) error) error
}

// createGoingRequestInput is one question as a caller asks it: the words, and the project they
// are asked of. An empty project asks of every project, as search reads its own filter.
type createGoingRequestInput struct {
	Words   string `json:"words" required:"true"`
	Project string `json:"project"`
}

// goingCapability is what the capability route answers, and all it answers: whether a model is
// configured. No endpoint, deployment name or credential has a field here, so none can appear
// in the answer.
type goingCapability struct {
	ModelConfigured bool `json:"model_configured"`
}

// createGoingRequest answers POST /api/v1/going/requests: the question createGoingRequestFrom
// records and answers, for the asker goingAsker admits, its body read off the request.
//
// A credential that names one project asks of any project, and of every project at once. Such a
// credential is answered 404 PROJECT_NOT_FOUND, before anything is recorded, for a project that
// does not exist and for a private project that it does not name (errProjectNotFound).
func (s *server) createGoingRequest(w http.ResponseWriter, r *http.Request) {
	actor, ok := s.goingAsker(w, r)
	if !ok {
		return
	}
	var input createGoingRequestInput
	if err := decodeJSON(r, &input); err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.createGoingRequestFrom(w, r, actor, input)
}

// goingAsker is who asks a question of either version of the route, recorded as a row holds an
// actor, or false once it has written the refusal of a caller that may not ask.
func (s *server) goingAsker(w http.ResponseWriter, r *http.Request) (model.Actor, bool) {
	// The caller's own credential names the writer: this route takes no `actor`, so a question
	// is recorded for whoever asked it - the person at the browser, the session a broker-issued
	// token proved, or the person a personal token belongs to - and the stream compares the
	// reader with it. Recorded, as every actor a row holds is (model.Actor.Recorded).
	caller, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return model.Actor{}, false
	}
	actor := caller.Recorded()
	// A credential that names nobody asks nothing: see apicode.GoingAskerNamesNobody. The rule is
	// graphstore.ProvesAuthor, which lives beside the store that records an author, and which
	// every author-private read of the graph asks too, in Go and in SQL
	// (graphstore.AuthorIsSQL): a credential this route calls nobody is the credential those
	// reads call nobody. Refused here, before the record, so no run is stored and no quota is
	// spent on an answer no reader of it would ever be served.
	if !graphstore.ProvesAuthor(actor) {
		writeError(w, r, apicode.GoingAskerNamesNobody,
			"this credential names nobody, so the run it asked for would be nobody's to read: ask under a credential that names a session, a person or a workload")
		return model.Actor{}, false
	}
	return actor, true
}

// createGoingRequestFrom records the question input asks for actor and starts its answer, the
// write both versions of the route make once each has read its body. It answers the stored run,
// whose id addresses the stream, as soon as the row is committed, and the answer itself runs
// behind it on s.detached, which shutdown waits for (server.detached): a run takes
// contracts.GoingRunWindow, which is far too long to hold an answer for.
//
// A deployment with no model configured records the question exactly the same way and stores the
// run's error frame instead of answering it (startGoingRun), so a caller learns that from the
// stream, where every other failure of a run is reported, rather than from a status of the
// route's own.
func (s *server) createGoingRequestFrom(w http.ResponseWriter, r *http.Request, actor model.Actor, input createGoingRequestInput) {
	words := strings.TrimSpace(input.Words)
	if words == "" {
		writeError(w, r, apicode.GoingInput, "words is required: the question to answer")
		return
	}
	// Counted as search counts its own query, after trimming, so a question this route accepts
	// is one the answerer can send whole.
	if length := itemblocks.Units16(words); length > contracts.GoingWordsMax {
		capExceeded(w, r, "words", length, contracts.GoingWordsMax)
		return
	}
	project := strings.TrimSpace(input.Project)
	if project != "" && !projectKeyPattern.MatchString(project) {
		writeError(w, r, apicode.InvalidProject, projectKeyProblem("project", project))
		return
	}
	// The project comes from the body, not from the address, so this row is classed
	// scopeProjectInBody and withinProjectScope leaves the check here, as it leaves createIssueFrom's
	// (issue_create.go). It runs before the row is written. A credential that names one project
	// asks of every project that access.CredentialCovers covers, and of all projects at once,
	// which the empty project names. The one exception is a private project it does not name.
	// Such a caller is answered 404 PROJECT_NOT_FOUND for that project, and for a project that
	// does not exist, with one body for both, so it cannot tell the two apart. A credential that
	// names no project is answered as before: its question of a project no row holds is recorded.
	if covers, scoped := s.callerProject(r); scoped && project != "" {
		private, found, err := projectVisibility(r.Context(), s.deps.Store.Pool, project)
		if err != nil {
			s.writeHandlerError(w, r, err)
			return
		}
		if !found || !access.CredentialCovers(access.Credential{Listed: []string{covers}}, project, private) {
			s.writeHandlerError(w, r, errProjectNotFound())
			return
		}
	}
	// Detached from the request, as a broadcast's deliveries are (broadcasts.go): SIGTERM
	// cancels the server's lifetime before the HTTP drain begins, so a run bound to either the
	// request or the lifetime would be cut off with frames it had not stored, and a reader would
	// wait out the deadline for frames nothing was writing.
	//
	// On a connection mark of the run's own (store.ForConcurrentRead) and never the request's,
	// which detachedFrom keeps: the run outlives this handler, and its first search
	// holds one of the pool's connections while its cursor is open (store.Pool.Query). This
	// request's own mark is still in use at that moment - keyedWrites settles the
	// Idempotency-Key with an Exec on it the moment this handler returns - and the pool refuses
	// a second connection taken under a held mark (store.ErrNestedAcquire), so a shared mark
	// would lose that settle to the run's first search and the key would store no answer: a
	// repeat would then be recorded as a second question instead of being answered this run's
	// id.
	//
	// Taken before the question is recorded, as every other caller of ForConcurrentRead answers
	// its refusal (comment_create.go): a run that cannot be detached is a run nothing would
	// answer, so recording the question first would leave the caller a 201 and a stream that
	// only runs out its deadline.
	answering, err := store.ForConcurrentRead(detachedFrom(r.Context()))
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	// The run's searches are the answerer's, for the caller and the client of this request, which
	// are read off the request's line while this request is served (searchorigin.ForAnswerRun):
	// the run's own context masks that line (detachedFrom).
	origin := searchorigin.ForAnswerRun(r)
	request, err := s.recordGoingRequest(r.Context(), actor, project, words)
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	s.detached.goDetached(func() { s.startGoingRun(answering, origin, request) })
	WriteJSON(w, http.StatusCreated, request)
}

// startGoingRun answers one recorded run and stores its frames. The run itself is bounded by the
// window the record gave it (goingRequest.EndsAt), which is what every reader of the run reads
// too; the writes are bounded by that window and goingStreamGrace, because the terminal frame of
// a run reaching its deadline is stored at the moment the deadline passes and a context that
// ended with the run could not store it. origin is the run's searches' (goingSearch): the
// answerer, for the request that asked the question.
func (s *server) startGoingRun(ctx context.Context, origin searchorigin.Origin, request goingRequest) {
	storing, endStoring := s.clock().WithDeadline(ctx, request.EndsAt.Add(goingStreamGrace))
	defer endStoring()
	if s.deps.Answerer == nil {
		if _, err := endGoingRun(storing, s.deps.Store.Pool, request.ID, going.Fault(contracts.GoingErrorNoModelConfigured)); err != nil {
			slog.Warn("dispatch going: store the no-model-configured frame", "request", request.ID, "error", err)
		}
		return
	}
	answering, endAnswering := s.clock().WithDeadline(storing, request.EndsAt)
	defer endAnswering()
	emit := func(event going.Event) error {
		if event.Terminal() {
			_, err := endGoingRun(storing, s.deps.Store.Pool, request.ID, event)
			return err
		}
		_, err := appendGoingEvent(storing, s.deps.Store.Pool, request.ID, event)
		return err
	}
	err := s.deps.Answerer.Run(answering, going.Request{
		Words:  request.Words,
		Search: s.goingSearch(origin, request.Project, request.Author),
		Bodies: s.goingBodies(request.ID),
	}, emit)
	switch {
	case err == nil:
	case errors.Is(err, pgx.ErrNoRows):
		// A frame the record stored none of: a reader at the deadline or the sweep ended this
		// run under the answer (going.go). The run has its one ending, which is the one every
		// reader of it is written, so there is nothing to store and nothing to report.
	default:
		// The run holds no terminal frame, so whoever reads it past its ends_at ends it with the
		// deadline's error, exactly as it ends a run whose pod died.
		slog.Warn("dispatch going: the answer's frames could not be stored", "request", request.ID, "error", err)
	}
}

// goingSearch is the one search the answerer makes, within the project the question was asked
// of: the route supplies the project, the limit and the offset, so the model cannot widen the
// search past what the caller asked of. It reads every kind the index holds, as the question is
// of all of them. It searches as the run's author, the credential that asked the question and the
// only one the stream serves, so the answer is drawn from what that credential may read and no
// more. Each search is one record of the answerer's, for origin, the asking request's caller and
// client (searchorigin.ForAnswerRun), which runSearch stores when it returns, with its time and
// status: a statement its bound ended is the bare errSearchTimedOut here, and the record names it
// timed_out, the status a route's search records with its 503 SEARCH_TIMEOUT.
func (s *server) goingSearch(origin searchorigin.Origin, project string, author model.Actor) func(context.Context, string) ([]going.Hit, error) {
	return func(ctx context.Context, q string) ([]going.Hit, error) {
		// No display tree: the answerer reads a hit's title and its href, never its markdown, so
		// reading each hit for display would be work no reader of this answer ever sees, which is
		// what these parameters leaving trees unset says.
		parameters := searchParameters{text: q, project: project, limit: searchDefaultLimit, who: author, waitForMeaning: true}
		found, err := s.runSearch(ctx, origin, parameters)
		if err != nil {
			return nil, err
		}
		hits := make([]going.Hit, 0, len(found.Results))
		for _, result := range found.Results {
			hits = append(hits, going.Hit{Kind: result.Kind, ID: result.ID, Title: goingHitTitle(result), Href: result.Href})
		}
		return hits, nil
	}
}

// goingHitTitle names one hit to the model and to the reader: an issue's own title for a hit the
// issue owns, and the document's name for every other, which is what search shows each of them
// under.
func goingHitTitle(result model.SearchResult) string {
	if result.Owner.Kind == "issue" {
		return result.Owner.Title
	}
	return result.Owner.Name
}

// goingBodies is each hit's own stored text, the text search ranked, cut to
// contracts.GoingHitRuneMax runes a hit and keyed as going.Hit.Key keys it (goingItemText), read
// for run requestID: the comments and messages among them are recorded as the run's before the
// texts are handed on (recordGoingPosts), so a delete of one withdraws the run's answer
// (goingWithdrawal).
func (s *server) goingBodies(requestID string) func(context.Context, []going.Hit) (map[string]string, error) {
	return func(ctx context.Context, hits []going.Hit) (map[string]string, error) {
		texts, err := goingItemText(ctx, s.deps.Store.Pool, hits, contracts.GoingHitRuneMax)
		if err != nil {
			return nil, err
		}
		if err := s.recordGoingPosts(ctx, requestID, hits, texts); err != nil {
			return nil, err
		}
		return texts, nil
	}
}

// streamGoingAnswer writes one run's answer as server-sent events: GET
// /api/v1/going/requests/{id}/stream and GET /api/v2/going-requests/{id}/stream. It serves the
// record and not the process that took the POST, so the stream of a run this pod never ran is the
// same stream, and a reader that drops resumes from the frame it holds (Last-Event-ID).
//
// A run past its ends_at with no terminal frame stored is ended by this reader, with the
// deadline's error, and the stream ends on whatever terminal frame that write answers
// (endGoingRun settles which one). That is how a stream ends when the pod that took the POST is
// gone: nothing else stores that run's ending until the sweep reaches it (sweepGoingRequests,
// once a maintenance pass). A run given a post that has since been deleted is written
// goingWithdrawal's frame and nothing else.
func (s *server) streamGoingAnswer(w http.ResponseWriter, r *http.Request) {
	// Resolved once rather than through requireAuthenticated and a second resolution: the actor
	// is what this route compares the run's author with, and a credential resolves at a cost -
	// a token row, the sign-in issuer's confirmation - worth paying once.
	actor, _, err := s.optionalActor(r)
	if err != nil {
		s.writeAuthenticationError(w, r, err)
		return
	}
	id := r.PathValue("id")
	// Decided before the read, not after: readGoingRequest casts $1::uuid, so an id that is not
	// a uuid comes back as a Postgres error rather than pgx.ErrNoRows, and this route answers an
	// id nobody could hold exactly as it answers one nobody does.
	if _, err := uuid.Parse(id); err != nil {
		writeGoingRequestNotFound(w, r)
		return
	}
	request, err := s.readGoingRequest(r.Context(), id)
	if errors.Is(err, pgx.ErrNoRows) {
		writeGoingRequestNotFound(w, r)
		return
	}
	if err != nil {
		s.writeHandlerError(w, r, err)
		return
	}
	if !goingRunIsTheCallers(request.Author, actor) {
		writeGoingRequestNotFound(w, r)
		return
	}
	after := goingResumeFrom(r)

	// Past this point the answer is a stream: its status and headers are written before the
	// first frame is read, and a failure after them can only end the stream.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	stream := http.NewResponseController(w)
	if err := stream.Flush(); err != nil {
		return
	}

	// The stream lives as long as the run and goingStreamGrace, and at least that grace from
	// now, so a run already past its ends_at has the time this reader needs to end it; the
	// caller's own going away ends it sooner.
	until := request.EndsAt.Add(goingStreamGrace)
	if soonest := s.clock().Now().Add(goingStreamGrace); until.Before(soonest) {
		until = soonest
	}
	ctx, done := s.clock().WithDeadline(r.Context(), until)
	defer done()
	polls := cmp.Or[clock.Clock](s.deps.GoingStreamPollClock, clock.Real())
	for {
		frames, state, err := s.readGoingStream(ctx, id, after)
		if err != nil {
			// pgx.ErrNoRows is the run's rows removed under this reader an hour after it was
			// asked, by the sweep or by a process of the release before; there is nothing left to read.
			return
		}
		if state.Withdrawn {
			// None of the frames this poll read is written: the withdrawal stands in the place of
			// the run's ending, unless this reader already holds that ending (goingWithdrawal).
			ending, err := s.goingWithdrawal(ctx, id, state)
			if err != nil {
				slog.Warn("dispatch going: end a withdrawn run", "request", id, "error", err)
				return
			}
			if after < ending.Sequence && writeGoingFrame(w, ending) == nil {
				_ = stream.Flush()
			}
			return
		}
		for _, frame := range frames {
			if err := writeGoingFrame(w, frame); err != nil {
				return
			}
			after = frame.Sequence
			if err := stream.Flush(); err != nil {
				return
			}
			if frame.Event.Terminal() {
				return
			}
		}
		switch {
		case state.Terminal > 0:
			// The run has stored its one ending. This reader stops on having written that
			// frame, never on the run merely holding one: a terminal frame committed between
			// the read of the frames and the read of this state is not in hand yet, and one
			// more poll answers it, with every frame before it. A reader already past that
			// sequence is at the end of a stream that is over.
			if after >= state.Terminal {
				return
			}
		case state.PastDeadline:
			if _, err := endGoingRun(ctx, s.deps.Store.Pool, id, going.Fault(contracts.GoingErrorAnswerDidNotArrive)); err != nil {
				slog.Warn("dispatch going: end the run at its deadline", "request", id, "error", err)
				return
			}
			// Read again rather than writing that frame here: the answer may have stored frames
			// between this reader's last read and its ending, and they belong to the stream
			// before the frame that ends it.
		default:
			select {
			case <-ctx.Done():
				return
			case <-polls.After(goingStreamPoll):
			}
		}
	}
}

// goingResumeFrom is the sequence a reader holds, from the Last-Event-ID header the stream's own
// `id:` lines set: the stream answers the frames past it. Anything that is not a sequence this
// stream could have written is no resumption point, and the whole stream is answered, which is
// what a reader with nothing in hand is answered too.
func goingResumeFrom(r *http.Request) int {
	resume, err := strconv.Atoi(strings.TrimSpace(r.Header.Get("Last-Event-ID")))
	// A number past an integer column's range (fitsIntegerColumn) is no sequence this stream could
	// have written either: going_events holds its sequence as an integer, so a larger value cannot
	// bind against that column and the read that carries the stream would fail rather than answer
	// the frames past it.
	if err != nil || resume < 0 || !fitsIntegerColumn(resume) {
		return 0
	}
	return resume
}

// writeGoingFrame writes one stored frame as server-sent events: its sequence as the frame's id,
// so a reader that drops resumes after it, its name as the event, and the stored JSON as the
// data. The payload is the bytes the record holds (scanGoingEvent keeps them), so the frame a
// reader is written is the frame that was stored.
func writeGoingFrame(w http.ResponseWriter, frame goingEvent) error {
	data, err := json.Marshal(frame.Event.Data)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", frame.Sequence, frame.Event.Name, data)
	return err
}

// writeGoingRequestNotFound is the stream's one refusal; see apicode.GoingRequestNotFound for why
// every run a caller may not read is answered with it.
func writeGoingRequestNotFound(w http.ResponseWriter, r *http.Request) {
	writeError(w, r, apicode.GoingRequestNotFound, "no answer run of that id is yours to read")
}

// goingRunIsTheCallers is whether a run whose recorded author is author is the caller's, the one
// test of a run's owner the stream and a write made for a run (withinGoingRun) both apply. It is
// the whole credential, through model.Actor.SameCredential and never SameAs alone, which would
// make any two personal tokens one writer: a run is read by the credential that asked it. A run
// whose author names nobody is nobody's, and that is a test of its own -
// graphstore.NamesCredential, asked here of the author the row holds, as
// graphstore.AuthorCredentialIsSQL asks it in SQL -
// because SameCredential calls two credentials that name nobody the one credential: without it,
// such a row would be served to every holder of the deployment's shared token, which resolves as
// {} exactly as that author does, and a write that token makes would count as made for that run.
// The POST refuses such an asker before anything is recorded, so no row the POST writes carries
// one. It asks the row no question of the author rule (graphstore.ProvesAuthor): a row recorded
// before model.Actor's Proven existed, by a broker session that names no owner and no workload,
// names that session, which the rule now counts as nobody, and the session that asked it still
// presents the same credential.
func goingRunIsTheCallers(author, caller model.Actor) bool {
	return graphstore.NamesCredential(author) && author.SameCredential(caller)
}

// getGoingCapability answers whether this deployment has a model configured, and nothing else:
// GET /api/v1/going/capability and GET /api/v2/settings/text-model. Any caller Dispatch admits may
// read it, which is why the answer names no endpoint, no deployment and no credential - a reader
// learns that a question can be asked, never where it is answered.
func (s *server) getGoingCapability(w http.ResponseWriter, r *http.Request) {
	if !s.requireAuthenticated(w, r) {
		return
	}
	WriteJSON(w, http.StatusOK, goingCapability{ModelConfigured: s.deps.Answerer != nil})
}
