package session

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/bus"
	envoyclock "github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/ctxlock"
	"github.com/sjawhar/envoy/internal/kvchunk"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/store"
)

// KnownSessionRetention is how long a session stays known after its last registration, interest
// change or clean stop: the envoy_known_sessions bucket's TTL, and the window a record's own
// last_seen is read against (KnownSessions.Get). It is well past the 72 hours Envoy keeps a
// session's messages, so a suspended Legion session that resumes under the same id is still known
// when its queued messages are delivered. It is the same retention interval the interest reaper
// uses for a stopped session's subscriptions (store.StoppedInterestRetention).
const KnownSessionRetention = store.StoppedInterestRetention

// KnownSessionRefreshAge is how young a stored record must be for a write of the same content to
// be skipped (KnownSessions.RecordWithin): a session heartbeats every 90 seconds, so an unchanged
// record is rewritten at most once per this, whatever the number of heartbeats and however many
// listeners serve the session. A record's last_seen therefore lags the session's last heartbeat by
// less than this, which nothing reads as liveness: the session entry (SessionBucket) is the store
// that answers that.
const KnownSessionRefreshAge = 10 * time.Minute

// knownSessionSweepInterval is how often the store drops the records that have aged out of
// KnownSessionRetention. One periodic pass is the whole expiry machinery here, rather than a timer
// per record as the session registry arms (expiry.go): that registry holds the live sessions, a
// few thousand at most, each with a deadline a read must not overshoot, while this store holds up
// to ~100,000 records whose deadline is 30 days away and whose only readers are a publish count
// and a send to a stopped session. 100,000 armed timers would cost more than the records do; a
// read filters a record past its deadline out on its own (Get, MatchEach), so the pass is only
// there to give the memory back, and an hour's delay in doing that changes no answer.
const knownSessionSweepInterval = time.Hour

// knownBucketOpenWait bounds the one JetStream request that tells an attempt to open the bucket
// whether this listener may open it, and so the whole of an attempt it may not: a bucket this
// listener's NATS user may not open is refused by the server dropping the request, which costs the
// wait in full (openKnownBucket). The listener's start can wait on this attempt, so the wait is
// what a start pays for a bucket it cannot open; 2 seconds is far past a healthy open, whose
// leader has already answered the JetStream requests of every bucket opened before this one, and
// far below the 10 seconds every other store of the listener waits, which no start can afford for
// a store no delivery depends on. An attempt this wait gives up on costs nothing but a retry.
const knownBucketOpenWait = 2 * time.Second

// knownBucketServeWait is the wait every bucket call made after the open gets unless a test sets
// another (WithKnownSessionServeWait), which no deployment does: the handle the cache watcher
// reads and a write (RecordWithin) goes through, which its caller's own context and the connection
// each call went out on bound besides (bus.BoundedOn). It is the 10 seconds the listener's other
// stores give their bucket calls (store.Open, OpenSessionRegistry, kvwatch.Watcher.Rewatch): the
// short wait above is for the attempt a start waits on, and giving a write or a watch that wait
// would make a cluster that is merely slow look like one that refuses.
const knownBucketServeWait = 10 * time.Second

// knownBucketRetryFirst and knownBucketRetryMax are the waits between the attempts the store's
// one background repair makes (repairUntilStopped), of a bucket that did not open and of a move
// to a recovered connection that failed: the first, then twice the one before it up to the cap,
// until an attempt leaves nothing to repair or the store is stopped. A connection event starts the
// waits over and makes an attempt at once (Rewatch). A listener started before its hub's grant
// carries this bucket picks the bucket up within the cap of the grant arriving, with no restart.
// Past the cap a denied listener asks 12 times an hour, for as long as it runs: each is one
// dropped request and one permissions violation in the server's log, and in the listener's own
// the `envoy nats async error` ERROR its connection writes for that violation
// (internal/bus/connect.go) and no line of the store's, since the store logs only the first
// failure (OpenKnownSessions) and a success after it (awaitOpened, attemptRepair).
const (
	knownBucketRetryFirst = time.Second
	knownBucketRetryMax   = 5 * time.Minute
)

// KnownSession is one record of the envoy_known_sessions bucket, keyed by session id: a session
// that registered within KnownSessionRetention, whether it is registered now or not. Its Topics
// are the topics the session's interest row stores (store.Interest.Topics), and its session
// consumer's filter holds each of them a consumer can filter on (bus.CanFilterOn,
// cmd/listener's sessionConsumerFilter), a topic no stream subject captures yet among them: such a
// topic matches no stored publish until a subject captures it, and the consumer delivers each one
// from then on. A record can still name a topic that filter's rule drops since it was written, the
// notice lane of a controller role its session no longer holds among them, which no write rewrites
// while the session is stopped, so a publish's count judges each record's topics by that rule
// (cmd/listener's recipientCounts, store.LaneHolders.Keeps).
//
// Beside those it holds the principal the session last registered as (Principal, with
// PrincipalRecorded), which a role claim that names the session as the one it replaces reads, and
// the handover passes and successor read that claim's record starts (cmd/listener's handover
// gate), and nothing else: not the client instance id in particular, which only a role claim's
// arbitration reads (cmd/listener/role_holder.go), and that reads the live session entry.
type KnownSession struct {
	SessionID    string   `json:"session_id"`
	Title        string   `json:"title"`
	Capabilities []string `json:"capabilities"`
	Topics       []string `json:"topics"`
	// LastSeen is when the record was last written, in unix milliseconds, as
	// SessionEntry.UpdatedAt is.
	LastSeen int64 `json:"last_seen"`
	// Principal is the principal of the credential the session last registered on
	// (cmd/listener's requestPrincipal), in the form that names the credential's kind and scope
	// beside the person or service (internal/ciphertoken's Caller.Principal and
	// IdentityPrincipal), and empty for a credential that proves none, the shared token and an
	// open /v1. The registration writes it (RecordRegistrationWithin), and every other write that
	// carries none keeps the one the bucket holds (RecordWithin, TouchWithin).
	Principal string `json:"principal,omitempty"`
	// PrincipalRecorded says Principal is a registration's, none included: every registration of
	// this build sets it, and every other write keeps it with the principal. A listener of an
	// earlier build reads a record with both fields unknown and writes one without them, so a
	// record such a listener rewrote reads as one whose principal nobody knows - not as one that
	// names none - until the session's next registration through this build, and the handover
	// gate refuses it.
	PrincipalRecorded bool `json:"principal_recorded,omitempty"`
}

// knownSessionKeys are KnownSession's JSON keys; any other key of a stored record is kept beside
// the record (KnownSessions.unknown).
var knownSessionKeys = store.JSONKeys(reflect.TypeFor[KnownSession]())

type KnownSessionsOption func(*knownSessionsOpts)

type knownSessionsOpts struct {
	replicas int
	log      *slog.Logger
	now      func() time.Time
	// clock arms the background repair's waits between attempts (repairUntilStopped): the wall
	// clock (clock.Real) unless a test sets a fake (withKnownSessionTimers, export_test.go).
	clock envoyclock.Clock
	// retryFirst and retryMax are the waits between the background repair's attempts,
	// knownBucketRetryFirst and knownBucketRetryMax unless a test shortens them
	// (withKnownSessionRetry, export_test.go).
	retryFirst time.Duration
	retryMax   time.Duration
	// openWait is the wait of each attempt's one request for the bucket (knownJetStream),
	// knownBucketOpenWait unless a test or a test build sets another (WithKnownSessionOpenWait).
	openWait time.Duration
	// serveWait is the wait of every bucket call after the open (openKnownBucket),
	// knownBucketServeWait unless a test sets it (WithKnownSessionServeWait).
	serveWait time.Duration
	// watch is what a test adds to the options the store's watcher is built with
	// (withKnownSessionWatch, export_test.go): a clock to move past the stale bound, or a short
	// scan idle timeout. No deployment sets it.
	watch []kvwatch.Option
}

// WithKnownSessionReplicas sets the copies the bucket is created with, as the deployment's replica
// count says (bus.EnsureKeyValue). The listener's keeper raises an existing bucket's copies
// (bus.ListenerBuckets).
func WithKnownSessionReplicas(n int) KnownSessionsOption {
	return func(o *knownSessionsOpts) { o.replicas = n }
}

// WithKnownSessionLogger sets the logger the store and its cache watcher write through. The
// listener passes its own, so their lines are JSON records with machine_id, as the session
// registry's are (WithSessionLogger).
func WithKnownSessionLogger(log *slog.Logger) KnownSessionsOption {
	return func(o *knownSessionsOpts) { o.log = log }
}

// WithKnownSessionClock sets the clock the store stamps each record's last_seen with and reads
// both the refresh age and the retention against; time.Now unless a test sets it. One clock drives
// all three, so a test that drives heartbeats through the listener's own write path controls the
// throttle with it. The cache watcher's stale bound is measured on its own clock (kvwatch.WithNow).
// The background repair's waits between attempts run on the store's timer clock instead, the wall
// clock unless a test sets a fake (withKnownSessionTimers).
func WithKnownSessionClock(now func() time.Time) KnownSessionsOption {
	return func(o *knownSessionsOpts) { o.now = now }
}

// WithKnownSessionOpenWait sets the wait of each attempt's one request for the bucket
// (openKnownBucket), knownBucketOpenWait unless a test or a test build sets another: a test whose
// user may not open the bucket shortens it to read the store that did not open without waiting out
// the production wait; a test whose rows need the bucket open sets the time left to its shared
// give-up (cmd/listener's untilGiveUp(t) in known_session_hook_test.go and send_state_test.go's
// openKnownSessionsOn), and cmd/listener/main.go passes storeRequestWait() for test builds (0 in
// every deployed build, which keeps 2 s). A d of zero or less keeps knownBucketOpenWait. No
// deployment sets it.
func WithKnownSessionOpenWait(d time.Duration) KnownSessionsOption {
	return func(o *knownSessionsOpts) {
		if d > 0 {
			o.openWait = d
		}
	}
}

// WithKnownSessionServeWait sets the wait every bucket call after the open gets, the JetStream
// MaxWait openKnownBucket gives the bucket's handle, knownBucketServeWait unless a test sets it: a
// test whose rows need each call answered sets the time left to its shared give-up, so a call the
// server answers late is not ended at 10 s. A d of zero or less keeps knownBucketServeWait. No
// deployment sets it.
func WithKnownSessionServeWait(d time.Duration) KnownSessionsOption {
	return func(o *knownSessionsOpts) {
		if d > 0 {
			o.serveWait = d
		}
	}
}

// KnownSessions is a cache-backed view of the envoy_known_sessions bucket: every session that
// registered through any listener within KnownSessionRetention, keyed by session id. A long-lived
// watcher (kvwatch) keeps the records in memory (kvwatch.Copy) with a subject index of their
// topics (store.TopicMatcher), so every read - one record by id, or the records whose topics match
// a published topic - answers from memory and makes no JetStream call. A publish counts its
// recipients per request against up to ~100,000 records, which neither a per-key Get nor a linear
// scan can serve.
//
// The store answers only while its copy can be served (Opened): once the watcher's first read of
// the bucket has delivered every record, and for as long as the copy follows the bucket or
// stopped following it no longer ago than the watcher's stale bound, two minutes
// (kvwatch.Watcher.Servable), the rule every cache of the listener answers by. Past that bound,
// and before the bucket opens, it answers no record and no match, so a publish leaves its counts
// out and a send to a session with no entry answers 404, as on a listener that has no bucket.
//
// A store whose bucket is not open is the degraded listener: one whose NATS user may not open the
// bucket keeps the store, which answers nothing and whose writes do nothing, and opens the bucket
// as soon as an attempt of its own succeeds (repairUntilStopped). A registration through it
// records no principal (AdmitRegistration and RecordRegistrationWithin answer
// ErrKnownSessionsUnavailable), which the registration route admits with a warning, and the claim
// route refuses every handover while it reads ErrKnownSessionsUnavailable. A nil *KnownSessions
// answers nothing and writes nothing too, and answers every write nil, a registration's included,
// for a listener that could not build a JetStream context at all and for a test that builds the
// handlers without a store, so every method here is safe on a nil receiver and no call site
// carries a nil check.
type KnownSessions struct {
	now func() time.Time
	// clock arms the background repair's waits between attempts; nil, as in a store built from a
	// struct literal, is the wall clock (repairUntilStopped).
	clock envoyclock.Clock
	log   *slog.Logger
	// replicas is the copies the bucket is created with, kept for the attempts that follow a
	// bucket that did not open, openWait the wait of each attempt's request for the bucket, and
	// serveWait the wait of every bucket call through the handle an attempt opens; retryFirst and
	// retryMax are the waits between the attempts, and watchOptions what a test adds to the
	// watcher's options. chunkBarrierWait bounds how long collectChunks waits for the copy to catch
	// up with the bucket's stream; zero uses kvchunk.WriteBound, and only tests set it.
	replicas         int
	openWait         time.Duration
	serveWait        time.Duration
	retryFirst       time.Duration
	retryMax         time.Duration
	watchOptions     []kvwatch.Option
	chunkBarrierWait time.Duration

	// mu guards records, chunks, markers, topics and unknown, which are kept in step: every record
	// the copy stores or removes for the bucket's sake is indexed or unindexed, and its unknown keys
	// kept or dropped, through its rows (newKnownSessions) and the write-through (writeRecord), and
	// the sweep removes from records, topics and unknown alike. chunks is the copy of the bucket's
	// chunks (kvchunk.Chunks), fed and swept by the same reads as records: the copy joins a record
	// stored in chunks from it, and the sweep collects from it the chunks no record names. markers
	// is the chunk keys the watcher delivered as removed, which the marker pass purges
	// (purgeChunkMarkers).
	mu      sync.RWMutex
	records kvwatch.Copy[knownRow]
	chunks  *kvchunk.Chunks
	markers *kvchunk.Markers
	topics  *store.TopicMatcher
	// unknown holds the JSON of every key a record the copy holds carries that KnownSession does
	// not name - a field a newer build writes - for each record that carries one, by session id.
	// writeWithin writes them back beside the known fields (store.EncodeKeeping), so a rewrite
	// through this build (RecordWithin, TouchWithin) keeps them while pods of two builds take
	// turns writing one session's record during a roll, as a registration keeps a newer build's
	// keys of its session entry (SessionEntry.unknown). They are kept here rather than in a field
	// of KnownSession because nearly no record carries any: a field would widen every slot of the
	// copy's map by 8 bytes, 1 MiB over the 100,000 records
	// TestKnownSessionsMemoryForAHundredThousandRecords holds. A value is never modified once
	// decoded, so a write may carry it as it stands.
	unknown map[string]map[string]json.RawMessage
	// markerPurgeFailed is set once a marker pass that failed has been logged, so a NATS user
	// without STREAM.PURGE on the bucket says so once per process rather than every pass, and
	// cleared by a pass that purged.
	markerPurgeFailed atomic.Bool

	// openMu guards conn, watcher, asked and covered. The watcher is installed when the bucket
	// opens, which is at OpenKnownSessions for a listener whose user may open it and at a later
	// attempt for one whose grant arrives while it runs.
	openMu sync.RWMutex
	// conn is the connection the bucket is opened on, the one the store was opened with until a
	// connection event moves the store to another (Rewatch).
	conn *nats.Conn
	// watcher feeds the records from the bucket and holds the handle the store writes through,
	// nil until the bucket opens.
	watcher *kvwatch.Watcher
	// asked counts the moves the listener has asked for, one per connection event (Rewatch), and
	// covered is the count the last attempt that succeeded carried out. They are counted rather
	// than compared as connections because nats.go reconnects in place: the connection such an
	// event hands back is the one the watcher is already on, and its subscriptions are gone all
	// the same. covered < asked is a store whose watcher and write handle are on a connection the
	// listener has left, which is what the background repair repairs and what a move that
	// succeeded takes away from it.
	asked   uint64
	covered uint64

	// repairMu serializes the attempts to repair the store, a reconnect hook's own (Rewatch) and
	// the background retry's, so the watcher is never moved by two callers at once; and it guards
	// repairing and moveFailed. Exactly one retry runs, or none: it is armed only under this lock
	// and only while none runs (armRepair), and only the goroutine itself retires it, in the same
	// hold as the attempt that found nothing left to repair. It is a ctxlock.Mutex so that a
	// reconnect hook's run waits for it only while the run lasts (LockContext): the retry holds it
	// through an attempt whose request takes no context, and on a connection that dropped with that
	// request unanswered the attempt waits out the request's own bound, which would hold every other
	// hook of the run behind it (TestTheHooksMoveDoesNotWaitOutTheRetrysAttempt).
	repairMu  ctxlock.Mutex
	repairing bool
	// moveFailed is set by a move to a recovered connection that failed and cleared by the next
	// that succeeds, whichever caller makes it, which is the move that logs the store back
	// (attemptRepair).
	moveFailed bool

	// wake makes the retry attempt at once, from its first wait again, after a connection event
	// that found no bucket open (Rewatch), as the legion agent registry's retry is woken
	// (cmd/listener/legion_agents.go).
	wake chan struct{}
	// stopped ends the sweep goroutine and the background repair; stopOnce closes it once,
	// whichever of StopWatch and EndWatch comes first.
	stopped  chan struct{}
	stopOnce sync.Once
}

// newKnownSessions is a store with no bucket open yet: no watcher, an empty copy and index, and
// the background goroutines not started.
func newKnownSessions(conn *nats.Conn, opts knownSessionsOpts) *KnownSessions {
	s := &KnownSessions{
		now:          opts.now,
		clock:        opts.clock,
		log:          opts.log,
		replicas:     opts.replicas,
		openWait:     opts.openWait,
		serveWait:    opts.serveWait,
		retryFirst:   opts.retryFirst,
		retryMax:     opts.retryMax,
		watchOptions: opts.watch,
		topics:       store.NewTopicMatcher(),
		chunks:       kvchunk.NewChunks(opts.now),
		markers:      kvchunk.NewMarkers(),
		conn:         conn,
		wake:         make(chan struct{}, 1),
		stopped:      make(chan struct{}),
	}
	s.records = kvwatch.NewCopy(kvwatch.Rows[knownRow]{
		Decode: s.decodeKnownLocked,
		Stored: func(key string, row knownRow) { s.topics.Set(key, row.Topics) },
		Removed: func(key string, _ knownRow) {
			s.topics.Remove(key)
			delete(s.unknown, key)
		},
	})
	return s
}

// keepUnknown records unknown as the keys this build does not name of the record the copy holds
// for key, none when it is nil. The caller holds mu.
func (s *KnownSessions) keepUnknown(key string, unknown map[string]json.RawMessage) {
	if unknown == nil {
		delete(s.unknown, key)
		return
	}
	if s.unknown == nil {
		s.unknown = map[string]map[string]json.RawMessage{}
	}
	s.unknown[key] = unknown
}

// OpenKnownSessions opens the envoy_known_sessions bucket, creating it with a 30-day TTL
// (KnownSessionRetention) on file storage, and starts the watcher that keeps its records in
// memory and the sweep that gives back the memory of the records that aged out.
//
// A bucket that does not open - a listener whose NATS user may not open it, on a hub whose grant
// does not carry the bucket - is no error and stops no start: the store is returned, logs the one
// WARN below, answers no record and writes nothing, and goes on attempting the bucket in the
// background until one succeeds (repairUntilStopped), at once after each connection event
// (Rewatch). The error is the JetStream context's alone, which leaves no store to open anything
// with; the caller then runs on a nil *KnownSessions, which answers as this store does and never
// opens. ctx bounds the first attempt, the one the start waits on (openKnownBucket).
func OpenKnownSessions(ctx context.Context, conn *nats.Conn, options ...KnownSessionsOption) (*KnownSessions, error) {
	opts := knownSessionsOpts{
		replicas:   1,
		now:        time.Now,
		retryFirst: knownBucketRetryFirst,
		retryMax:   knownBucketRetryMax,
		openWait:   knownBucketOpenWait,
		serveWait:  knownBucketServeWait,
	}
	for _, o := range options {
		o(&opts)
	}
	// A connection that gives no JetStream context can open nothing, now or later. It is this
	// function's one error, read here so the caller is answered it rather than meeting it on
	// every attempt; each attempt builds a context of its own, on the connection it runs against.
	if _, err := knownJetStream(conn, opts.openWait); err != nil {
		return nil, err
	}
	s := newKnownSessions(conn, opts)
	kv, err := openKnownBucket(ctx, conn, opts.replicas, opts.openWait, opts.serveWait)
	if err != nil {
		s.logger().Warn("the known-session bucket is not open; this listener answers no session's 30-day record and writes none until an attempt of its own opens the bucket",
			slog.String("bucket", bus.KnownSessionBucket), slog.String("error", err.Error()))
		s.armRepair()
	} else {
		s.startWatch(kv)
	}
	go s.sweepUntilStopped()
	return s, nil
}

// openKnownBucket makes one attempt to open the bucket on conn, creating it with the retention
// and the copies the deployment asks for when it is not there.
//
// The attempt asks for the bucket with one request first, waiting openWait (knownBucketOpenWait
// unless a test or a test build set another, WithKnownSessionOpenWait), and only a bucket the
// server says it does not hold goes through bus.EnsureKeyValue's create. That function sends a
// lookup the server leaves unanswered again until ctx ends or the start's hang guard
// passes (its sentAgain), and reads a refusal only on a connection a bus.Client owns, so a user
// whose grant does not carry the bucket would cost an attempt that whole wait rather than one
// send; the one request costs a denied attempt what it costs, the wait, and a granted one an
// answer. A create the server answers only at the bucket's first leader election is waited for
// the same way, so an election slower than a few of these 2 s sends opens the bucket on this
// attempt rather than leaving the store to write nothing until a retry does.
//
// The handle it returns is opened on a context waiting serveWait (knownBucketServeWait, the wait
// every other store of the listener gives its bucket calls, unless a test set another,
// WithKnownSessionServeWait), since the store's writes and its cache watcher go through that
// handle and must not give up on a cluster that is merely slow: a write is bounded by its caller's
// own context (RecordWithin, bus.BoundedOn), and the open's short wait is for the attempt a start
// waits on, not for the work that follows it.
func openKnownBucket(ctx context.Context, conn *nats.Conn, replicas int, openWait, serveWait time.Duration) (bus.KeyValue, error) {
	opening, err := knownJetStream(conn, openWait)
	if err != nil {
		return bus.KeyValue{}, err
	}
	if _, err := opening.KeyValue(bus.KnownSessionBucket); errors.Is(err, nats.ErrBucketNotFound) {
		if _, err := bus.EnsureKeyValue(ctx, conn, opening, &nats.KeyValueConfig{
			Bucket:   bus.KnownSessionBucket,
			TTL:      KnownSessionRetention,
			Replicas: replicas,
			Storage:  nats.FileStorage,
		}); err != nil {
			return bus.KeyValue{}, err
		}
	} else if err != nil {
		return bus.KeyValue{}, err
	}
	serving, err := conn.JetStream(nats.MaxWait(serveWait))
	if err != nil {
		return bus.KeyValue{}, err
	}
	return bus.OpenKeyValue(ctx, conn, serving, bus.KnownSessionBucket)
}

// startWatch installs the watcher of the bucket kv is a handle on, and starts it: the watcher
// fills the records in the background, as the session registry's does, since a synchronous read
// of every key blocks for seconds when the bucket's leader is remote. A store already stopped
// installs nothing, so a bucket that opens during a shutdown leaves no watcher behind: StopWatch
// and EndWatch take openMu to read the watcher, so one installed here is theirs to stop and one
// installed after them is not installed at all.
//
// A read whose scan timed out completes nothing, so it leaves the store not open (Opened), and the
// watcher reads the bucket again itself (kvwatch.Watcher.readAgainLater): no rescan of the
// store's own is needed for a scan that stalled.
func (s *KnownSessions) startWatch(kv bus.KeyValue) {
	s.openMu.Lock()
	defer s.openMu.Unlock()
	select {
	case <-s.stopped:
		return
	default:
	}
	options := append([]kvwatch.Option{kvwatch.WithLogger(s.log)}, s.watchOptions...)
	s.watcher = kvwatch.New("known session store", kv, knownCache{s}, options...)
	s.watcher.Start()
}

// repairResult is what one attempt to repair the store left behind (attemptRepair).
type repairResult int

const (
	// repairNothing is an attempt that found the store current already: its bucket is open and
	// its watcher is on the connection the store holds now, because the move a connection event
	// asked for was made by whoever got there first. It is what ends the background retry.
	repairNothing repairResult = iota
	// repairOpened is an attempt that opened a bucket that had never opened, and installed its
	// watcher.
	repairOpened
	// repairMoved is an attempt that moved the watcher, and the handle the store writes through,
	// to the connection the store holds now.
	repairMoved
)

// repairUntilStopped is the store's one background repair: it attempts the store again, waiting
// retryFirst and then twice the wait before it up to retryMax, until an attempt finds nothing
// left to repair or the store is stopped. An attempt that repaired something starts the waits
// over, so a move that fails after a long denial is not left waiting out the cap, and so does a
// connection event that found no bucket open (wake), which is attempted at once.
//
// It repairs both of the states the store can be left in - a bucket that never opened, and a
// watcher a failed move left on a connection the listener has left - because they are one
// repair, make the store current on the connection it holds now, and because one loop is what
// makes two of them impossible: it is armed only under repairMu and only while none runs
// (armRepair), and only this goroutine retires it. A second connection event while it runs is
// another move for the attempt it is already making or for the next one, not a retry of its own,
// and a stop ends it wherever it is.
//
// The store repairs a failed move itself, in this loop and nowhere else: it is kept out of the
// listener's self-health rebuild, so this loop is the whole repair.
//
// It goes on past the attempt that repaired the store rather than ending there, so a move asked
// for while that attempt ran - whose connection the attempt never saw - is repaired too. The
// attempt after it finds nothing to repair and ends the retry.
//
// A bucket that opens is not the end of it: the watcher it installs fills the records in the
// background, and until it has, the store answers for none of the sessions the bucket knows, so
// the open is reported only once the copy has become servable (awaitOpened). That wait runs on a
// goroutine of its own, never in this loop, which makes its next attempt after its first wait, as
// after any repair. The first read can last as long as the repair of a failed move: a disconnect
// during it completes nothing and wakes no waiter (kvwatch.Watcher.Disconnected), and nats.go
// keeps the watcher's subscription open, so no end of the watcher ends the wait either. A loop
// blocked in that wait would stay armed while it repaired nothing, so the move of the reconnect
// after that disconnect, when it failed, would arm no retry (armRepair), and the store would stay
// off the bucket until the next connection event. The next attempt instead moves the watcher such
// a move left behind, or finds nothing and retires the retry, and a move that fails after that
// arms a fresh one; a watch that ends before its first read completes arms one too (awaitOpened).
// The bucket opens once, so at most one such wait runs per store, and it ends at the stop.
//
// The only lines it writes are the repairs (awaitOpened, attemptRepair), and none for an attempt
// that failed: the first failure is logged where it happened (OpenKnownSessions, and the
// listener's reconnect hook), and a line per attempt would be one every five minutes for the life
// of a listener whose grant never arrives. The connection still logs each attempt the server
// refuses, as one `envoy nats async error` at ERROR for the permissions violation
// (internal/bus/connect.go); this loop writes nothing beside it.
func (s *KnownSessions) repairUntilStopped() {
	clk := cmp.Or[envoyclock.Clock](s.clock, envoyclock.Real())
	for wait := s.retryFirst; ; {
		timer := clk.NewTimer(wait)
		select {
		case <-s.stopped:
			timer.Stop()
			s.retireRepair()
			return
		case <-s.wake:
			timer.Stop()
			wait = s.retryFirst
		case <-timer.C():
		}
		result, err := s.retryRepair()
		if err != nil {
			wait = min(2*wait, s.retryMax)
			continue
		}
		wait = s.retryFirst
		switch result {
		case repairNothing:
			return
		case repairOpened:
			go s.awaitOpened()
		case repairMoved:
		}
	}
}

// retryRepair is the background retry's attempt (attemptRepair), which retires the retry when it
// found nothing left to repair. The retirement is made in the same hold as that reading, so no
// second retry is armed between this goroutine's last attempt and its end, and no attempt of
// another caller's lands between them either. The attempt runs until the store stops
// (untilStopped), so a stop ends an open that waits on the cluster (bus.EnsureKeyValue).
func (s *KnownSessions) retryRepair() (repairResult, error) {
	s.repairMu.Lock()
	defer s.repairMu.Unlock()
	ctx, cancel := s.untilStopped()
	defer cancel()
	result, err := s.attemptRepair(ctx)
	if err == nil && result == repairNothing {
		s.repairing = false
	}
	return result, err
}

// repairOnce is one attempt a caller of its own makes, the reconnect hook's move (Rewatch), which
// waits on nothing past ctx, the hook's run. It leaves the retry as it found it: a caller that
// fails arms one (armRepair), and one that succeeds leaves the running retry to find at its next
// attempt that there is nothing left to repair, which is where a retry is retired. Its wait for
// repairMu ends with ctx too (repairMu's LockContext), since the retry holds that lock through an
// attempt of its own.
func (s *KnownSessions) repairOnce(ctx context.Context) (repairResult, error) {
	if err := s.repairMu.LockContext(ctx); err != nil {
		return repairNothing, err
	}
	defer s.repairMu.Unlock()
	return s.attemptRepair(ctx)
}

// attemptRepair makes one attempt to make the store current on the connection it holds now: it
// opens the bucket while that has never opened, and otherwise moves the watcher and the handle
// the store writes through to that connection, while a move is owed (covered, asked) or the
// watcher has ended without one (kvwatch.Watcher.Err), which the listener's self-health rebuild
// repairs for every other cache and nothing repairs for this one. Callers hold repairMu, so the
// connection it reads is the one the store holds for the whole attempt and no other attempt is
// moving the watcher meanwhile: the watcher cannot be put back onto a connection the store has
// already left.
//
// A move that succeeds after one that failed says so in one line, whichever caller makes it: the
// background retry, or the next connection event's own move (Rewatch). The line is the store's
// report that it is back, so it is written for every such repair and only for one: a move that
// follows a connection event with nothing failed before it is the ordinary path, and says nothing.
func (s *KnownSessions) attemptRepair(ctx context.Context) (repairResult, error) {
	s.openMu.RLock()
	conn, watcher, asked, covered := s.conn, s.watcher, s.asked, s.covered
	s.openMu.RUnlock()
	switch {
	case watcher == nil:
		kv, err := openKnownBucket(ctx, conn, s.replicas, s.openWait, s.serveWait)
		if err != nil {
			return repairNothing, err
		}
		s.startWatch(kv)
		s.cover(asked)
		return repairOpened, nil
	case covered < asked || watcher.Err() != nil:
		if err := watcher.Rewatch(ctx, conn); err != nil {
			s.moveFailed = true
			return repairNothing, err
		}
		s.cover(asked)
		if s.moveFailed {
			s.moveFailed = false
			s.logger().Info("the known-session cache is back on this listener's NATS connection; it answers its records and a publish's recipient count from the bucket again once its read of it completes",
				slog.String("bucket", bus.KnownSessionBucket))
		}
		return repairMoved, nil
	default:
		return repairNothing, nil
	}
}

// cover records that the attempt that just succeeded carried out every move asked for up to
// asked, the count it read before it began. A move asked for while it ran is not among them: it
// names the connection that attempt never read, so the attempt after it makes that one.
func (s *KnownSessions) cover(asked uint64) {
	s.openMu.Lock()
	if asked > s.covered {
		s.covered = asked
	}
	s.openMu.Unlock()
}

// armRepair starts the background repair unless one runs already or the store has stopped. A
// store that stopped repairs nothing: its watcher is retired and startWatch installs none.
func (s *KnownSessions) armRepair() {
	s.repairMu.Lock()
	defer s.repairMu.Unlock()
	s.armRepairLocked()
}

// armRepairWithin is armRepair for a reconnect hook's run, whose wait for repairMu ends with ctx
// (LockContext). A run that ends first arms nothing: its connection is gone, the run is superseded
// and leaves the hooks due, and the run the next connection event brings asks again (Rewatch).
func (s *KnownSessions) armRepairWithin(ctx context.Context) {
	if s.repairMu.LockContext(ctx) != nil {
		return
	}
	defer s.repairMu.Unlock()
	s.armRepairLocked()
}

// armRepairLocked is armRepair's step, for a caller holding repairMu.
func (s *KnownSessions) armRepairLocked() {
	if s.repairing {
		return
	}
	select {
	case <-s.stopped:
		return
	default:
	}
	s.repairing = true
	go s.repairUntilStopped()
}

// retireRepair records that no background repair runs, for the goroutine that ended at the stop.
// A repair armed beside it is refused by the same stop (armRepair).
func (s *KnownSessions) retireRepair() {
	s.repairMu.Lock()
	s.repairing = false
	s.repairMu.Unlock()
}

// awaitOpened waits for the watcher an attempt installed to complete its first read, the state
// Opened reports, and logs the one line that says the store reads and writes the bucket from now
// on. Until that read the store answers for none of the sessions the bucket knows: the listener's
// start gates exactly this hazard with WaitForCacheReady before it serves, and nothing gates the
// attempt that opens the bucket later. The line is written after the wait, so it means what it
// says.
//
// The background retry runs it on a goroutine of its own once an attempt has opened the bucket
// (repairUntilStopped), and never waits on it, because the read it waits for can wait on that
// retry: a disconnect during the first read completes nothing, and the read that completes then
// is the one a move installs, the reconnect's own or, once that failed, the retry's. It waits
// until a read of the watcher completes, whichever move installed it, or until the store stops
// (untilStopped). The bucket opens once, so a store waits here once at most.
func (s *KnownSessions) awaitOpened() {
	watcher := s.watch()
	if watcher == nil {
		// The store stopped while the attempt ran, so startWatch installed nothing.
		return
	}
	ctx, cancel := s.untilStopped()
	defer cancel()
	if err := watcher.WaitComplete(ctx); err != nil {
		// The store stopped, or the watch ended before it had read the bucket. Opened stays false,
		// which leaves a publish's count out rather than answering it from a cache that holds part
		// of it. The retry went on without this wait and may have retired before the watch ended,
		// so a watch that ended arms it again, and its next attempt moves the watcher that ended
		// (attemptRepair); after a stop it arms nothing (armRepair).
		s.armRepair()
		return
	}
	s.logger().Info("the known-session bucket is open; this listener writes and reads the 30-day records from now on",
		slog.String("bucket", bus.KnownSessionBucket))
}

// untilStopped is a context that ends when the store does, for a background wait that must not
// outlive a shutdown, and its cancel, which the waiter calls once it is done. Its goroutine ends
// with either.
func (s *KnownSessions) untilStopped() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-s.stopped:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// watch is the store's watcher, or nil while its bucket is not open. A nil store has none either,
// so one read of this covers both.
func (s *KnownSessions) watch() *kvwatch.Watcher {
	if s == nil {
		return nil
	}
	s.openMu.RLock()
	defer s.openMu.RUnlock()
	return s.watcher
}

// Opened reports whether the store answers: its bucket is open and its copy can be served
// (kvwatch.Watcher.Servable). A copy can be served once the watcher's first read of the bucket has
// delivered every record, and for as long as it follows the bucket or stopped following it - a
// disconnect, a move to a recovered connection that failed - no longer ago than the watcher's
// stale bound, two minutes, the rule every cache of the listener answers by. A store whose NATS
// user may not open the bucket answers false until an attempt of its own opens it and that read
// completes, and a nil store for good.
//
// Get and MatchEach answer nothing while this is false, so a caller whose answer would mean
// something narrower than it names - a publish's recipient count, which these records are half of
// - reads this and leaves that answer out instead of sending the live sessions alone, and a send
// to a session with no entry answers 404 as it does on a listener with no bucket.
//
// The completed read is half of this on purpose. A bucket is opened in one request and read in a
// pass over every key it holds, and between the two the store holds no record of a session the
// bucket knows: a send would be refused `404 no live session` for a session Envoy does know, and a
// publish would count its recipients low, which are the two failures this store exists to remove.
// A scan that timed out completes nothing, and neither does one a disconnect overlapped, so the
// store reports itself open only once a read has delivered every record.
func (s *KnownSessions) Opened() bool {
	watcher := s.watch()
	return watcher != nil && watcher.Servable() == nil
}

// logger is the logger WithKnownSessionLogger set, or the default one.
func (s *KnownSessions) logger() *slog.Logger {
	if s.log == nil {
		return slog.Default()
	}
	return s.log
}

// Get returns sessionID's record, and whether the store holds one that has not aged out of
// KnownSessionRetention while it answers at all (Opened). It reads memory alone and makes no
// bucket call, so a caller on a request path pays nothing for it; a record past the retention
// answers as no record, whether or not the sweep has dropped it yet.
func (s *KnownSessions) Get(sessionID string) (KnownSession, bool) {
	if !s.Opened() {
		return KnownSession{}, false
	}
	row, ok := s.cached(sessionID)
	return row.KnownSession, ok
}

// cached is the row the copy holds for sessionID within the retention, whether or not the store
// answers (cachedKeeping, without the keys it keeps): the record Get answers and the one a clean
// stop rewrites (TouchWithin). Callers hold no lock.
func (s *KnownSessions) cached(sessionID string) (knownRow, bool) {
	row, _, ok := s.cachedKeeping(sessionID)
	return row, ok
}

// cachedKeeping is the row the copy holds for sessionID within the retention, whether or not the
// store answers, with the keys of its record this build does not name (unknown): what a write
// (writeWithin) compares against for its throttle, replaces, deleting the chunks of its layout
// that no other record names (ownLayout), and carries those keys onto the record it writes.
// Callers hold no lock.
func (s *KnownSessions) cachedKeeping(sessionID string) (knownRow, map[string]json.RawMessage, bool) {
	cutoff := s.cutoff()
	s.mu.RLock()
	defer s.mu.RUnlock()
	row, ok := s.records.Get(sessionID)
	if !ok || row.LastSeen < cutoff {
		return knownRow{}, nil, false
	}
	return row, s.unknown[sessionID], true
}

// MatchEach calls visit with each record whose topics match topic (routing.Match's rules), once
// per record and in no order, looked up in the store's subject index, while the store answers at
// all (Opened). A record past the retention is left out, as Get leaves it out. visit runs under
// the store's read lock, so it must not call back into the store or block. A publish's recipient
// count reads the store this way, the only read of the matching records there is: it holds a set
// of the session ids it has counted either way, so a list and a sort of the records would be work
// it threw away.
func (s *KnownSessions) MatchEach(topic string, visit func(KnownSession)) {
	if !s.Opened() {
		return
	}
	s.eachMatch(topic, visit)
}

// eachMatch is MatchEach over the copy, whether or not the store answers.
func (s *KnownSessions) eachMatch(topic string, visit func(KnownSession)) {
	cutoff := s.cutoff()
	s.mu.RLock()
	defer s.mu.RUnlock()
	s.topics.Match(topic, func(key string) {
		if row, ok := s.records.Get(key); ok && row.LastSeen >= cutoff {
			visit(row.KnownSession)
		}
	})
}

// RecordWithin writes record, stamped with the store's clock, its bucket write waiting no longer
// than ctx, nor past the loss of the connection it goes out on (bus.BoundedOn): an HTTP route
// passes its request's own context. A record whose content equals the one the store holds is not
// written while that one is younger than
// KnownSessionRefreshAge, so a session's 90-second heartbeat costs one write per refresh age
// rather than one per heartbeat. What that skip compares is this listener's own copy of the record
// (cachedKeeping), never the bucket: the record as this listener's watcher last delivered it, or
// as this listener's own write left it (store.Registry.UpsertWithin, by contrast, reads the stored
// row). A record another listener wrote is therefore compared as this listener's watcher last
// delivered it: the throttle holds across every listener that serves the session once each one's
// watcher has delivered the others' writes, and a write made before that compares an older copy,
// which costs at most one write of a record the bucket already holds.
//
// RecordWithin ignores the record's Principal and PrincipalRecorded, and writes the ones the
// bucket holds: the routes that write here - an interest change, a role claim's narrowing of the
// session it took the role from - are no registration and know no principal, which is a
// registration's alone to write, fenced on its admission (RecordRegistrationWithin). A write that
// keeps the stored principal reads the record from the bucket's stream leader and writes over that
// very revision (a compare-and-swap), so a registration another listener wrote a moment before -
// which this listener's copy may not hold yet - is never written back over with the principal it
// replaced; a write another one beat reads the leader again, up to knownKeepAttempts times. A
// leader read that did not answer writes nothing and is the error: the principal this listener's
// copy names can be one a later registration replaced, and no write may put it back.
//
// A record whose encoding is past one NATS message is written in chunks and a manifest naming
// them (kvchunk.Write), and the chunks of the record it replaces, as this listener's copy holds
// it, are deleted once it lands; the store's sweep collects what a write that stopped part way
// left (collectChunks). That copy, not the bucket stream's leader, decides the delete:
// internal/bus/kv_leader_read.go names it among the deletes a copy decides, and why it is safe.
//
// A store whose bucket is not open writes nothing and answers nil, as a nil store does: its
// reads answer no record either, so nothing it could write would be read.
func (s *KnownSessions) RecordWithin(ctx context.Context, record KnownSession) error {
	return s.writeWithin(ctx, record, true, nil)
}

// writeWithin is the write every one of this store's write paths makes. throttled is
// RecordWithin's skip of an unchanged record younger than the refresh age; TouchWithin passes
// false, since a clean stop is one write per session lifetime and the whole point of it is to move
// last_seen. admission is a registration's (RecordRegistrationWithin), whose write is fenced on
// it and records the record's principal; every other write passes nil, a write that keeps the
// stored principal: the principal the bucket holds, whatever principal the record carries
// (RecordWithin, TouchWithin), so no write but a registration's ever writes a principal.
//
// A write that keeps the stored principal skips an unchanged record on this listener's copy
// alone, since it changes no principal. A registration's skip is confirmed by its admission,
// which found the record naming its principal at the bucket's leader (Admission), and by one more
// leader read that finds the record still at the admission's revision (leaderAt): the copy can
// be behind a registration of the session as another principal through another listener, made
// before the admission or after it, and skipping on it alone would answer the registration as
// recorded while that principal stands as the one the session last registered as. That costs each
// heartbeat the copy throttles one leader read. A skip the leader does not confirm, or does not
// answer for, is the registration's compare-and-swap write instead.
//
// A registration's write is one compare-and-swap at its admission's revision: a write another one
// beat writes nothing and is ErrPrincipalUnrecorded and ErrRecordWrittenSince
// (RecordRegistrationWithin). A write that keeps the stored principal reads the record from the
// bucket's leader, writes the principal the leader holds over that very revision, and reads the
// leader again after a write another one beat, up to knownKeepAttempts times.
//
// It answers nil for a record written, a skip, a store whose bucket is not open and a record that
// names no session, so a nil answer is no promise of a record; and otherwise the write's failure.
// RecordRegistrationWithin says what a registration's failure is read as, and cmd/listener's
// answerRegistration how the registration route answers it. A subscription change (RecordWithin)
// and a clean stop (TouchWithin) each answer whatever the write did, and the error is for the call
// site's WARN.
func (s *KnownSessions) writeWithin(ctx context.Context, record KnownSession, throttled bool, admission *Admission) error {
	watcher := s.watch()
	if watcher == nil || record.SessionID == "" {
		return nil
	}
	now := s.now()
	// The keys this write carries that this build does not know - a newer build's fields
	// (unknown) - come from this listener's copy of the record (cachedKeeping), while the revision
	// the write lands at is not the copy's: it is the admission's, or the one the bucket's leader
	// answered. A copy behind another listener's write that added such keys carries none of them,
	// and this write drops them. A record the copy does not hold yet carries none, as in the
	// throttle below.
	held, unknown, holds := s.cachedKeeping(record.SessionID)
	if admission == nil && holds {
		record.Principal, record.PrincipalRecorded = held.Principal, held.PrincipalRecorded
	}
	record.LastSeen = now.UnixMilli()
	buf, err := store.EncodeKeeping(record, unknown)
	if err != nil {
		return err
	}
	if throttled && holds && now.UnixMilli()-held.LastSeen < KnownSessionRefreshAge.Milliseconds() {
		// What the skip asks is whether this write would store the record already there, so it
		// compares the two encodings rather than the fields one by one: a field added to
		// KnownSession, and the difference between a null and an empty list, are then covered by
		// the encoding itself. The stored record is stamped with this write's last_seen, the one
		// field a write of unchanged content would move.
		unchanged := held.KnownSession
		unchanged.LastSeen = record.LastSeen
		stored, err := store.EncodeKeeping(unchanged, unknown)
		if err != nil {
			return err
		}
		if bytes.Equal(buf, stored) && (admission == nil || (admission.holds && s.leaderAt(ctx, watcher, record.SessionID, admission.revision))) {
			return nil
		}
	}
	kv, epoch := watcher.Handle()
	if admission != nil {
		written, err := s.writeRecord(ctx, watcher, kv, epoch, record, buf, unknown, held.stored(), func(value []byte) (uint64, error) {
			return kv.Update(record.SessionID, value, admission.revision)
		})
		if err != nil {
			return err
		}
		if !written.Stored {
			// The message names no principal: the route answers it to the registering caller.
			return fmt.Errorf("%w: %w (session %s, revision %d), and nothing is written over it, so register again", ErrPrincipalUnrecorded, ErrRecordWrittenSince, record.SessionID, admission.revision)
		}
		return nil
	}
	for attempt := 1; ; attempt++ {
		stored, err := kv.ReadFromLeader(ctx, record.SessionID)
		if err != nil {
			return fmt.Errorf("session: keep the principal of the known-session record of %s: %w", record.SessionID, err)
		}
		record.Principal, record.PrincipalRecorded = leaderPrincipal(stored)
		if buf, err = store.EncodeKeeping(record, unknown); err != nil {
			return err
		}
		head := func(value []byte) (uint64, error) {
			if stored.Kind == bus.LeaderAbsent {
				return kv.Create(record.SessionID, value)
			}
			return kv.Update(record.SessionID, value, stored.Revision)
		}
		written, err := s.writeRecord(ctx, watcher, kv, epoch, record, buf, unknown, held.stored(), head)
		if err != nil {
			return err
		}
		if written.Stored {
			return nil
		}
		// Another write of the record landed between the leader read and this write.
		if attempt == knownKeepAttempts {
			return fmt.Errorf("session: the known-session record of %s was written by another write before each of %d writes over the revision the bucket's leader held", record.SessionID, knownKeepAttempts)
		}
	}
}

// writeRecord writes record, encoded as buf, under its session id through kv with head, the write
// of the record's head - a compare-and-swap, or a put (kvchunk.Write) - and replaced the layout of
// the record head replaces, and puts a record the bucket stored in the copy, with unknown, the
// keys of it this build does not name that buf carries (store.EncodeKeeping). A head the bucket
// refused as a compare-and-swap another write beat stores nothing, and is Written.Stored false
// with no error.
func (s *KnownSessions) writeRecord(ctx context.Context, watcher *kvwatch.Watcher, kv bus.KeyValue, epoch uint64, record KnownSession, buf []byte,
	unknown map[string]json.RawMessage, replaced kvchunk.Layout, head func(value []byte) (uint64, error)) (kvchunk.Written, error) {
	// A chunked record's manifest carries the record with the topics it can fit in place of its
	// full list (store.ChunkedRecordView), which a listener of an earlier build reads as this
	// session: such a listener does not join chunks, and would otherwise know nothing of a
	// session whose topics outgrew one message.
	view := func(room int) ([]byte, error) {
		return store.ChunkedRecordView(room, record.Topics, func(topics []string) ([]byte, error) {
			seen := record
			seen.Topics = topics
			return json.Marshal(seen)
		})
	}
	written, err := kvchunk.Write(ctx, kv, record.SessionID, buf, view, s.ownLayout(record.SessionID, replaced), head, s.now, s.logger(), knownRecord)
	if err != nil || !written.Stored {
		return written, err
	}
	// Write through, as the session registry's Put does: the next heartbeat then finds this
	// record whether or not the watcher has delivered it back yet, so the throttle holds from the
	// first write rather than from the first watch event. The copy takes it behind its revision
	// fence (kvwatch.Copy.Put): while this write was in flight the watcher can have applied a
	// newer revision another listener wrote - a re-registration of the same session through that
	// listener - and putting this record back over it would answer the older one until the next
	// write of the key. A write through a handle on a bucket since recreated is dropped there too.
	// A record the copy takes holds the keys this write carried.
	s.mu.Lock()
	if s.records.Put(watcher, epoch, record.SessionID, newKnownRow(record, written.Layout), written.Revision) == kvwatch.Applied {
		s.keepUnknown(record.SessionID, unknown)
	}
	s.mu.Unlock()
	return written, nil
}

// knownKeepAttempts bounds the writes over the revision the bucket's leader held that a write which
// keeps the stored principal makes (writeWithin) when another write of the record lands between
// each one's read of the leader and its own write.
const knownKeepAttempts = 3

// TouchWithin moves sessionID's record to now, keeping its content, which is what a clean stop
// writes: the session stopped, and a publish must still count it as a recipient of the topics it
// followed. Its principal is the one the bucket holds, as RecordWithin keeps it. A session the
// store holds no record of writes nothing, since a stop carries no topics of its own to record.
//
// The write is made whatever the refresh-age throttle would say. A live session rewrites its
// record at least once per KnownSessionRefreshAge, so at a clean stop the stored record is almost
// always younger than that and an unchanged-content write would be skipped, leaving last_seen up
// to a refresh age before the stop - which a send to the stopped session answers and both tools
// print. A stop is one write per session lifetime, so the throttle buys nothing here.
func (s *KnownSessions) TouchWithin(ctx context.Context, sessionID string) error {
	if s == nil {
		return nil
	}
	held, ok := s.cached(sessionID)
	if !ok {
		return nil
	}
	return s.writeWithin(ctx, held.KnownSession, false, nil)
}

// Rewatch moves the cache's watcher and the handle the store writes through to conn
// (kvwatch.Watcher.Rewatch), after a connection event; the listener calls it from a reconnect
// hook of its own. A store whose bucket is not open has no watcher to move: it keeps conn for the
// attempts that follow and wakes the retry to attempt the bucket at once, so a grant applied by a
// reload that reconnected the listener is taken without waiting out the retry's backoff.
//
// A move that failed is retried in the background, on the store's own backoff
// (repairUntilStopped): the store repairs a failed move itself, and the error is returned for the
// caller's WARN. Until a move succeeds the watcher is on a connection the listener has left: the
// copy answers for the watcher's stale bound and then Opened answers false over it, so a
// publish's recipient count is left out. The move that succeeds, this caller's or the retry's,
// logs the store back (attemptRepair).
//
// The move is made under the lock the retry's attempts take, so the hook's move and the retry's
// never run at once, and each reads the connection the store holds at the moment it runs, so
// neither can put the watcher back onto a connection the store has already left. A move that
// succeeds is what ends the retry: its next attempt finds every move the listener asked for made
// (covered, asked) and retires. The hook's move waits on nothing past ctx, the hook's run: not on
// its requests (kvwatch.Watcher.Rewatch), nor on repairMu, which the retry holds through an
// attempt of its own (repairMu's LockContext), so a move on a connection that drops ends at the
// drop; the retry's attempts are its own.
func (s *KnownSessions) Rewatch(ctx context.Context, conn *nats.Conn) error {
	if s == nil {
		return nil
	}
	s.openMu.Lock()
	s.conn = conn
	s.asked++
	watcher := s.watcher
	s.openMu.Unlock()
	if watcher == nil {
		// The bucket never opened, so the retry that is already attempting it covers this move
		// too: it opens on the connection just stored (attemptRepair).
		select {
		case s.wake <- struct{}{}:
		default:
		}
		s.armRepairWithin(ctx)
		return nil
	}
	if _, err := s.repairOnce(ctx); err != nil {
		// A move whose run is over (bus.RunEnded: its context ended, or conn left CONNECTED) is no
		// failure to repair in the background: the run is superseded, and the run the next
		// connection event brings moves the store again.
		if !bus.RunEnded(ctx, conn) {
			s.armRepairWithin(ctx)
		}
		return err
	}
	return nil
}

// Disconnected says the connection the cache's watcher reads through was lost
// (kvwatch.Watcher.Disconnected): the copy stops following its bucket and its stale episode
// begins, so the store answers for the stale bound and no longer unless a move reads the bucket
// again. The listener calls it from the bus's disconnect hook (bus.Client.AddDisconnectHook). A
// store whose bucket is not open has nothing to say it to.
func (s *KnownSessions) Disconnected() {
	if watcher := s.watch(); watcher != nil {
		watcher.Disconnected()
	}
}

// WaitForCacheReady blocks until the store answers (Opened), its watcher's first read having
// delivered every record (kvwatch.Watcher.WaitComplete), or until ctx is done. It waits for that
// state rather than for readiness, which a read whose scan timed out releases too: a caller
// released on such a scan would serve over a cache holding part of the bucket, which is the state
// this gate exists to keep away (store.Registry.WaitForCacheReady waits on the role claim view the
// same way, for the same reason). A watcher that ends on its own, and a stop, end it at once with
// their own error rather than at ctx.
//
// Callers bound ctx and proceed on error: the store answers nothing until Opened says the view is
// whole. A store whose bucket is not open waits for nothing and answers nil: it has no cache to
// fill, and the listener's start must not spend its caller's budget on a bucket it may not open.
func (s *KnownSessions) WaitForCacheReady(ctx context.Context) error {
	watcher := s.watch()
	if watcher == nil {
		return nil
	}
	return watcher.WaitComplete(ctx)
}

// StopWatch retires the cache's watcher and the sweep for a shutdown, and stops the background
// repair (repairUntilStopped).
func (s *KnownSessions) StopWatch() {
	if s == nil {
		return
	}
	s.stopSweep()
	if watcher := s.watch(); watcher != nil {
		watcher.Stop()
	}
}

// EndWatch ends the cache's watcher and the sweep at shutdown, within ctx, while the connection
// still carries requests (kvwatch.Watcher.End), and stops the background repair
// (repairUntilStopped). The listener adds it as a drain hook.
func (s *KnownSessions) EndWatch(ctx context.Context) {
	if s == nil {
		return
	}
	s.stopSweep()
	if watcher := s.watch(); watcher != nil {
		watcher.End(ctx)
	}
}

// stopSweep ends the sweep goroutine and the background repair, and keeps a bucket that opens
// after it from installing a watcher (startWatch).
func (s *KnownSessions) stopSweep() {
	s.stopOnce.Do(func() { close(s.stopped) })
}

// cutoff is the earliest last_seen a record may carry and still answer: anything older has aged
// out of KnownSessionRetention.
func (s *KnownSessions) cutoff() int64 {
	return s.now().Add(-KnownSessionRetention).UnixMilli()
}

// sweepUntilStopped runs the store's two periodic passes until the store is stopped. Every hour:
// the sweep of the records that aged out, then the collection of the chunks no record names
// (collectChunks). Every kvchunk.MarkerGrace: the purge of the chunk markers past that grace
// (purgeChunkMarkers), so the bucket holds a chunk key's marker for at most two of those periods
// rather than for its 30-day MaxAge. Each of their bucket calls waits no longer than the store's
// stop. A pass that failed is logged, and the next pass tries again.
func (s *KnownSessions) sweepUntilStopped() {
	ticker := time.NewTicker(knownSessionSweepInterval)
	defer ticker.Stop()
	markerTicker := time.NewTicker(kvchunk.MarkerGrace)
	defer markerTicker.Stop()
	ctx, cancel := s.untilStopped()
	defer cancel()
	for {
		select {
		case <-s.stopped:
			return
		case <-ticker.C:
			s.sweep()
			if collected, err := s.collectChunks(ctx); err != nil {
				s.logger().Warn("the known-session store could not collect the chunks no record names",
					slog.Int("chunks_collected", collected), slog.String("error", err.Error()))
			}
		case <-markerTicker.C:
			_, _ = s.purgeChunkMarkers(ctx)
		}
	}
}

// sweep drops every record that has aged out of KnownSessionRetention, giving back the strings and
// topic lists it held, the keys of it this build does not name, and the index nodes its topics
// alone kept. The bucket's TTL removes such a record with no record of the removal a watcher
// delivers, so nothing else would ever drop it. The copy keeps the key's revision in its fence
// (kvwatch.Copy.Remove) until a completed read finds the bucket no longer holds the key.
func (s *KnownSessions) sweep() {
	cutoff := s.cutoff()
	s.mu.Lock()
	defer s.mu.Unlock()
	for key, record := range s.records.All() {
		if record.LastSeen < cutoff {
			s.records.Remove(key)
			s.topics.Remove(key)
			delete(s.unknown, key)
		}
	}
}
