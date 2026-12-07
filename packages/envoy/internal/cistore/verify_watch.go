package cistore

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/contracts"
	"github.com/sjawhar/envoy/internal/kvwatch"
	"github.com/sjawhar/envoy/internal/logging"
)

// VerifyWatch is the one watch of the verify requests (verifyRequestKeys) that a process answering
// them keeps for its life: Dispatch's CI reconcile, whose every Writer lists the requests from it
// (OpenWriter, Writer.VerifyRequests). The bucket keeps one message per key, so a new watch of each
// key's last message starts at the stream's first sequence, and every answered request leaves a
// delete marker for the bucket's TTL: the server serves each new watch by walking the stream from
// its oldest verify message to its end, on the server that holds the watch's consumer.
//
// The watch is a kvwatch.Watcher of the verify keys alone (kvwatch.WithKeys), which the first
// listing makes and which follows every put and every delete the bucket takes. Six events make a
// new watch, a walk of the bucket whole from the oldest verify message:
//   - the bucket deleted and created again, which the watcher's stream probe finds;
//   - the watcher ended: its connection closed, or nats.go met a failure it does not retry while it
//     made its ordered consumer again;
//   - a read whose scan delivers nothing for kvwatch.BackoffScanIdleTimeout;
//   - a read whose completion check cannot read the bucket's stream;
//   - reads of the stream failing without a break for longer than verifyStaleBound, after which the
//     copy stops following until a read completes;
//   - a read of the stream answered "stream not found" for the stream the watch reads.
//
// The four the watcher handles itself -- the recreated bucket, the idle scan, the failed completion
// check and the stale bound -- are re-reads, each waiting by verifyRereads. While a re-read waits,
// the watch keeps no consumer: the watcher stops the read it is to re-read when it arms the
// re-read, which deletes that read's consumer, so nats.go does not make it again in the wait
// (kvwatch.BackoffScanIdleTimeout says why a stalled read is stopped in time). The ended watcher,
// a watcher whose connection closed while a re-read waited (kvwatch.Watcher.NeedsRead), and the
// "stream not found" probe are made again by a listing (list), on the writer's connection, by
// verifyRereads too: the first attempt at once, each later one after the backoff's next wait, and
// the next at once again once a listing has found the copy following. So a hub that stalls costs
// each process at most one walk of the bucket whole per verifyRereads.Max once the backoff has
// reached it, starting from verifyRereads.First again after each read that completes.
//
// Anything else nats.go rides out without a new watch: after a reconnect, and at each check of the
// consumer's idle heartbeats, every 10 s, that finds nothing heard from it since the check before,
// its ordered consumer is made again starting at the record after the last verify record it
// delivered. The server walks the stream from there, every block written since that record, which
// is little while requests arrive every few seconds and more after a quiet spell. A watch that has
// delivered no record yet starts at the stream's first sequence, a walk of the bucket whole, which a
// reconnect or a missed heartbeat check costs.
//
// End ends it at the process's shutdown.
type VerifyWatch struct {
	logger *logging.Logger

	mu sync.Mutex
	// watcher feeds requests, and is nil until the first listing makes it (watcherOn). ended says
	// End has run, after which no listing makes one.
	watcher *kvwatch.Watcher
	ended   bool
	// requests is the copy of the verify keys: each request the bucket holds, at the revision it
	// holds it at, with when the bucket stored it (decodeVerifyRequest). stream is the identity of
	// the stream the last read that completed read, which every request a listing answers carries:
	// a listing answers only while the copy follows its bucket, and the copy then holds that
	// stream's requests alone, since the read swept every request it did not deliver. maxAge is
	// that stream's MaxAge, past which list forgets a request.
	requests kvwatch.Copy[verifyEntry]
	stream   time.Time
	maxAge   time.Duration
	repairs  int
	repairAt time.Time
	// now is the clock repair times its attempts by and list ages requests by, time.Now when nil
	// (clock): a test moves its own.
	now func() time.Time
	// options are kvwatch options a test adds after the watch's own, so its watcher's waits run on
	// the test's clock (kvwatch.WithAfterFunc, kvwatch.WithNow): none in production.
	options []kvwatch.Option
}

// verifyEntry is one request the copy holds, and when the bucket stored it (kvwatch.Entry.Created,
// on the server's clock).
type verifyEntry struct {
	request contracts.CIVerifyRequest
	created time.Time
}

// verifyRereads is the backoff of every walk of the bucket whole the watch makes again. Each re-read
// the watcher arms (kvwatch.WithRereadBackoff) waits verifyRereads.Wait(n), the n-th counted from 0
// since the last read that completed. A listing's attempts to make the watcher again (repair) are
// spaced by it: the first is made at once, and each later one waits the backoff's next wait after
// the attempt before it, Wait(0) after the first, Wait(1) after the second, and so on, until a
// listing finds the copy following. Its waits are 5 s, doubled at each, never more than 2 minutes.
var verifyRereads = kvwatch.Backoff{First: 5 * time.Second, Max: 2 * time.Minute}

// verifyStaleBound is how long reads of the bucket's stream may fail without a break before the
// copy stops following and is read whole again (kvwatch.WithStaleBound), in place of kvwatch's 2
// minutes. A walk after the outage would cost more than the resume nats.go makes of its ordered
// consumer, which starts later in the stream, so an outage shorter than this bound costs no walk
// from the stale bound. The cost: while those reads fail, for up to this bound, listings are served
// from a copy nothing can confirm. It can list a request already answered, which costs a GitHub
// read whose MarkVerified changes nothing, and miss one written since its last delivery: that
// request, and every later one the listener writes, is listed only once a delivery brings it. A
// bucket created again in that time is found only once a read answers; meanwhile a request the copy
// lists carries the identity of the stream its last complete read read, and MarkVerified refuses an
// answer of any other stream. An answer whose write lands in a bucket created again after
// MarkVerified read its stream carries the old stream's identity there, which the listener's
// ClaimStillHeld refuses, so no answer authorizes a settlement in a stream it was not read in.
const verifyStaleBound = 30 * time.Minute

var errVerifyWatchEnded = errors.New("cistore: the watch of the verify requests has ended")

var errVerifyWatchDown = errors.New("cistore: the watch of the verify requests does not follow the bucket")

// NewVerifyWatch returns the watch of the verify requests a process keeps, which watches nothing
// until a writer bound over it lists them. Its watcher logs through logger. Any options are added
// after the watch's own kvwatch options, so a test can drive the watcher's waits on a clock of its
// own (kvwatch.WithAfterFunc, kvwatch.WithScanIdleAfterFunc, kvwatch.WithNow).
func NewVerifyWatch(logger *logging.Logger, options ...kvwatch.Option) *VerifyWatch {
	return &VerifyWatch{
		logger:   logger,
		requests: kvwatch.NewCopy(kvwatch.Rows[verifyEntry]{Decode: decodeVerifyRequest}),
		options:  slices.Clone(options),
	}
}

// decodeVerifyRequest is the request a verify key's put holds, at the revision the put got, with
// when the bucket stored it. A value that does not name the head of its own key asks for no read,
// and the copy keeps nothing for it.
func decodeVerifyRequest(entry kvwatch.Entry) (verifyEntry, bool, error) {
	var request verifyRequest
	if err := json.Unmarshal(entry.Value, &request); err != nil ||
		entry.Key != verifyKey(request.Owner, request.Repo, request.Number, request.SHA) {
		return verifyEntry{}, false, nil
	}
	return verifyEntry{
		request: contracts.CIVerifyRequest{
			Head:     contracts.CIHead{Owner: request.Owner, Repo: request.Repo, Number: request.Number, SHA: request.SHA},
			Revision: entry.Revision,
			Episode:  request.Generation,
		},
		created: entry.Created,
	}, true, nil
}

// list answers every request the copy holds, oldest first, each carrying the identity of the stream
// it was read in, within ctx. kv is the writer's handle, on the connection its process holds now:
// the first listing makes the watcher on it, and a listing that finds the watcher ended, or its
// copy in need of a read that nothing will complete (kvwatch.Watcher.NeedsRead: no read under way
// or armed, or a re-read armed that would only meet a closed connection), makes it again on kv's
// connection (repair). A listing then waits, within ctx, until the copy follows its bucket
// (kvwatch.Watcher.WaitFollowing): the watcher's first read, or the read a repair or a re-read
// began, so a listing right after one answers once that read completes rather than at once with an
// error. It answers an error when ctx ends first, when the backoff holds a repair back, when the
// watcher has ended, and when the copy stopped following again before the listing read it under
// v.mu, the lock every cache hook takes.
//
// It forgets each request the bucket stored longer ago than its stream's MaxAge: the bucket expires
// such a record with no delete marker, so no record would take it out of the copy, and every listing
// would answer it again until a read of the whole set. The age is read on this process's clock
// against the server's record time.
func (v *VerifyWatch) list(ctx context.Context, kv bus.KeyValue) ([]contracts.CIVerifyRequest, error) {
	watcher, err := v.watcherOn(kv)
	if err != nil {
		return nil, err
	}
	if watcher.Err() != nil || watcher.NeedsRead() {
		if err := v.repair(ctx, watcher, kv); err != nil {
			return nil, err
		}
	}
	if err := watcher.WaitFollowing(ctx); err != nil {
		return nil, fmt.Errorf("%w yet: %w", errVerifyWatchDown, err)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if !watcher.Following() {
		return nil, errVerifyWatchDown
	}
	v.repairs, v.repairAt = 0, time.Time{}
	now := v.clock()
	stream := v.stream.UnixNano()
	requests := make([]contracts.CIVerifyRequest, 0, v.requests.Len())
	for key, held := range v.requests.All() {
		if v.maxAge > 0 && now.Sub(held.created) > v.maxAge {
			v.requests.Forget(key)
			continue
		}
		request := held.request
		request.Stream = stream
		requests = append(requests, request)
	}
	slices.SortFunc(requests, func(a, b contracts.CIVerifyRequest) int { return cmp.Compare(a.Revision, b.Revision) })
	return requests, nil
}

// clock is the time repair and list read: v.now, or time.Now when a test set none.
func (v *VerifyWatch) clock() time.Time {
	if v.now != nil {
		return v.now()
	}
	return time.Now()
}

// repair makes watcher again on kv's connection (kvwatch.Watcher.Rewatch), a walk of the bucket
// whole, unless verifyRereads holds it back: the first attempt is made at once, and each later one
// waits the backoff's next wait, until a listing finds the copy following.
func (v *VerifyWatch) repair(ctx context.Context, watcher *kvwatch.Watcher, kv bus.KeyValue) error {
	v.mu.Lock()
	now := v.clock()
	if now.Before(v.repairAt) {
		at := v.repairAt
		v.mu.Unlock()
		return fmt.Errorf("%w; it is made again from %s", errVerifyWatchDown, at.UTC().Format(time.RFC3339))
	}
	v.repairAt = now.Add(verifyRereads.Wait(v.repairs))
	v.repairs++
	v.mu.Unlock()
	if err := watcher.Rewatch(ctx, kv.Conn()); err != nil {
		return fmt.Errorf("%w, and making it again failed: %w", errVerifyWatchDown, err)
	}
	return nil
}

func (v *VerifyWatch) watcherOn(kv bus.KeyValue) (*kvwatch.Watcher, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.ended {
		return nil, errVerifyWatchEnded
	}
	if v.watcher == nil {
		options := append([]kvwatch.Option{
			kvwatch.WithKeys(verifyRequestKeys),
			kvwatch.WithRereadBackoff(verifyRereads),
			kvwatch.WithStaleBound(verifyStaleBound),
			kvwatch.WithLogger(v.logger.Slog()),
		}, v.options...)
		v.watcher = kvwatch.New("ci verify requests", kv, verifyCache{v}, options...)
		v.watcher.Start()
	}
	return v.watcher, nil
}

// drop takes the request of key out of the copy where the copy holds it at exactly revision:
// DoneVerifying has deleted it there, or found it gone. A request gone with no delete marker -- a
// purge of its key -- brings the watcher no record that would take it out, and every listing would
// answer it again until a read of the whole set. A newer request the copy already holds stays; one
// the watcher has still to deliver comes after this.
func (v *VerifyWatch) drop(key string, revision uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if held, ok := v.requests.Get(key); ok && held.request.Revision == revision {
		v.requests.Forget(key)
	}
}

// End ends the watch at the process's shutdown, within ctx, while the connection still carries
// requests: it stops the watcher and deletes the consumer nats.go made for it (kvwatch.Watcher.End),
// and no listing makes one after it. A watch no listing made ends at once.
func (v *VerifyWatch) End(ctx context.Context) {
	v.mu.Lock()
	watcher := v.watcher
	v.ended = true
	v.mu.Unlock()
	if watcher != nil {
		watcher.End(ctx)
	}
}

// verifyCache is the watch as the cache its watcher feeds (kvwatch.Cache). The hooks are its own
// type's, so nothing but the watcher calls them.
type verifyCache struct{ v *VerifyWatch }

func (c verifyCache) BeginRead(read kvwatch.Read) {
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	c.v.requests.BeginRead(read)
}

// Apply takes one record of a verify key (kvwatch.Copy.Delivered). The copy makes no write of its
// own (kvwatch.Copy.Put, Apply, Evict), so its revision fence guards nothing, and a key it keeps no
// request for -- a delete or purge marker, a value that names another head -- is forgotten whole
// (kvwatch.Copy.Forget): every answered request leaves a marker, and the fence would otherwise hold
// one entry for each until a read of the whole set swept it.
func (c verifyCache) Apply(entry kvwatch.Entry, _ kvwatch.Read) {
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	_ = c.v.requests.Delivered(entry) // decodeVerifyRequest answers no error
	if _, kept := c.v.requests.Get(entry.Key); !kept {
		c.v.requests.Forget(entry.Key)
	}
}

func (c verifyCache) CompleteRead(read kvwatch.Read) {
	c.v.mu.Lock()
	defer c.v.mu.Unlock()
	c.v.requests.CompleteRead()
	c.v.stream = read.Stream
	c.v.maxAge = read.MaxAge
}
