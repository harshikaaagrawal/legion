package bus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sjawhar/envoy/internal/clock"
)

// KeyValue is a KV handle that checks a key before nats.go builds a subject from it, since nats.go
// checks only the characters a key may hold: a key whose subject would reach past maxSubjectBytes is
// ErrTooLarge, and one NATS would not accept in a subject (an empty token, `a..b`, which nats.go
// allows, or whitespace) is ErrInvalidSubject, each refused before anything is sent. nats.go's own
// refusal of a key outside its alphabet is named the ErrInvalidKey it is (invalidKey), so every
// key a call refuses however often it is named is an ErrRefused. A write (Put, PutString, Create,
// Update) is held to the longest subject any call on its key builds, a watcher's create request, so
// a key written through it stays readable, watchable and deletable, and a value the bus refuses for
// its size, past the server's max payload or the bucket's largest value, is ErrTooLarge naming the
// size and the bound (tooLarge). Any other call is held only to the subject it builds itself, so
// a key an earlier build stored past the write bound still lists and deletes, and still reads
// while its get fits: a store serves it or skips it, and a reaper removes it.
//
// Every read and write goes through the bucket's legacy nats.KeyValue, except these. What
// nats.go runs as a watcher, a watch of the bucket (WatchKeys, WatchFilteredKeys) and a key's
// history (ReadHistory), goes through the same bucket's jetstream.KeyValue instead.
// ReadStreamState, tooLarge's read of the bucket's largest value and internal/kvchunk's
// PurgeMarkers, which purges chunk markers, reach the bucket's stream through the connection's
// jetstream context (streams), while Status reads the stream through the legacy handle. The
// reads of one key's messages on the bucket's stream make nats.go's legacy GetLastMsg or GetMsg
// call on that jetstream context's connection: the leader-answered reads of one key
// (leaderMessage, for NewestFromLeader, ReadFromLeader, GetFromLeader and GetLatestFromLeader,
// and for GetRevisionFromLeader) and GetLatest's marker
// read (newestMessage, for newestMarker) each make one. nats.go's legacy KV watcher, which its
// legacy Watch, History and Keys all run, arms an init timer while its scan is pending whose
// callback can send on the channels the subscription's end has just closed, a "send on closed
// channel" panic in a goroutine nats.go owns (the `initDoneTimer.Reset` of
// `(*kvs).WatchFiltered` in v1.55.0). The jetstream package's watcher has no
// such timer and closes its updates only on the subscription goroutine's own exit (its own
// `(*kvs).WatchFiltered`). So the legacy handle is held unexported and KeyValue forwards only the
// calls it checks: nothing can reach the legacy handle's Watch, WatchAll, WatchFiltered, History,
// Keys or ListKeys through a KeyValue, and a call to one does not compile. A legacy handle cannot
// name the connection it was opened on, so every constructor takes it.
//
// EnsureKeyValue and OpenKeyValue are how the listener and Dispatch open every bucket, and
// WrapKeyValue pairs a legacy handle a caller already holds with its connection. A test that
// injects faults builds its handle with NewKeyValue, from the legacy handle (Legacy), the jetstream
// one (WatchHandle) and the jetstream context (Streams) it wraps. A zero KeyValue has none of them
// and is a programming error: every call on it panics.
type KeyValue struct {
	// legacy is the bucket's legacy handle, which every checked read and write goes through. It is
	// not embedded, so none of its watcher calls is promoted.
	legacy nats.KeyValue
	// watch is the same bucket as a jetstream handle, the one every watch of the bucket and every
	// read of a key's history go through.
	watch jetstream.KeyValue
	// streams is the same connection's jetstream context. ReadStreamState, tooLarge's read of the
	// bucket's largest value and internal/kvchunk's PurgeMarkers (through Streams) reach the
	// bucket's stream through it, each fetching the stream afresh; Status reads it through the
	// legacy handle instead. leaderMessage, and newestMessage for GetLatest's marker read, take
	// its connection for their reads of one key's messages.
	streams jetstream.JetStream
	// owner is the client that owns the connection streams is on, found once when the handle is
	// built (clientOwning), whose record of the server's refusals the handle's calls read
	// (refusedOn, refusedAfterOn, watchRefused); nil on a connection no client owns.
	owner *Client
}

// RequestTimeout bounds a JetStream request or call where its caller sets it: one send of a
// request, such as the STREAM.INFO that opens the jetstream handle or a read of a stream, or a
// whole bounded read, such as a key's history.
// It is the JetStream MaxWait the listener and Dispatch open their legacy handles
// with, so a read moved off the legacy handle waits no longer than it did there, and no less,
// whatever MaxWait the legacy handle carries. A start that sends a request again because the
// server left it unanswered takes that bound once per send (sentAgain, wrapKeyValue for a
// start's caller), so the bound is one send's and not one step's: what a step of EnsureKeyValue
// costs is counted in that function's doc. A deadline the bus arms from it runs on the clock of
// the client that owns the connection (WithClock, clientOwning), through clock.WithShownTimeout so
// nats.go still reads a deadline, and on the wall clock for a connection no client owns. A client
// that set WithBucketReadTimeout bounds each such send by that bound instead
// (ownBucketReadTimeout).
const RequestTimeout = 10 * time.Second

// WithBucketReadTimeout sets the bound the bus arms itself, on the client's clock, in place of
// RequestTimeout, for a bucket read on the client's connection whose caller holds no deadline of
// its own. The bound is one send's for a handle's open (wrapKeyValue), ReadStreamState, a read from
// the stream's leader (leaderMessage) and the stream read behind a too-large write (tooLarge). It is
// the whole read's for the listing of a bucket's keys and entries (StoredKeys, HeldEntries), whose
// sends share it. A d of zero or less keeps RequestTimeout. It is for a test build of a program
// that connects through this package, whose process no clock or option of a test reaches:
// cmd/listener's main sets it only from its test-build variable (storeRequestWaitBuild), which is
// empty in every deployed build. A test's own client holds that bound on its clock instead
// (WithClock), and one that must keep the real clock, as a client whose server the row stops and
// starts must, sets the time left to its give-up here.
// No deployment sets it, and production keeps RequestTimeout's 10 s.
func WithBucketReadTimeout(d time.Duration) ConnectOption {
	return clientOption(func(o *connectOpts) { o.bucketReadTimeout = d })
}

// OpenKeyValue opens the existing KV bucket named bucket on conn, through js, and creates nothing,
// as a rebuild does. It raises nothing either: the start that opened the bucket with EnsureKeyValue
// did that. Both of its requests end when ctx does: the jetstream handle's open is made under ctx,
// and the legacy lookup (js.KeyValue, whose STREAM.INFO nats.go gives no context: the call takes
// none and reads js's MaxWait alone) is waited for only until ctx ends, its answer then dropped
// (Bounded; the lookup changes nothing, so a dropped one leaves nothing behind). A reconnect hook
// gives it the run's context, so a lookup sent on a connection that then drops ends the hook at
// the drop. An open while the bus reconnects fails as ErrReconnecting: a wait that ends first
// (Bounded), or a lookup nats.go refused (namedJetStream).
//
// A lookup the server refuses under the connection's grant ends with that refusal as soon as the
// server reports it, as EnsureKeyValue's lookup does (readsRefusals): an error naming
// ErrPublishDenied and the subject, `bus: NATS denied the publish to
// "$JS.API.STREAM.INFO.KV_<bucket>": ...`, where the server's silence would otherwise read as a
// bare timeout at the end of js's MaxWait. So a caller that opens a bucket its grant may not cover
// - the listener's task relay, which reads a bucket only some listener users may read - names the
// subject the grant is missing.
func OpenKeyValue(ctx context.Context, conn *nats.Conn, js nats.JetStreamContext, bucket string) (KeyValue, error) {
	js = readsRefusals(conn, namedJetStream(conn, js))
	kv, _, err := Bounded(ctx, conn, func() (nats.KeyValue, error) { return js.KeyValue(bucket) })
	if err != nil {
		return KeyValue{}, err
	}
	return wrapKeyValue(ctx, conn, kv, false, oneSend)
}

// WrapKeyValue pairs kv, a legacy handle opened on conn, with the jetstream handle of the same
// bucket on conn that its watches go through. Opening that handle is one STREAM.INFO, bounded by
// RequestTimeout, and one send of it. The bucket is read as it is: a caller that holds a handle
// on it has had an answer for it already. A start opens its handles through EnsureKeyValue
// instead, which sends its handle open again (wrapKeyValue).
func WrapKeyValue(conn *nats.Conn, kv nats.KeyValue) (KeyValue, error) {
	return wrapKeyValue(context.Background(), conn, kv, false, oneSend)
}

// startSendsAgain and oneSend are wrapKeyValue's sendAgain, named at the call so the two readings
// of an unanswered handle open are told apart where they are chosen: a program's start sends the
// open again (sentAgain), and every other caller sends it once.
const (
	startSendsAgain = true
	oneSend         = false
)

// wrapKeyValue is WrapKeyValue, with two things its callers choose, under ctx, which bounds the
// handle's open as well as RequestTimeout does. Its lines, the WARNs of a wait on the member and
// of an open sent again, go where the client owning conn writes (loggerOwning).
//
// created says this start has just created the bucket, so the STREAM.INFO that opens the
// jetstream handle is taken again until the member answering has applied that create
// (awaitBucketApplied): the create's own answer came from the metadata group, and this read goes
// to whichever member conn is on, which may not have applied it yet.
//
// sendAgain says the caller is EnsureKeyValue, so each send of that read is sent again when the
// server leaves it unanswered (readAgain), which a member whose meta leader is changing does. It
// is the caller and not created that decides this: a start whose buckets are already there
// creates nothing, which is every restart of a deployment, and it loses an answer exactly as the
// start that creates them does.
//
// A bucket missing and a request unanswered are two different answers and are waited out
// differently: the first is a member that has not applied the create and is read again until it
// has, the second is a request that drew nothing and is sent again. So a start's send is waited
// for up to its read limit, 630 ms first and twice that after each send left unanswered, up to
// RequestTimeout (readAgain); a start's waits, on the member and on an answer, last as long as its
// ctx, which EnsureKeyValue bounds by the start's hang guard (startHangGuard, unless
// WithStartHangGuard set another); and any other caller is one send, bounded by RequestTimeout as a
// lone read is. One send is right there because such a caller waits on a budget of its own:
// roles.Buckets.bucket, for one, opens a bucket again for a read whose caller waits two seconds for
// it, and an open that kept sending would leave that read and every one after it unanswered rather
// than save a start.
func wrapKeyValue(ctx context.Context, conn *nats.Conn, kv nats.KeyValue, created, sendAgain bool) (KeyValue, error) {
	// Its lines go where the client owning conn writes, and where slog.Default() points at each
	// line when no client owns it: every caller of this function wants that one reading.
	logger := loggerOwning(conn)
	js, err := jetstream.New(conn)
	if err != nil {
		return KeyValue{}, err
	}
	request := "KV_" + kv.Bucket() + " handle open"
	owner := clientOwning(conn)
	if owner != nil && owner.streamMessageReads {
		kv, err = newStreamMessageReads(owner, conn, kv)
		if err != nil {
			return KeyValue{}, err
		}
	}
	// The open is one STREAM.INFO of the bucket's stream, read for the server's refusal as every
	// request of a start is (refusedBy): the jetstream API has no context to wrap, so the send is.
	open := func() (jetstream.KeyValue, error) {
		ctx, cancel := clock.WithShownTimeout(owner.ownClock(), ctx, owner.ownBucketReadTimeout())
		defer cancel()
		return refusedBy(owner, []string{jsAPI("STREAM.INFO", "KV_"+kv.Bucket())}, func() (jetstream.KeyValue, error) {
			return js.KeyValue(ctx, kv.Bucket())
		})
	}
	if sendAgain {
		send := open
		open = func() (jetstream.KeyValue, error) { return readAgain(ctx, logger, request, readLimitOf(ctx), send) }
	}
	var watch jetstream.KeyValue
	if created {
		watch, err = awaitBucketApplied(ctx, logger, kv.Bucket(), BucketMissing, open)
	} else {
		watch, err = open()
	}
	if err != nil {
		return KeyValue{}, fmt.Errorf("open the jetstream handle of KV bucket %s: %w", kv.Bucket(), Reconnecting(err))
	}
	return KeyValue{legacy: kv, watch: watch, streams: js, owner: owner}, nil
}

// NewKeyValue pairs kv with watch, a jetstream handle of the same bucket, and streams, the jetstream
// context its stream is read through, without a round trip: for a test that wraps any of them to
// inject a fault.
func NewKeyValue(kv nats.KeyValue, watch jetstream.KeyValue, streams jetstream.JetStream) KeyValue {
	var owner *Client
	if streams != nil {
		owner = clientOwning(streams.Conn())
	}
	return KeyValue{legacy: kv, watch: watch, streams: streams, owner: owner}
}

// Legacy is the legacy handle kv's checked reads and writes go through, for a test that wraps it to
// inject a fault (NewKeyValue). Production code calls kv's own methods, which check the key first.
func (kv KeyValue) Legacy() nats.KeyValue {
	return kv.legacy
}

// Opened reports whether kv is a handle on a bucket rather than the zero value, for a caller that
// opens its bucket once and keeps it (the webhook redelivery sweep's openState).
func (kv KeyValue) Opened() bool {
	return kv.legacy != nil
}

// WatchHandle is the jetstream handle kv's watches go through.
func (kv KeyValue) WatchHandle() jetstream.KeyValue {
	return kv.watch
}

// Streams is the jetstream context kv's stream is read through.
func (kv KeyValue) Streams() jetstream.JetStream {
	return kv.streams
}

// Conn is the connection kv's calls go on, the one its jetstream context was opened on, and nil
// for a handle a test built with no jetstream context. A caller that bounds a call on kv by its
// own deadline passes it to Bounded, which waits for it while nats.go reconnects it.
func (kv KeyValue) Conn() *nats.Conn {
	if kv.streams == nil {
		return nil
	}
	return kv.streams.Conn()
}

// Bucket is the name of the bucket kv is a handle on.
func (kv KeyValue) Bucket() string {
	return kv.legacy.Bucket()
}

// WatchKeys watches the keys matching keys (jetstream.AllKeys for every key) through kv's jetstream
// handle, checking keys against the subject a watcher's create request builds. nats.go ties the
// subscription's life to ctx, which it uses for the consumer's create request (js.go:1970-1973)
// and subscription lifetime (js.go:2072-2077). The watcher ends at ctx's deadline, so one that
// follows the bucket takes a ctx without one, and the caller cancels ctx once it has stopped the
// watcher, or the goroutine nats.go parks on ctx.Done() outlives the watch. A ctx without a
// deadline still bounds the create by the JetStream request wait of the handle's legacy push
// context, 5 s (js.go:303, jsm.go:1844-1846). The watcher sends a nil entry once it has delivered
// every existing key, and closes its updates only once its subscription has ended; whoever stops it
// keeps reading it until then, since nats.go's delivery blocks on a full 256-entry buffer.
func (kv KeyValue) WatchKeys(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if err := kv.check(keys, watchOverhead(kv.Bucket())); err != nil {
		return nil, err
	}
	watcher, err := kv.watchRefused(kv.watchCreate([]string{keys}), func() (jetstream.KeyWatcher, error) { return kv.watch.Watch(ctx, keys, opts...) })
	return watcher, kvAnswer(keys, err)
}

// WatchFilteredKeys is WatchKeys over several key patterns at once, the watch a caller that reads
// a window of a time-keyed bucket needs (the webhook redelivery index): one watcher, one
// consumer, and the subjects of every pattern on it. Each pattern is checked as WatchKeys checks
// its own, since each becomes a filter subject of the same create request.
func (kv KeyValue) WatchFilteredKeys(ctx context.Context, keys []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	for _, key := range keys {
		if err := kv.check(key, watchOverhead(kv.Bucket())); err != nil {
			return nil, err
		}
	}
	watcher, err := kv.watchRefused(kv.watchCreate(keys), func() (jetstream.KeyWatcher, error) { return kv.watch.WatchFiltered(ctx, keys, opts...) })
	return watcher, kvAnswer(keys, err)
}

// The subjects nats.go builds from a key of bucket, each as the bytes it puts around the key. A put
// or a delete publishes to `$KV.<bucket>.<key>`; a get is a direct get,
// `$JS.API.DIRECT.GET.KV_<bucket>.$KV.<bucket>.<key>`; a watch or a history creates a watcher on the
// key, `$JS.API.CONSUMER.CREATE.KV_<bucket>.<name>.$KV.<bucket>.<key>`, whose consumer name nats.go
// makes eight bytes, the longest of the three. A get by revision names no key in its subject.
func putOverhead(bucket string) int {
	return len("$KV..") + len(bucket)
}

func getOverhead(bucket string) int {
	return len("$JS.API.DIRECT.GET.KV_.") + len(bucket) + putOverhead(bucket)
}

func watchOverhead(bucket string) int {
	return len("$JS.API.CONSUMER.CREATE.KV_..00000000") + len(bucket) + putOverhead(bucket)
}

// check refuses key when the subject a call puts overhead bytes around it would be refused.
func (kv KeyValue) check(key string, overhead int) error {
	if limit := maxSubjectBytes - overhead; len(key) > limit {
		return fmt.Errorf("%w: a key of %d bytes, past %d", ErrTooLarge, len(key), limit)
	}
	if !validSubject(key) {
		return fmt.Errorf("%w: key %q", ErrInvalidSubject, key)
	}
	return nil
}

func (kv KeyValue) write(key string) error {
	return kv.check(key, watchOverhead(kv.Bucket()))
}

// invalidKey names nats.go's refusal of a key outside its key alphabet (nats.ErrInvalidKey, or
// jetstream.ErrInvalidKey on a watch through the jetstream handle) as the ErrInvalidKey it is,
// naming key. nats.go checks the alphabet before it sends anything (an exact key on a read, write
// or delete, a search key on a watch), so every call through the handle reads its answer rather
// than repeat its check. RefusesRead and RefusesWrite are the exceptions: they answer without
// calling nats.go, so they repeat the check as natsKeyValid, which must follow nats.go's validKeyRe
// on every upgrade.
func invalidKey(key any, err error) error {
	if errors.Is(err, nats.ErrInvalidKey) || errors.Is(err, jetstream.ErrInvalidKey) {
		return fmt.Errorf("%w: key %q: %w", ErrInvalidKey, key, err)
	}
	return err
}

// kvAnswer is err, the answer of a call on key through the handle, with the two refusals nats.go
// makes before it sends anything named: a key outside its alphabet (invalidKey), and a send while
// it reconnects the connection, which with the reconnect buffer off it refuses at once
// (Reconnecting). So a call on a bucket while the bus reconnects fails with an error that says so,
// and that was not sent. A call a caller bounds by its deadline waits for the connection first
// (Bounded), and meets the refusal only when the connection drops again before its send.
func kvAnswer(key any, err error) error {
	return Reconnecting(invalidKey(key, err))
}

// jsStreamMessageExceedsMaximum is nats-server's code for a message larger than its stream takes
// (JSStreamMessageExceedsMaximumErr): for a bucket, a value past the bucket's largest value
// (nats.KeyValueConfig.MaxValueSize). nats.go names no constant for it.
const jsStreamMessageExceedsMaximum = 10054

// MaxPayload is the largest message, headers and value together, that the server this handle's
// connection is on takes now (nats.Conn.MaxPayload, from the server's INFO, which a reconnect to
// another server renews). A caller that lays a value out to fit one message reads it at each
// write, so a server that raises or lowers its max payload changes the layout with no new build.
func (kv KeyValue) MaxPayload() int {
	return int(kv.streams.Conn().MaxPayload())
}

// tooLarge names the bus's refusal of a write of value bytes under key for the value's size as the
// ErrTooLarge it is. For nats.go's refusal before a send (nats.ErrMaxPayload), an owned handle
// reports the last observed payload limit, if known, without taking the connection lock again.
// For a stream's refusal (jsStreamMessageExceedsMaximum), it reads the bucket's limit from the
// stream and leaves the limit out if the read fails. The same write is refused at every retry,
// so its caller answers it as the caller's own input, a 413, rather than as a bus that did not
// answer. Any other error is returned as it is.
func (kv KeyValue) tooLarge(key string, value int, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, nats.ErrMaxPayload) {
		var maxPayload int64
		if kv.owner == nil {
			maxPayload = int64(kv.MaxPayload())
		} else if maxPayload = kv.owner.maxPayload.Load(); maxPayload == 0 {
			return fmt.Errorf("%w: a value of %d bytes for key %q exceeds the server's max payload: %w", ErrTooLarge, value, key, err)
		}
		return fmt.Errorf("%w: a value of %d bytes for key %q against the server's max payload of %d bytes: %w", ErrTooLarge, value, key, maxPayload, err)
	}
	var apiErr *nats.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode != jsStreamMessageExceedsMaximum {
		return err
	}
	ctx, cancel := clock.WithShownTimeout(kv.owner.ownClock(), context.Background(), kv.owner.ownBucketReadTimeout())
	defer cancel()
	bucket := kv.Bucket()
	read := func() (jetstream.Stream, error) { return kv.streams.Stream(ctx, "KV_"+bucket) }
	var (
		stream    jetstream.Stream
		streamErr error
	)
	if kv.owner == nil {
		stream, streamErr = read()
	} else {
		// The request can wait for nats.go's connection lock before the send or after its
		// context ends. Wait only until RequestTimeout; the diagnostic needs no retry.
		stream, _, streamErr = Bounded(ctx, nil, read)
	}
	if streamErr != nil {
		return fmt.Errorf("%w: a value of %d bytes for key %q past the largest value of bucket %s: %w", ErrTooLarge, value, key, bucket, err)
	}
	return fmt.Errorf("%w: a value of %d bytes for key %q past the largest value of bucket %s, %d bytes with its headers: %w",
		ErrTooLarge, value, key, bucket, stream.CachedInfo().Config.MaxMsgSize, err)
}

// Get reads key's latest value from the bucket.
//
// The read is a direct get, as every read of this build's buckets is but an edge listener's, which
// is a get from the stream's leader (WithStreamMessageReads): nats.go sends a KV get
// to the stream's $JS.API.DIRECT.GET subject whenever that stream carries AllowDirect, and every
// bucket here carries it. A start creates its buckets with AllowDirect set, as nats.go's
// CreateKeyValue does (bucketStreamConfig), and nats.KeyValueConfig holds no field that unsets it;
// mapStreamToKVS, which both CreateKeyValue and KeyValue return a handle through, reads that
// stream's AllowDirect back as the handle's useDirect (readsDirect); and kvs.get passes
// nats.DirectGet to the GetLastMsg behind every read that flag is
// set on. Neither KV surface takes a per-read option for it: the legacy nats.KeyValue.Get takes a
// key alone and jetstream.KeyValue.Get a context and a key, and the jetstream side builds the
// same read (prepareKeyValueConfig sets AllowDirect, its own mapStreamToKVS sets useDirect, and
// stream.getMsg sends the direct get an AllowDirect stream asks for). So with ENVOY_NATS_REPLICAS
// above 1 a copy answers the read, one the queue group hands it at 90% caught up rather than when
// it is current (EnsureKeyValue above), and what it answers stands up to one write behind the
// bucket's leader. No test here reads a lagging copy: that takes a cluster, and these tests run
// one server.
//
// A read the stream's leader answers exists, and Get makes none outside an edge listener:
// js.GetLastMsg(stream, subject) without nats.DirectGet is a STREAM.MSG.GET, which the leader
// answers, and the listener's grant holds $JS.API.STREAM.MSG.GET.KV_<bucket> for every bucket it
// opens (infra/core's bucketPermissions), so it is this build's choice and not its permissions.
// What that read answers is a raw stream message rather than a KV entry, so each caller would decode
// the KV operation markers nats.go's KV decodes for it today -- the KV-Operation header's DEL and
// PURGE, which the legacy kvs.get and the jetstream package's own kvs.get both answer
// ErrKeyDeleted for -- to tell a deleted record from a live one, in each of the two reads the
// repair makes (session.SessionRegistry.Refresh, store.Registry.RefreshAt). The window the direct
// get leaves is one write wide and is closed without that decoding: a delete and a registration
// each repair the session's consumer from the bucket's newest record and row (cmd/listener's
// registeredTarget, which states what a copy behind costs that repair), and the session's next
// heartbeat registers again.
func (kv KeyValue) Get(key string) (nats.KeyValueEntry, error) {
	if err := kv.check(key, getOverhead(kv.Bucket())); err != nil {
		return nil, err
	}
	entry, err := refusedAfterOn(kv, kv.getSubjects(key), func() (nats.KeyValueEntry, error) { return kv.legacy.Get(key) })
	return entry, kvAnswer(key, err)
}

// LatestEntry is what GetLatest and GetLatestFromLeader answer for a key: Entry, the value the read
// found, nil where it answered nats.ErrKeyNotFound, and Revision, the revision a write over what
// the read found is conditioned on - the value's, a delete or purge marker's where that is the
// key's newest entry, and 0 where the bucket holds no entry for the key at all. GetLatestFromLeader
// answers one case more: a put the server wrote (isServerWritten) is Entry nil beside
// nats.ErrKeyNotFound, with the revision that put is stored at, so a write conditioned on it
// replaces that put (internal/session's readEntryFromLeader reads it so).
type LatestEntry struct {
	Entry    nats.KeyValueEntry
	Revision uint64
}

// GetLatest reads key as Get reads it and also answers the revision a write over what it found is
// conditioned on (LatestEntry). Get reports a key whose newest entry is a delete or purge marker
// as nats.ErrKeyNotFound and hides the marker's revision (nats.go@v1.55.0 kv.go:617-627, whose get
// answers nats.ErrKeyDeleted at kv.go:684-693), and so does this, with the marker's revision
// beside the error.
//
// That revision is what a write that must land only over the very entry its plan read names:
// Update at it, which nats.go sends with Nats-Expected-Last-Subject-Sequence for every revision, 0
// included (kv.go:784-804), so the stream refuses it over any entry stored since, and Update at 0
// over any entry at all, a marker included. Create cannot be that write: refused over a marker,
// nats.go's Create reads the key again and updates at that marker's revision (kv.go:729-739), so a
// create planned before a delete, or abandoned and landing after one, lands over that delete.
//
// A key Get finds is answered by that one read. A key it reports not found is read once more, for
// the marker, as the stream's newest message on the key's subject (newestMarker): the same direct
// get, `$JS.API.DIRECT.GET.KV_<bucket>.$KV.<bucket>.<key>`, that nats.go's kvs.get sends through
// GetLastMsg with nats.DirectGet on the AllowDirect stream behind every bucket this package opens
// (Get states why each carries it), read here with its KV-Operation header (kvOperationHeader).
// So the grant that lets a process Get a key lets it read this (natsgrant.KVWrite holds
// $JS.API.DIRECT.GET.KV_<bucket>.> beside the bucket's writes). A
// handle whose client reads by stream message gets (WithStreamMessageReads, an edge listener's,
// whose grant holds no direct get) reads the marker as its Get reads the key, with a stream
// message get, `$JS.API.STREAM.MSG.GET.KV_<bucket>`, which carries the same header. Either goes
// out on the connection the handle's jetstream context holds, the one BoundedOn watches; it
// waits the handle's client's request wait (jetStreamWait): RequestTimeout, the MaxWait the
// listener and Dispatch open their legacy handles with, unless a test set WithRequestWait. A
// value that read finds was stored after Get answered none, and answers revision 0, so the write
// is refused over it and its caller reads again; a marker stored between the two reads names a key
// that holds no value either way, so the write lands over that marker. With ENVOY_NATS_REPLICAS
// above 1 a copy one write behind can answer either read, as it can answer Get: a write at the
// older revision it answers is refused, and its caller reads again.
func (kv KeyValue) GetLatest(key string) (LatestEntry, error) {
	entry, err := kv.Get(key)
	if err == nil {
		return LatestEntry{Entry: entry, Revision: entry.Revision()}, nil
	}
	if !errors.Is(err, nats.ErrKeyNotFound) {
		return LatestEntry{}, err
	}
	revision, err := kv.newestMarker(key)
	if err != nil {
		return LatestEntry{}, err
	}
	return LatestEntry{Revision: revision}, nats.ErrKeyNotFound
}

// newestMarker is the revision of key's newest entry where that is a delete or purge marker, and 0
// where it is a value or the bucket holds no entry for key (GetLatest).
func (kv KeyValue) newestMarker(key string) (uint64, error) {
	opts := []nats.JSOpt{nats.MaxWait(kv.owner.jetStreamWait())}
	if kv.owner == nil || !kv.owner.streamMessageReads {
		opts = append(opts, nats.DirectGet())
	}
	message, marker, err := kv.newestMessage(key, opts...)
	switch {
	case errors.Is(err, nats.ErrMsgNotFound):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("read the newest entry of key %s of KV bucket %s: %w", key, kv.Bucket(), err)
	case marker:
		return message.Sequence, nil
	}
	return 0, nil
}

// BoundedOn is Bounded for call, a call on kv - a read, a write or a delete of its bucket, or any
// run of them - that also ends when the connection kv's calls go out on is lost before call
// answers: replaced by another its client dialled, closed, or reconnected in place
// (connWatch.lostRequest). It then answers false with an error wrapping
// ErrRequestLostWithConnection rather than waiting out ctx. nats.go's KV calls wait on its
// shared response subscription until its own MaxWait and fail no request its connection drops
// (it fails only the pending flushes, and only ForceReconnect and a close clear the requests),
// while the server dropped the request or its answer with that connection, so no answer will
// come; the caller sends it again on the connection that came back. A close, and so the
// replacement that follows one, and a ForceReconnect are the exception: they clear the requests,
// and nats.go fails the waiting call itself before it runs the callback the watch hears, with
// nats.ErrConnectionClosed after a close and nats.ErrDisconnected after a ForceReconnect, which
// leaves the connection open (nats.go@v1.55.0 nats.go:4962-4966, context.go:69-73), so BoundedOn
// may answer true with that error instead.
//
// Everything else is Bounded's: call starts only once kv's connection can take it, waiting within
// ctx while nats.go reconnects it (awaitConnected), and a ctx that ends in that wait, or has ended
// once it is over, starts no call and answers false with Bounded's ErrReconnecting or ctx's error
// (endedUnsent). Once call has started, answered is false when ctx ended first, with ctx's error,
// unless call's answer is ready when ctx ends, which wins as it does in Bounded (boundedBeside),
// and the abandoned call runs on to its own end, so a write or a delete it sent may still land
// after the caller has answered, exactly as one whose ctx ended may. A call lost with its
// connection is not answered either, unless its answer is ready when the loss is seen: the server
// may have taken it before its answer was lost. A call nats.go failed with
// nats.ErrConnectionClosed or nats.ErrDisconnected is answered, and the server may have taken it
// too. The one difference is a ctx that can never end: Bounded runs call in the caller's goroutine
// then, with no wait for the connection, and BoundedOn waits for it from another, since the
// connection can still end the wait.
//
// The watch is the one of the client that owns the connection kv was opened on (watchConnection);
// a handle whose connection no client serves with - one a test opened on its own, or one its
// client has since replaced, which is closed, so nats.go fails a call on it at once - is waited
// for as Bounded waits. The watch is taken as BoundedOnConnection takes its own (boundedBeside),
// on a goroutine of its own beside call, which starts at once, so the wait ends at ctx's end
// whatever taking the watch costs: the owner's watch reads its connection's reconnect count, which
// waits for nats.go's connection lock, and nats.go holds that lock through a reconnect's dial and
// handshake. Two things keep a read off another client's held handshake, and either one is
// enough: the watch beside call, and finding the owner (clientOwning), which takes no client's
// lock and reads each live client's copy of its connection. Client.ResendRefusedCore, the send the
// listener's self-health probe makes of its role lane when it finds the lane inactive
// (cmd/listener's checkRoleLane), holds its client's lock while it reads the connection's status
// through nats.go's connection lock; Client.CoreSubOK, which /healthz asks of that lane, and the
// recovery's subscriptionsHealthy read that status with the lock released (connOpen). A lookup
// that took each live client's lock in turn, with the watch taken on the caller's goroutine, would
// keep call from starting until that client's held handshake ended, up to its connect timeout
// (connectTimeout, 5 s), past the caller's bound: the listener's role lane reads a claim within
// 2 s (TestAReadThroughBoundedOnWaitsForNoOtherClientsHeldHandshake). The cost is
// BoundedOnConnection's: a reconnect after call sent its request and before the watch read the
// connection's reconnect count is not seen, and call is then waited for until ctx ends, or, under
// a ctx that can never end, until its own MaxWait.
func BoundedOn[T any](ctx context.Context, kv KeyValue, call func() (T, error)) (T, bool, error) {
	conn := kv.Conn()
	if conn == nil {
		return Bounded(ctx, nil, call)
	}
	if ctx.Done() != nil {
		var zero T
		if err := awaitConnected(ctx, conn); err != nil {
			return zero, false, err
		}
		if ctx.Err() != nil {
			return zero, false, endedUnsent(ctx, conn)
		}
	}
	return boundedBeside(ctx, func() connWatch {
		// A connection no client serves with gets the zero watch, which follows none.
		watch, _ := watchOwnedConnection(conn)
		return watch
	}, call)
}

// BoundedOnConnection is BoundedOn for a call on client's connection, the one client serves with
// as the call starts, from a caller that holds the client rather than a handle opened on that
// connection: a call that reaches its bucket through a handle it opens itself (roles.Buckets opens
// its handle inside the read it bounds), or any other JetStream call. A client with no connection
// is waited for as Bounded waits.
//
// As BoundedOn does, it reads no state of nats.go's on the caller's goroutine, and call starts at
// once: the watch's reconnect count (watchConnection) and each later read of whether the
// connection is lost (connWatch.lostRequest) wait for nats.go's connection lock, which nats.go
// holds through a reconnect's dial and handshake. So the watch is taken on a goroutine of its own
// beside call and read on another (connWatch.bound), and the wait ends at ctx's end however long
// nats.go holds that lock: a roles.Buckets read made during a held handshake begins its bucket's
// open and answers its caller at its own bound (TestABucketsOpenHoldsNoLockAcrossAHeldHandshake).
// The cost is the order of the watch and the send: a reconnect after call sent its request and
// before the watch read the count is not seen, and the call is then waited for until ctx ends, as
// Bounded waits. That window is the time from the send to the watch's read, which only nats.go's
// lock stretches; a request sent while a handshake holds the lock waits for it too and goes out
// after the reconnect, which the count then includes. The one caller, roles.Buckets, hands it
// within's ctx: readTimeout (2 s) from the read's start, or the caller's own deadline when that is
// sooner (Dispatch's outbox resolving a role's holder, roles.ResolveHolder: one such read of the
// claim and one of the holder's session). So a loss missed that way costs one read at most 2 s,
// where a loss seen costs it the reconnect.
func BoundedOnConnection[T any](ctx context.Context, client *Client, call func() (T, error)) (T, bool, error) {
	return boundedBeside(ctx, client.watchConnection, call)
}

// boundedBeside is the wait of BoundedOn and BoundedOnConnection: call starts at once on a
// goroutine of its own, watch, which reads nats.go's state, runs on another, and the wait ends at
// the first of call's answer, ctx's end and the loss of the connection the watch follows, which
// connWatch.bound reads on a third. An answer ready when ctx ends or the loss is seen wins over
// both, as one ready when ctx ends wins in Bounded: a select chooses at random among the cases
// that are ready, so the answer is read once more before either ends the wait. ctx wins over a
// loss seen at the same moment, and the abandoned call runs on to its own end, as Bounded's does.
// A watch on no connection follows none, and call is then waited for as Bounded waits.
func boundedBeside[T any](ctx context.Context, watch func() connWatch, call func() (T, error)) (T, bool, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, false, err
	}
	type answer struct {
		value T
		err   error
	}
	answers := make(chan answer, 1)
	watches := make(chan connWatch, 1)
	go func() { watches <- watch() }()
	go func() {
		value, err := call()
		answers <- answer{value: value, err: err}
	}()
	// lost stays nil, and so never ready, until the watch is taken on a connection.
	var lost <-chan struct{}
	stop := func() {}
	defer func() { stop() }()
	// ready is call's answer when it is already in answers, which a select over ctx's end or the
	// loss can choose ahead of it.
	ready := func() (answer, bool) {
		select {
		case got := <-answers:
			return got, true
		default:
			return answer{}, false
		}
	}
	for {
		select {
		case got := <-answers:
			return got.value, true, got.err
		case <-ctx.Done():
			if got, ok := ready(); ok {
				return got.value, true, got.err
			}
			return zero, false, ctx.Err()
		case taken := <-watches:
			if taken.conn == nil {
				continue
			}
			var bounded context.Context
			bounded, stop = taken.bound(ctx)
			lost = bounded.Done()
		case <-lost:
			if got, ok := ready(); ok {
				return got.value, true, got.err
			}
			// bounded ends with ctx too, and ctx wins over a loss seen at the same moment.
			if err := ctx.Err(); err != nil {
				return zero, false, err
			}
			return zero, false, fmt.Errorf("bus: a JetStream call: %w", ErrRequestLostWithConnection)
		}
	}
}

// RequestOnConnection makes request, a JetStream request on client's connection that waits on the
// context it is handed (a nats.Context option of the legacy JetStream context), in the caller's
// goroutine: it answers request's own answer, ctx's error when ctx ends first, and an error
// wrapping ErrRequestLostWithConnection as soon as the connection is lost (replaced, closed, or
// reconnected in place) before the answer comes, so a caller that retries sends it again on the
// connection that came back at once rather than at the request's deadline. A close, and so the
// replacement that follows one, and a ForceReconnect are the exception: nats.go fails the waiting
// request itself before it runs the callback the watch hears, with nats.ErrConnectionClosed after
// a close and nats.ErrDisconnected after a ForceReconnect (BoundedOn), and this answers that error
// when it comes before the watch sees the event. The context request is handed ends at that loss,
// and request returns when its context ends, so nothing it sent waits on past this call. It takes
// no deadline of its own: a deadline ctx carries is request's bound, and a request on a context
// without one waits the JetStream context's MaxWait, as it does without this. A client with no
// connection hands request ctx itself. The watch's read of the connection waits for nats.go's
// connection lock, so it is made within ctx (watchConnectionWithin): a read ctx ends first sends
// nothing and answers as a wait for a reconnecting connection that ctx ended.
func RequestOnConnection[T any](ctx context.Context, client *Client, request func(context.Context) (T, error)) (T, error) {
	watch, read := client.watchConnectionWithin(ctx)
	if !read {
		var zero T
		return zero, reconnectWaitEnded(ctx)
	}
	if watch.conn == nil {
		return request(ctx)
	}
	requestCtx, stopWatching := watch.bound(ctx)
	defer stopWatching()
	value, err := request(requestCtx)
	if err != nil && ctx.Err() == nil && lostWithConnection(requestCtx) {
		var zero T
		return zero, fmt.Errorf("bus: a JetStream call: %w", ErrRequestLostWithConnection)
	}
	return value, err
}

// watchOwnedConnection watches conn through the client that serves with it (clientOwning), and
// reports false when no client does, or when that client serves with another connection by the
// time the watch reads it.
func watchOwnedConnection(conn *nats.Conn) (connWatch, bool) {
	owner := clientOwning(conn)
	if owner == nil {
		return connWatch{}, false
	}
	watch := owner.watchConnection()
	if watch.conn != conn {
		return connWatch{}, false
	}
	return watch, true
}

// RefusesRead answers the refusal a Get of key through this handle would answer before anything is
// sent, and nil when a read of key would reach the bucket. It sends nothing itself.
//
// It is for a caller holding a key it got from a scan of the bucket rather than from a read of the
// key: a listing names keys this build may be unable to read, and such a caller holds no refusal to
// classify them by, so it asks this instead and tells a key this build cannot read from an ordinary
// one without a round trip. What it answers is exactly the refusal Get answers before sending, so
// the two cannot drift silently: Get's own check first, then nats.go's key alphabet, which this
// package copies as natsKeyValid because nats.go's keyValid is unexported.
// TestRefusesReadAnswersTheSameRefusalAGetOfTheKeyAnswers is what pins that copy, against the
// refusal a real Get answers.
func (kv KeyValue) RefusesRead(key string) error {
	if err := kv.check(key, getOverhead(kv.Bucket())); err != nil {
		return err
	}
	if !natsKeyValid(key) {
		return invalidKey(key, nats.ErrInvalidKey)
	}
	return nil
}

// RefusesWrite answers the refusal a Put, PutString, Create or Update of key through this handle
// would answer before anything is sent, and nil when a write of key would reach the bucket. It
// sends nothing itself.
//
// It is for a caller that builds a key from text it does not control and must know, before it
// acts, whether this build can ever write that key, rather than meet the refusal partway through
// its writes: the webhook redelivery sweep keys a delivery by the GUID GitHub gave it, and leaves
// out a delivery whose keys the bucket refuses. What it answers is exactly the refusal a write
// answers before sending, so the two cannot drift silently: the writes' own check first (write),
// then nats.go's key alphabet (natsKeyValid), as RefusesRead answers for a read. A write's bound
// is tighter than a read's (watchOverhead against getOverhead), so a key RefusesRead takes may be
// one RefusesWrite refuses. TestRefusesWriteAnswersTheSameRefusalAPutOfTheKeyAnswers is what pins
// it, against the refusal a real Put answers.
func (kv KeyValue) RefusesWrite(key string) error {
	if err := kv.write(key); err != nil {
		return err
	}
	if !natsKeyValid(key) {
		return invalidKey(key, nats.ErrInvalidKey)
	}
	return nil
}

// natsKeyValid copies nats.go's keyValid, which every KV call there runs on
// an exact key, refusing it locally without sending anything: a key is valid when it is not empty,
// neither starts nor ends in a dot, and holds only `-`, `/`, `_`, `=`, `.`, a letter or a digit
// (its `validKeyRe`). The copy exists because keyValid is unexported, so a caller that asks
// what a read or a write would be refused for (RefusesRead, RefusesWrite) cannot ask nats.go
// itself.
func natsKeyValid(key string) bool {
	if key == "" || key[0] == '.' || key[len(key)-1] == '.' {
		return false
	}
	for i := range len(key) {
		switch c := key[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '-', c == '/', c == '_', c == '=', c == '.':
		default:
			return false
		}
	}
	return true
}

// GetRevision gets key by revision, which names the revision rather than the key in its subject, so
// only nats.go's alphabet check refuses a key here.
func (kv KeyValue) GetRevision(key string, revision uint64) (nats.KeyValueEntry, error) {
	entry, err := refusedAfterOn(kv, kv.revisionSubjects, func() (nats.KeyValueEntry, error) { return kv.legacy.GetRevision(key, revision) })
	return entry, kvAnswer(key, err)
}

func (kv KeyValue) Put(key string, value []byte) (uint64, error) {
	if err := kv.write(key); err != nil {
		return 0, err
	}
	revision, err := refusedAfterOn(kv, kv.keySubjects(key), func() (uint64, error) { return kv.legacy.Put(key, value) })
	return revision, kv.tooLarge(key, len(value), kvAnswer(key, err))
}

func (kv KeyValue) PutString(key string, value string) (uint64, error) {
	if err := kv.write(key); err != nil {
		return 0, err
	}
	revision, err := refusedAfterOn(kv, kv.keySubjects(key), func() (uint64, error) { return kv.legacy.PutString(key, value) })
	return revision, kv.tooLarge(key, len(value), kvAnswer(key, err))
}

// Create writes value under key when the bucket holds no value for it. A key whose newest entry is
// a delete or purge marker holds none: nats.go's Create, refused over the marker, reads the key
// again and updates at the marker's revision (nats.go@v1.55.0 kv.go:729-739). So it is the write
// of a caller to which a deleted key is a key never written - a spent DPoP proof - and not of one
// whose write must land only over the entry a read of its own found: such a caller reads with
// GetLatest and writes with Update at the revision that read answered, 0 for no entry at all.
func (kv KeyValue) Create(key string, value []byte) (uint64, error) {
	if err := kv.write(key); err != nil {
		return 0, err
	}
	revision, err := refusedAfterOn(kv, kv.keySubjects(key), func() (uint64, error) { return kv.legacy.Create(key, value) })
	return revision, kv.tooLarge(key, len(value), kvAnswer(key, err))
}

// Update writes value under key only while the key's newest entry is the one at revision last, a
// delete or purge marker's included, and at last 0 only while the key has no entry at all
// (nats.go's update sends Nats-Expected-Last-Subject-Sequence for every revision, 0 included,
// kv.go:784-804). A refusal matches nats.ErrKeyExists whichever wrong-last-sequence answer the
// stream sent: nats.go wraps both in nats.ErrKeyRevisionMismatch (kv.go:766-773), and a single
// server's (10071) matches nats.ErrKeyExists by its code, while a clustered stream's answer for a
// key a write to which is still in process (10164) does not, so it is wrapped here as nats.go's
// Create wraps it (kv.go:741-750).
func (kv KeyValue) Update(key string, value []byte, last uint64) (uint64, error) {
	if err := kv.write(key); err != nil {
		return 0, err
	}
	revision, err := refusedAfterOn(kv, kv.keySubjects(key), func() (uint64, error) { return kv.legacy.Update(key, value, last) })
	if errors.Is(err, nats.ErrKeyRevisionMismatch) && !errors.Is(err, nats.ErrKeyExists) {
		err = fmt.Errorf("%w: %w", err, nats.ErrKeyExists)
	}
	return revision, kv.tooLarge(key, len(value), kvAnswer(key, err))
}

// IsCASConflict reports whether err is JetStream's refusal of a conditional write over a record
// another write moved, as opposed to a transport or storage failure: a Create of a key that is
// there, an Update, Delete or Purge at a revision that is no longer the key's last
// (nats.LastRevision), or a publish whose expected last sequence for its subject did not match
// (PublishCursorAt). JetStream answers each with wrong last sequence, error 10071; the leader of a
// stream of more than one copy answers 10164 instead to a write that meets another write of the
// same subject still being replicated (nats-server's checkMsgHeadersPreClusteredProposal), which
// is how a loser of a race on a replicated bucket is answered when it reaches the leader before the
// winner has landed. nats.go v1.55.0 names a Create's conflict nats.ErrKeyExists and an Update's,
// Delete's or Purge's nats.ErrKeyRevisionMismatch, under either code, but nats.ErrKeyExists itself
// matches an error by its code, 10071 alone: a lost Delete or Purge on a replicated bucket is not
// nats.ErrKeyExists. This package's Update is the exception: it wraps its refusal in
// nats.ErrKeyExists whichever code the stream sent (Update). A conflict is therefore asked of this
// and never of nats.ErrKeyExists. A publish's 10164 nats.go names nothing, so it is matched by its
// code.
func IsCASConflict(err error) bool {
	return errors.Is(err, nats.ErrKeyExists) || errors.Is(err, nats.ErrKeyRevisionMismatch) || errors.Is(err, wrongLastSequenceReplicated)
}

// wrongLastSequenceReplicated is JetStream's wrong last sequence as the leader of a replicated
// stream answers a write that met another write of its subject still being replicated: error
// 10164, which nats.APIError's Is matches by code.
var wrongLastSequenceReplicated = &nats.APIError{Code: 400, ErrorCode: nats.JSErrCodeStreamWrongLastSequenceConstant}

func (kv KeyValue) Delete(key string, opts ...nats.DeleteOpt) error {
	if err := kv.check(key, putOverhead(kv.Bucket())); err != nil {
		return err
	}
	_, err := refusedAfterOn(kv, kv.keySubjects(key), func() (struct{}, error) { return struct{}{}, kv.legacy.Delete(key, opts...) })
	return kvAnswer(key, err)
}

// ReadStored is key's newest record, read by a direct get and read again from the stream's leader
// (GetFromLeader) when readable refuses its value. A value that is no record of key can be a copy
// the server stored from another key's record, which carries its source's Nats-Sequence header
// ahead of its own, so the revision a direct get reports for it is the source's, and a write or a
// delete fenced on that revision is refused at every attempt; the leader's read reports the
// sequence the value is really stored at. A nil readable takes every value, and so never reads
// the leader. Its errors are Get's, and GetFromLeader's for the second read, whose answer is
// returned whether readable takes it or not.
func (kv KeyValue) ReadStored(ctx context.Context, key string, readable func(value []byte) bool) (nats.KeyValueEntry, error) {
	entry, err := kv.Get(key)
	if err != nil || readable == nil || readable(entry.Value()) {
		return entry, err
	}
	return kv.GetFromLeader(ctx, key)
}

// DeleteAtRead deletes key at the revision the stream's leader reports for it (ReadFromLeader), so
// a write that lands in between is kept, and answers what it deleted as the leader classified it
// (LeaderEntry): a writer's put (LeaderPut) with the revision the delete was fenced on and the value,
// which a caller reads to remove what that value named (store's interest record chunks); a put the
// server wrote (LeaderServerWritten) with the sequence it was deleted at and no value, since a
// message no writer stored names nothing a caller removes; and the zero LeaderEntry when it deleted
// nothing it read. The read is the leader's and never a direct get: on a replicated bucket a direct
// get is answered by any copy near enough to current (Get), and a copy that has not applied the
// registration made a moment ago answers that the key is absent, so the delete a session's stop asks
// for would be dropped and its record kept until it expires. The leader holds every write the bucket
// took. It reports a record the server wrote, which a direct get can report at another stream's
// sequence, at the sequence it is stored at, so it is deleted there like any other record. A delete
// the bucket refuses at that revision is a write that landed between the read and the delete, and
// the refusal stands, that writer's record kept (DeleteAt), unless DeleteAt's own leader read finds
// a record the server wrote since, which it deletes and this answers as LeaderServerWritten. A
// writer's put the leader answers can still be no record of key - a writer of the bucket can store
// a copy of another key's value under it, another session's manifest among them - so a caller acts
// on the value only behind a guard of its own (store's deleteInterest deletes chunks only for a
// cached row of the same generation; session's Delete reads only the revision).
//
// A key the read finds missing, or holding a delete or purge marker, is deleted at no revision at
// all, which fences nothing: nats.go sends no expected-last-subject-sequence header for revision
// 0, so that delete would take whatever the bucket holds, and a write that landed between the read
// and it - a registration storing the row this delete read none of - would be deleted whole. So no
// delete is made for it: the answer is the zero LeaderEntry, and there is nothing there to remove.
//
// A key it may not read (ErrRefused) it may not write either, since a write is held to the longest
// bound and nats.go refuses a key outside its alphabet everywhere, so nothing can land in between:
// that key is deleted at no revision, answered as the zero LeaderEntry, which removes a key an
// earlier build stored past the write bound, and a key outside the alphabet is refused by the delete
// too.
func (kv KeyValue) DeleteAtRead(ctx context.Context, key string) (LeaderEntry, error) {
	leader, err := kv.ReadFromLeader(ctx, key)
	switch {
	case errors.Is(err, ErrRefused):
		return LeaderEntry{}, kv.Delete(key)
	case err != nil:
		return LeaderEntry{}, err
	case leader.Kind == LeaderAbsent || leader.Kind == LeaderMarker:
		return LeaderEntry{}, nil
	}
	revision, err := kv.DeleteAt(ctx, key, leader.Revision)
	if revision != leader.Revision {
		// DeleteAt's fallback took a record the server wrote since the read, at its own sequence:
		// the record read is gone, and what was deleted names nothing a caller removes.
		leader = LeaderEntry{Kind: LeaderServerWritten, Revision: revision}
	}
	return leader, err
}

// DeleteAt deletes key fenced on revision, the revision a read of the key reported, and returns the
// revision the delete landed at. A delete the bucket refuses as a compare-and-swap conflict
// (IsCASConflict: wrong last sequence, 10071, or 10164 from a replicated bucket whose winning write
// is still being replicated) is followed by one read of the key from the stream's
// leader: a record the server wrote (ReadFromLeader, LeaderServerWritten), which a direct get reports at another
// stream's sequence however its value reads, is deleted at the sequence it is stored at and that
// sequence returned; any other compare-and-swap refusal is returned as its error with revision, a
// write that landed between the read and the delete being kept. A delete refused for any other
// reason is that error.
func (kv KeyValue) DeleteAt(ctx context.Context, key string, revision uint64) (uint64, error) {
	err := kv.Delete(key, nats.LastRevision(revision))
	if err == nil || !IsCASConflict(err) {
		return revision, err
	}
	// A record the server wrote, which a direct get reports at another stream's sequence however
	// its value reads (ReadFromLeader, LeaderServerWritten), is deleted at the sequence the leader
	// reports it stored at, fenced there. Any other newest message - a writer's record, a marker,
	// none - and a leader read that failed, leave the refusal standing for the caller to answer.
	if leader, readErr := kv.ReadFromLeader(ctx, key); readErr == nil && leader.WrittenByServer() {
		return leader.Revision, kv.Delete(key, nats.LastRevision(leader.Revision))
	}
	return revision, err
}

func (kv KeyValue) Purge(key string, opts ...nats.DeleteOpt) error {
	if err := kv.check(key, putOverhead(kv.Bucket())); err != nil {
		return err
	}
	_, err := refusedAfterOn(kv, kv.keySubjects(key), func() (struct{}, error) { return struct{}{}, kv.legacy.Purge(key, opts...) })
	return kvAnswer(key, err)
}

// Status reads the bucket's status through the legacy handle, which waits out that handle's
// JetStream MaxWait: the open-time read of a bucket's TTL and a store's health probe, whose
// openers chose that wait. A read held to RequestTimeout instead is ReadStreamState. A read while
// the bus reconnects fails as ErrReconnecting (Reconnecting).
func (kv KeyValue) Status() (nats.KeyValueStatus, error) {
	status, err := refusedOn(kv, []string{jsAPI("STREAM.INFO", "KV_"+kv.Bucket())}, kv.legacy.Status)
	return status, Reconnecting(err)
}

// Bounded is call, a bucket call on conn that takes no context, as a caller holding ctx waits for
// it: nats.go's KV reads, writes and deletes take none and wait out the JetStream MaxWait (10 s), so
// the wait ends at the earlier of call's answer and ctx's end. conn is the connection the bucket's
// handle is on (KeyValue.Conn), and nil waits for none.
//
// call starts only once conn can take it. While nats.go reconnects conn, which with the reconnect
// buffer off refuses every send at once, call waits for the connection within ctx
// (awaitConnected). A ctx that ends in that wait starts no call: answered is false, and err is
// ErrReconnecting with ctx's error, `bus: NATS is reconnecting: context deadline exceeded`, so the
// caller's answer says why the bus did not answer. ctx is read again once the wait ends, before
// the call starts, so a call never starts after its caller's ctx has ended. A ctx found ended
// there starts no call either, and its err is the same ErrReconnecting while nats.go reconnects
// conn, and ctx's bare error while nats.go is not connecting or reconnecting conn (endedUnsent). A
// connection that drops again after the wait refuses the call itself, which a KeyValue call names
// ErrReconnecting (kvAnswer).
//
// The wait and endedUnsent read conn's state, and each read waits for nats.go's connection lock,
// which nats.go holds through a reconnect's dial and handshake. So each read is made on a goroutine
// of its own and waited for within ctx (readWithin). A call made during a handshake waits for the
// connection as a call made between two attempts does: when ctx ends first, it starts no call, and
// its err is the same ErrReconnecting, at ctx's end. Each read is given ConnLockWait however soon
// ctx ends, so a connection whose lock is free gives the answers above under any ctx, and a call
// made during a handshake under a ctx that ends sooner answers once ConnLockWait has passed. A read
// left running when Bounded returns ends when nats.go lets the lock go, and changes nothing.
//
// A start's waits on the cluster pass a nil conn (sentAgain, limitedRead, updateStream and the
// stream ensure's migrate and purge): their requests go through a JetStream context that names a
// send nats.go refuses while it reconnects (namedRequests), so such a send fails at once as
// ErrReconnecting, and the step ends on that answer as it ends on any answer that is not a silence
// (unanswered). A call that waits for its client's connection itself passes a nil conn too: a send
// window's first pin (window.pinFirst). So does a call that reads its connection's state itself, an
// intake's flush of its hand-backs (delivery's flushHandBacks). A read of roles.Buckets, which
// begins its bucket's open at once (roles.within), waits for no connection either: it is bounded
// on its client's connection (BoundedOnConnection). The listener's flush that /healthz and
// /readyz share passes a nil conn too (cmd/listener busAnswers): a flush takes nats.go's connection lock
// before it waits on its context, and again to forget its PING once that context ends, so a
// reconnect's handshake would otherwise hold the check past its budget. A call on a bucket
// handle that must also end at its connection's loss is BoundedOn, which waits for the connection
// as this does before it starts the call.
// A stored JetStream publish (sendStored) and a legacy JetStream read (namedRead) pass a nil conn
// too: nats.go takes its connection lock to remove the request's reply entry when ctx ends.
//
// Once call has started, answered is false when ctx ended first, and err is then ctx's error; the
// abandoned call runs on to its own end and its answer is dropped. So a write or a delete that was
// sent may still land after the caller has answered (each caller says why that is safe), and one
// still waiting for the connection when ctx ended was never sent and never lands. A ctx that can
// never end (context.Background, which a caller with no request behind it passes) is simply call,
// in this goroutine, with no wait: there is no deadline to wait within, so a call on a
// reconnecting connection fails at once as ErrReconnecting. A background loop is not such a
// caller: the role claim reaper passes its own loop's ctx, which the listener's shutdown ends
// under a pass in flight or a wait (store.StartRoleClaimReaper).
// An answer ready when ctx ends wins over ctx's error.
func Bounded[T any](ctx context.Context, conn *nats.Conn, call func() (T, error)) (value T, answered bool, err error) {
	if ctx.Done() == nil {
		value, err = call()
		return value, true, err
	}
	if err := awaitConnected(ctx, conn); err != nil {
		return value, false, err
	}
	if ctx.Err() != nil {
		return value, false, endedUnsent(ctx, conn)
	}
	type answer struct {
		value T
		err   error
	}
	answers := make(chan answer, 1)
	go func() {
		value, err := call()
		answers <- answer{value: value, err: err}
	}()
	select {
	case got := <-answers:
		return got.value, true, got.err
	case <-ctx.Done():
		// The first select can choose ctx.Done even when the answer is ready.
		select {
		case got := <-answers:
			return got.value, true, got.err
		default:
			return value, false, ctx.Err()
		}
	}
}

// StreamState is what one STREAM.INFO read says about the stream behind a KV bucket: its name, the
// sequence space it holds, how many messages are in it, when it was created and how long it keeps
// a message (its MaxAge, the bucket's TTL; 0 keeps them for good). A KV revision is a stream
// sequence, so a caller comparing revisions against the bucket's sequence space reads them from
// here.
type StreamState struct {
	Name     string
	FirstSeq uint64
	LastSeq  uint64
	Msgs     uint64
	Created  time.Time
	MaxAge   time.Duration
}

// ReadStreamState reads the stream behind kv (one STREAM.INFO) through its jetstream context,
// within RequestTimeout (WithBucketReadTimeout's bound where the owning client set one) and ctx,
// fetching the stream afresh so no read shares state with another
// (KeyValue.streams): the read before every watcher a kvwatch.Watcher installs, its stream probe,
// gate, completion check and Check, and each read of the interest marker collector. The legacy
// handle's Status would wait out that handle's JetStream MaxWait, which its opener chose for its
// own reads, however short, so this read bounds itself. A stream that is gone is
// nats.ErrStreamNotFound, however the jetstream package names it.
func (kv KeyValue) ReadStreamState(ctx context.Context) (StreamState, error) {
	ctx, cancel := clock.WithShownTimeout(kv.owner.ownClock(), ctx, kv.owner.ownBucketReadTimeout())
	defer cancel()
	stream, err := refusedOn(kv, []string{jsAPI("STREAM.INFO", "KV_"+kv.Bucket())}, func() (jetstream.Stream, error) {
		return kv.streams.Stream(ctx, "KV_"+kv.Bucket())
	})
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return StreamState{}, fmt.Errorf("read the stream of KV bucket %s: %w: %w", kv.Bucket(), nats.ErrStreamNotFound, err)
	}
	if err != nil {
		return StreamState{}, Reconnecting(err)
	}
	info := stream.CachedInfo()
	return StreamState{
		Name:     info.Config.Name,
		FirstSeq: info.State.FirstSeq,
		LastSeq:  info.State.LastSeq,
		Msgs:     info.State.Msgs,
		Created:  info.Created,
		MaxAge:   info.Config.MaxAge,
	}, nil
}

// ReadHistory reads every revision of key the bucket holds, oldest first, through a watch of the key
// with its history included (WatchKeys), the watch nats.go's History runs on the legacy watcher
// (KeyValue says why that one never runs), read through firstDelivery. ctx bounds the whole read,
// the watch's create included: nats.go ends the watch's subscription when ctx ends. A key with no
// revision is nats.ErrKeyNotFound, as nats.go's History answers. A watch that ends before it has
// delivered every revision -- ctx ended, or its subscription did -- is an error rather than the
// revisions that arrived, which is what nats.go's History would return: a caller that takes the
// last one for the key's latest would take an older revision for it.
func (kv KeyValue) ReadHistory(ctx context.Context, key string) ([]jetstream.KeyValueEntry, error) {
	var entries []jetstream.KeyValueEntry
	complete, err := kv.firstDelivery(ctx, key, func(entry jetstream.KeyValueEntry) {
		entries = append(entries, entry)
	}, jetstream.IncludeHistory())
	if err != nil {
		return nil, err
	}
	if !complete {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("read the history of key %s of KV bucket %s: %w", key, kv.Bucket(), err)
		}
		return nil, fmt.Errorf("read the history of key %s of KV bucket %s: the watch ended after %d revisions, before it had delivered them all", key, kv.Bucket(), len(entries))
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("read the history of key %s: %w", key, nats.ErrKeyNotFound)
	}
	return entries, nil
}

// firstDelivery reads the first delivery of one watch of the KV key pattern keys (WatchKeys, with
// opts), handing take each entry it delivers, in order, up to the nil entry nats.go ends that
// delivery with. It is the one read of a watch's first delivery, ReadHistory's and newestWatched's
// for HeldEntries, so the rules such a read keeps hold in one place. The watch runs in a context
// derived from ctx and cancelled as the read returns, since nats.go parks a goroutine on the
// watch's context until it ends (WatchKeys). At the nil entry the watch is stopped and read until
// its updates close (DrainWatcher), on a goroutine of its own so the caller has its answer without
// waiting for the subscription's end: nats.go's delivery blocks on a full 256-entry buffer holding
// the watcher's lock, so a watcher stopped and left unread parks its subscription's goroutine for
// good. It answers WatchKeys' error unchanged, and complete false with no error where the updates
// close before the nil entry, because ctx ended or the watch's subscription did. The caller reads
// its own ctx to tell the two apart, since the watch's context ends before the read returns only
// when ctx does, and words its own error, naming what it read and how much of it arrived.
func (kv KeyValue) firstDelivery(ctx context.Context, keys string, take func(jetstream.KeyValueEntry), opts ...jetstream.WatchOpt) (complete bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	watcher, err := kv.WatchKeys(ctx, keys, opts...)
	if err != nil {
		return false, err
	}
	for entry := range watcher.Updates() {
		if entry != nil {
			take(entry)
			continue
		}
		_ = watcher.Stop()
		go DrainWatcher(watcher)
		return true, nil
	}
	return false, nil
}

// DrainWatcher reads watcher's updates until nats.go closes them, which it does once the
// subscription a stop ended has delivered what it held: nats.go's delivery blocks holding the
// watcher's lock on a full 256-entry buffer, so a watcher stopped and left unread parks its
// subscription's goroutine for good. firstDelivery (the reads of ReadHistory and HeldEntries),
// kvwatch's scans and the watchers kvwatch stops all read theirs through it.
func DrainWatcher(watcher jetstream.KeyWatcher) {
	for range watcher.Updates() {
	}
}
