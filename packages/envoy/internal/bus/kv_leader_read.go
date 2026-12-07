// The leader-answered reads of one key of a KV bucket, beside their test, each read so because a
// copy behind the leader, which a direct get may reach, would answer it wrongly, and because only
// the leader's answer reports every message at the sequence it is stored at and carries no header
// but those it is stored with (a direct get adds the server's own after them, and nats.go reads the
// first Nats-Sequence, which a message the server copied under the key carries from its source):
// KeyValue.GetFromLeader, whose callers decide a delete or a release on the strength of a key
// being absent (session.SessionRegistry.RefreshFromLeader, for the delete of a session's consumer
// and the interest and role claim reapers, and internal/session's readForStop, for a conditional
// stop), whether a claim takes a role from its holder or is written for its claimant
// (RefreshFromLeader again: a soft claim's reads of the holder, and the claim route's read of its
// claimant), which client instance a delete names (RefreshFromLeader again: the registration view
// of GET /v1/registry/<id>, whose caller names the id it reads in the delete that follows), the
// revision a write or a delete is fenced on (KeyValue.ReadStored, and store's latestStored),
// whether a CI record's change is declined and the revision its retry writes at,
// and whether a settlement's claim still holds before it is published (internal/cistore's
// Store.casState and Store.ClaimStillHeld, each passing context.Background, so RequestTimeout
// alone bounds it), and which session holds a Legion controller's notice lane, which decides a
// session's consumer filter (store's roleClaimFromLeader, under Registry.ReadLaneHolders);
// KeyValue.NewestFromLeader and KeyValue.ReadFromLeader, whose callers decide a delete or the
// revision a write is fenced on, and who holds a role, for the session relay's judgement of a role
// message and the kept lane's handover (store.Registry.RoleClaimFromLeader); and
// KeyValue.GetLatestFromLeader, whose one caller, internal/session's readLatest, reads it for the
// revision a conditional write that lost to another writes at next (session.SessionRegistry's
// registration writes), for the record each pass of a rewrite of a session's entry decides from
// and the revision it writes at, its first pass included, before any write was lost
// (SessionRegistry.PutClearingGap, SetRepositoryGap, ClearRepositoryGap and RenewWithin), and for
// SessionRegistry.StoredByWriter, whose callers decide whether the edge listener shows a session,
// sends to it or names it as a role's holder (cmd/listener's project_scope.go). Each of them makes
// one stream message get of the key's newest message (leaderMessage), and GetLatest's marker read
// reads the key's newest message too (newestMessage). KeyValue.GetRevisionFromLeader, which reads
// one revision of a key, makes its stream message get through leaderMessage as well, read from the
// leader because a listener's grant holds no direct get by sequence; its one caller,
// internal/cistore's Store.storedAt, reads a CI record whole at the revision a row of it was made
// from.
//
// Three deletes are decided from a copy - a store's cache, fed by its watcher of the bucket, or
// the list of chunk markers that watcher delivered - and not from the leader, and no
// compare-and-swap refuses them where that copy is behind:
//   - The collection of chunks no record names (internal/kvchunk, store's collectInterestChunks
//     and session's collectChunks). No read of one key proves that no manifest of the bucket
//     names a chunk, so the cache decides, and only for a chunk its copy has held for
//     kvchunk.Grace (10 minutes) while no record named it, and only in a pass whose copy follows
//     the bucket and whose current read has itself applied the bucket stream's last sequence,
//     read at the pass's start, within kvchunk.WriteBound (1 minute) (kvchunk.CollectionReady,
//     which says why that names every chunk a manifest stored before that read of the stream
//     names, and kvwatch.Watcher.WaitCaughtUp the one window it waits out: a manifest the
//     replaced watcher delivered and the current read swept; a pass whose copy stays behind is
//     skipped with a WARN).
//   - A known-session write's delete of the chunks of the record it replaces (session's
//     KnownSessions.writeWithin, through kvchunk.Write), whose layout is this listener's copy of
//     that record. The record's head is written only at the revision the write read (kv.Update
//     at the registration's admission revision or at the revision a leader read answered, or
//     kv.Create for a key that holds nothing), and that revision fences the head alone, not this
//     delete. Every generation is unique to one write, which names its chunks by a
//     crypto/rand generation of its own. This listener's copy saw the head whose chunks it deletes
//     before this write's own head landed, so that head comes earlier in the bucket than this
//     write's head, and no later write names that generation again; the delete is made only once
//     this write's head has landed, so no head of this record's key names the generation it
//     deletes. The chunks of a head the copy had not taken, which landed between the two, are left
//     for the collection, and so is a generation another record of the copy names (session's
//     ownLayout). The delete is safe so far as the copy holds every head that names the
//     generation: a manifest copied under another key, which any writer of the bucket can store
//     and the server stores as its answer to a direct get that names that key's subject as its
//     reply, still names the generation while this listener's copy has not taken it, and its
//     chunks are deleted under it, so that key then reads as a damaged record. No record a write
//     of this build stored loses a chunk so. Session's
//     TestAKnownSessionWriteFromACopyBehindTheBucketDeletesOnlyChunksNoHeadNames pins it.
//   - The known-session store's purge of the markers its chunk keys' deletes left (session's
//     purgeChunkMarkers, kvchunk.PurgeMarkers), each one its watcher was delivered
//     kvchunk.MarkerGrace (5 minutes) ago or more. A chunk key is never written again, since each
//     write names a new generation, so the purge of a deleted chunk's subject takes no chunk a
//     record names; and the grace is long enough that every running listener's watcher has been
//     delivered the delete and dropped the chunk from its copy, so the purge takes nothing a copy
//     still holds. A watcher that missed the delete drops the chunk at its next read of the bucket.
//
// A reaper's delete of a record its copy judged gone (session's SessionRegistry.deleteGone, store's
// reapInterest) and an interest write's delete of the chunks of the row it replaced (store's
// putInterestAt) are judged on a copy too, but the bucket decides each: the delete, or the write,
// is a compare-and-swap at the revision the judgement read, which the bucket refuses once another
// write has landed since, and the chunks it leaves unnamed are deleted only once it has landed.
// The interest marker collector's purge is decided from the stream itself, its own scan of the
// bucket and two reads of the stream's state, not from a store's cache (store's
// interestMarkerCollector).

package bus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/clock"
)

// kvOperationHeader is the header nats.go marks a KV delete or a KV purge marker with, and
// kvDeleteMarker and kvPurgeMarker are the two values it writes (nats.go@v1.55.0 kv.go:304-306).
// A read that takes a key's newest message from the bucket's stream itself (NewestFromLeader, and
// the marker read of KeyValue.GetLatest) reads them for itself, where nats.go's Get reads them on
// its caller's behalf and reports either marker as a key that is not there.
const (
	kvOperationHeader = "KV-Operation"
	kvDeleteMarker    = "DEL"
	kvPurgeMarker     = "PURGE"
)

// kvOperation is the KV operation a message of a bucket's stream records, read from its
// KV-Operation header: a delete or a purge marker, and a put for every other message.
func kvOperation(header nats.Header) nats.KeyValueOp {
	switch header.Get(kvOperationHeader) {
	case kvDeleteMarker:
		return nats.KeyValueDelete
	case kvPurgeMarker:
		return nats.KeyValuePurge
	}
	return nats.KeyValuePut
}

// newestMessage is key's newest message in the bucket's stream, the one GetLastMsg sent with opts
// answers for the key's subject `$KV.<bucket>.<key>`, and whether it is a delete or purge marker:
// the read GetLatest's marker read (newestMarker) makes. It goes out on the legacy JetStream
// context of the connection this handle reads the bucket's stream through; building one sends
// nothing, so each read builds its own rather than keep one on the handle. Its read names a
// refusal while nats.go reconnects (namedRequests). A subject that holds no message answers
// nats.ErrMsgNotFound, and every other error is nats.go's own, which its caller names.
func (kv KeyValue) newestMessage(key string, opts ...nats.JSOpt) (*nats.RawStreamMsg, bool, error) {
	js, err := JetStreamOn(kv.streams.Conn())
	if err != nil {
		return nil, false, err
	}
	bucket := kv.Bucket()
	message, err := js.GetLastMsg("KV_"+bucket, "$KV."+bucket+"."+key, opts...)
	if err != nil {
		return nil, false, err
	}
	return message, kvOperation(message.Header) != nats.KeyValuePut, nil
}

// leaderEntry is one message of a key, read from the bucket's own stream, as the nats.KeyValueEntry
// Get or GetRevision answers for that key: the bucket, the key, the value, the stream sequence that
// is the key's revision, the time the stream stored it, and whether it is a put, a delete marker or
// a purge marker. entryOf builds it for NewestFromLeader (the key's newest message) and for
// GetRevisionFromLeader (its message at one revision); streamMessageReads.read builds it too, with
// no operation or header set. Its Delta is 0, which is what nats.go's own entry answers for a read
// of one key (kv.go:676-682, whose kve carries no delta either). header is the headers the stream
// stores with the message where entryOf builds it, read by isServerWritten.
type leaderEntry struct {
	bucket   string
	key      string
	value    []byte
	revision uint64
	created  time.Time
	op       nats.KeyValueOp
	header   nats.Header
}

func (e leaderEntry) Bucket() string             { return e.bucket }
func (e leaderEntry) Key() string                { return e.key }
func (e leaderEntry) Value() []byte              { return e.value }
func (e leaderEntry) Revision() uint64           { return e.revision }
func (e leaderEntry) Created() time.Time         { return e.created }
func (e leaderEntry) Delta() uint64              { return 0 }
func (e leaderEntry) Operation() nats.KeyValueOp { return e.op }

// serverWrittenHeaders are the headers the server itself puts on a message it stores or hands
// out: its stream and subject, its sequence and its time, which a direct get and a RePublish add
// to what they send, and its source, which a stream that sources another adds (nats.go@v1.53.1
// js.go:524-530, and Nats-Stream-Source). No writer of a KV bucket sends one: nats.go's Put,
// Create, Update, Delete and Purge send the message with none of them.
var serverWrittenHeaders = [...]string{nats.JSStream, nats.JSSubject, nats.JSSequence, nats.JSTimeStamp, "Nats-Stream-Source"}

// isServerWritten reports whether entry, a read of NewestFromLeader or GetFromLeader, is a message
// the server wrote on its own and no writer's record: its stored headers carry one of
// serverWrittenHeaders, or a status line (which nats.go decodes as the Status header). The server
// stores such a message as its answer to a request naming the key's subject as its reply subject
// (a direct get's copy of another key's record, a JetStream answer, a status record), and a
// RePublish of another stream that names the key's subject stores one too, whatever body that
// stream was given. nats.go reads a KV entry's revision from the first Nats-Sequence header of a
// direct get's answer, so such a message carrying one is reported at another stream's sequence, and
// a write fenced on that is refused at every attempt; the leader's read reports the sequence it is
// stored at. An entry of any other read is no leader read, and answers false. ReadFromLeader and
// GetLatestFromLeader classify a leader read with it; LeaderEntry.WrittenByServer answers the
// classified result.
func isServerWritten(entry nats.KeyValueEntry) bool {
	read, ok := entry.(leaderEntry)
	if !ok {
		return false
	}
	if read.header.Get("Status") != "" {
		return true
	}
	for _, name := range serverWrittenHeaders {
		if read.header.Get(name) != "" {
			return true
		}
	}
	return false
}

// LeaderKind classifies a key's newest message read from the bucket's stream leader.
type LeaderKind uint8

const (
	// LeaderAbsent is a key the stream holds no message for.
	LeaderAbsent LeaderKind = iota
	// LeaderMarker is a delete or purge marker.
	LeaderMarker
	// LeaderServerWritten is a put the server wrote on its own (isServerWritten), no writer's record.
	LeaderServerWritten
	// LeaderPut is a writer's put.
	LeaderPut
)

// LeaderEntry is a key's newest message read from the bucket's stream leader (ReadFromLeader),
// classified: its kind, the sequence it is stored at (Revision, 0 for an absent key, the true
// stored sequence otherwise and never a copied one), and the value of a writer's put (nil for every
// other kind). It is the reading every caller of ReadFromLeader that decides a delete, or the
// revision a write is fenced on, shares. GetLatestFromLeader, the leader read of internal/session's
// registration writes, builds none: it answers a LatestEntry, with a put the server wrote as Entry
// nil beside nats.ErrKeyNotFound at the revision that put is stored at. Both judge a put by
// isServerWritten, so a new kind of server-written message is classified in one place.
type LeaderEntry struct {
	Kind     LeaderKind
	Revision uint64
	Value    []byte
}

// WrittenByServer reports whether the leader's newest message for the key is a put the server wrote
// on its own and no writer's record.
func (e LeaderEntry) WrittenByServer() bool { return e.Kind == LeaderServerWritten }

// ReadFromLeader reads key's newest message from the bucket's stream leader (NewestFromLeader) and
// classifies it (LeaderEntry): a key the stream holds no message for is LeaderAbsent at revision 0,
// a delete or purge marker is LeaderMarker, a put the server wrote is LeaderServerWritten, and a
// writer's put is LeaderPut with its value, each marker and put at the sequence it is stored at. A
// read the leader refused or did not answer is the error, not a kind: no caller may decide a delete
// or a write over a key it could not read.
func (kv KeyValue) ReadFromLeader(ctx context.Context, key string) (LeaderEntry, error) {
	newest, err := kv.NewestFromLeader(ctx, key)
	switch {
	case errors.Is(err, nats.ErrKeyNotFound):
		return LeaderEntry{Kind: LeaderAbsent}, nil
	case err != nil:
		return LeaderEntry{}, err
	case newest.Operation() != nats.KeyValuePut:
		return LeaderEntry{Kind: LeaderMarker, Revision: newest.Revision()}, nil
	case isServerWritten(newest):
		return LeaderEntry{Kind: LeaderServerWritten, Revision: newest.Revision()}, nil
	default:
		return LeaderEntry{Kind: LeaderPut, Revision: newest.Revision(), Value: newest.Value()}, nil
	}
}

// GetFromLeader reads key as Get reads it, with one difference: the leader of the bucket's
// stream answers it. It is the stream message get of that stream,
// `$JS.API.STREAM.MSG.GET.KV_<bucket>`, asking for the newest message on the key's subject
// `$KV.<bucket>.<key>`, where Get is a direct get. nats.go sends exactly that request for
// GetLastMsg unless the call is given nats.DirectGet (nats.go@v1.55.0 jsm.go:1317-1334), so this
// is that call rather than a request of this package's own; TestTheLeaderReadSendsTheStreamMessageGetWhereGetSendsTheDirectGet
// reads the wire and is what holds nats.go to it.
//
// What that buys is the one hazard a direct get carries. Every bucket this package opens is
// created AllowDirect, so nats.go answers each of its reads with a direct get, and nats-server
// hands such a read to any copy of the stream that is 90% caught up rather than to the leader
// (kv.go records the same hazard against the same bucket family, from
// server/jetstream_cluster.go:2622-2641, v2.10.29). A copy that has not applied a Put made a
// moment ago answers that the key is not there. A caller that only enriches what it holds can
// read again; a caller that takes something away on the strength of a key being absent cannot,
// because what it takes away is gone. The listener's delete of a session's JetStream consumer is
// that caller: it re-reads the session bucket under the session's lock and deletes the consumer
// only where the session has no record at all, so a stale miss deletes the consumer of a
// relaunch that is live, and that session's relay stops until it registers again. A stream
// message get is answered by the stream's leader alone (nats-server v2.15.1
// jetstream_api.go:3956-3958), which holds every write the bucket has taken, so a record the
// bucket holds is never absent from its answer.
//
// It answers in Get's vocabulary wherever it can. A key the bucket does not hold is
// nats.ErrKeyNotFound, and so is one whose newest message is a delete or a purge marker, which
// is how Get reports both (NewestFromLeader answers the marker itself). A key Get refuses before
// it sends anything is refused here before anything is sent and with the same error
// (RefusesRead): the two read the same keys, so a caller that moves from one to the other is
// refused the same ones. Any other answer from the stream is the error nats.go reports, named
// with the key and the bucket.
//
// ctx bounds the whole read, the one request it sends included. A ctx carrying no deadline is
// bounded by RequestTimeout, the bound every other read of a bucket's stream through this handle
// takes (ReadStreamState), on the clock of the client that owns the handle's connection
// (WithClock), so no caller waits on this read for good.
func (kv KeyValue) GetFromLeader(ctx context.Context, key string) (nats.KeyValueEntry, error) {
	entry, err := kv.NewestFromLeader(ctx, key)
	if err != nil {
		return nil, err
	}
	if entry.Operation() != nats.KeyValuePut {
		return nil, nats.ErrKeyNotFound
	}
	return entry, nil
}

// GetLatestFromLeader reads key as GetLatest reads it, from the leader of the bucket's stream, as
// NewestFromLeader reads it: the one stream message get of the key's newest message, which answers
// a delete or purge marker's revision too, so no second read finds the marker. A conditional write
// that lost to another write reads the key so before it writes again (internal/session's
// registration writes), since a copy that keeps answering a write behind would hand it the revision
// it just lost on, again and again. A put the server wrote (isServerWritten) is answered as no
// entry, nats.ErrKeyNotFound with the revision it is stored at, as a marker is: the headers that
// tell it from a writer's record reach this read alone, never GetLatest's direct get, so a write
// fenced on that revision replaces it there and never carries its body forward as a writer's.
// Everything else is GetFromLeader's: its refusals, its errors and its bound on ctx.
func (kv KeyValue) GetLatestFromLeader(ctx context.Context, key string) (LatestEntry, error) {
	entry, err := kv.NewestFromLeader(ctx, key)
	switch {
	case err != nil:
		return LatestEntry{}, err
	case entry.Operation() != nats.KeyValuePut || isServerWritten(entry):
		return LatestEntry{Revision: entry.Revision()}, nats.ErrKeyNotFound
	}
	return LatestEntry{Entry: entry, Revision: entry.Revision()}, nil
}

// LeaderRevisionReads is a bucket handle that answers a read of one revision from the stream's
// leader itself (GetRevisionFromLeader), as LeaderReads is for the newest message: the fault seam
// for a test's wrapper of a handle. No nats.go handle implements it.
type LeaderRevisionReads interface {
	RevisionFromLeader(ctx context.Context, key string, revision uint64) (nats.KeyValueEntry, error)
}

// GetRevisionFromLeader reads key at revision as GetRevision reads it, with GetFromLeader's one
// difference: the leader of the bucket's stream answers it, with the stream message get by
// sequence, `$JS.API.STREAM.MSG.GET.KV_<bucket>` asking for `{"seq":revision}`, where GetRevision
// is a direct get by sequence, `$JS.API.DIRECT.GET.KV_<bucket>` with no key token, which no grant
// of a listener holds (natsgrant's KVWrite holds `$JS.API.DIRECT.GET.KV_<bucket>.>` and the stream
// message get). The leader holds every write the bucket took, so nats.ErrKeyNotFound means only
// that the bucket holds no put of key at revision: a later write of the key replaced it, a delete
// or purge marker stands there, or the stream removed it. A message at revision that is another
// key's is nats.ErrKeyNotFound too, as GetRevision answers. Refusals, errors and ctx are
// GetFromLeader's.
func (kv KeyValue) GetRevisionFromLeader(ctx context.Context, key string, revision uint64) (nats.KeyValueEntry, error) {
	if err := kv.RefusesRead(key); err != nil {
		return nil, err
	}
	if reads, ok := kv.legacy.(LeaderRevisionReads); ok {
		return reads.RevisionFromLeader(ctx, key, revision)
	}
	message, err := kv.leaderMessage(ctx, key, revision, func(js nats.JetStreamContext, stream string, opt nats.JSOpt) (*nats.RawStreamMsg, error) {
		return js.GetMsg(stream, revision, opt)
	})
	if err != nil {
		return nil, err
	}
	if message.Subject != "$KV."+kv.Bucket()+"."+key {
		return nil, nats.ErrKeyNotFound
	}
	entry := kv.entryOf(key, message)
	if entry.op != nats.KeyValuePut {
		return nil, nats.ErrKeyNotFound
	}
	return entry, nil
}

// LeaderReads is a bucket handle that answers a read from the stream's leader itself, in place of
// the stream: the fault seam for a test whose wrapper of a handle (NewKeyValue, KeyValue.Legacy)
// plants a fault in every read of the bucket, the leader's included. NewestFromLeader, and so
// GetFromLeader, ReadFromLeader and GetLatestFromLeader, asks a handle that implements it after its
// own refusals and sends nothing to the stream. No nats.go handle implements it, so every
// production read goes to the stream's leader, and a wrapper that does not implement it leaves the
// leader's reads to the stream, as a copy that is behind leaves them.
type LeaderReads interface {
	NewestFromLeader(ctx context.Context, key string) (nats.KeyValueEntry, error)
}

// NewestFromLeader is GetFromLeader with the delete and purge markers answered rather than
// reported as a key that is not there: key's newest message on the bucket's stream, read from the
// stream's leader, whose Operation is nats.KeyValueDelete or nats.KeyValuePurge for a marker and
// whose Revision is the sequence the message is stored at. A key the stream holds no message for
// is nats.ErrKeyNotFound; refusals, errors and ctx are GetFromLeader's.
//
// It is for a write that names the revision it replaces, made where a direct get answered that
// the key holds no value: the marker the key may hold is what that write replaces, and nats.go's
// Create replaces it at the revision a direct get reports for it, which is not the marker's own
// when the server stored the marker as its answer to a direct get of another key's marker. Such a
// copy carries its source's Nats-Sequence header ahead of its own, and a direct get reports the
// first; a write fenced on it is refused at every attempt. A stream message get reports the
// sequence the message is stored at (nats.RawStreamMsg.Sequence).
func (kv KeyValue) NewestFromLeader(ctx context.Context, key string) (nats.KeyValueEntry, error) {
	if err := kv.RefusesRead(key); err != nil {
		return nil, err
	}
	if reads, ok := kv.legacy.(LeaderReads); ok {
		return reads.NewestFromLeader(ctx, key)
	}
	message, err := kv.leaderMessage(ctx, key, 0, func(js nats.JetStreamContext, stream string, opt nats.JSOpt) (*nats.RawStreamMsg, error) {
		return js.GetLastMsg(stream, "$KV."+kv.Bucket()+"."+key, opt)
	})
	if err != nil {
		return nil, err
	}
	return kv.entryOf(key, message), nil
}

// leaderMessage sends one stream message get of the bucket's stream, which its leader alone
// answers, through get, and answers the message: the read's bound (ctx, or RequestTimeout where
// ctx carries no deadline, WithBucketReadTimeout's bound where the owning client set one), its
// refusal (refusedAfter) and its errors are the same for every read from the leader. An error
// names key, and the revision read where revision is not 0, which reads
// the key's newest message; the name is formatted only on that path. A stream that holds no such
// message is nats.ErrKeyNotFound.
func (kv KeyValue) leaderMessage(ctx context.Context, key string, revision uint64, get func(js nats.JetStreamContext, stream string, opt nats.JSOpt) (*nats.RawStreamMsg, error)) (*nats.RawStreamMsg, error) {
	named := func(err error) error {
		if revision == 0 {
			return fmt.Errorf("read key %s of KV bucket %s from its stream's leader: %w", key, kv.Bucket(), err)
		}
		return fmt.Errorf("read key %s of KV bucket %s at revision %d from its stream's leader: %w", key, kv.Bucket(), revision, err)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = clock.WithShownTimeout(kv.owner.ownClock(), ctx, kv.owner.ownBucketReadTimeout())
		defer cancel()
	}
	stream := "KV_" + kv.Bucket()
	// The legacy JetStream context of the connection this handle reads the bucket's stream
	// through: building one sends nothing, so each read this function sends builds its own here
	// rather than keep one on the handle, as GetLatest's marker read builds its own
	// (newestMessage). Its read names a refusal while nats.go reconnects (namedRequests).
	js, err := JetStreamOn(kv.streams.Conn())
	if err != nil {
		return nil, named(err)
	}
	// A read the grant refuses draws no answer; the record names the refusal after the read's own
	// wait (refusedAfter), which costs a read the leader answers nothing.
	message, err := refusedAfter(kv.owner, func() []string { return []string{jsAPI("STREAM.MSG.GET", stream)} }, func() (*nats.RawStreamMsg, error) {
		return get(js, stream, nats.Context(ctx))
	})
	if errors.Is(err, nats.ErrMsgNotFound) {
		return nil, nats.ErrKeyNotFound
	}
	if err != nil {
		return nil, named(err)
	}
	return message, nil
}

// entryOf is message, a message of key on the bucket's stream, as the entry a read from the leader
// answers: a put, or the delete or purge marker its operation header names, at the sequence the
// stream stores it at.
func (kv KeyValue) entryOf(key string, message *nats.RawStreamMsg) leaderEntry {
	return leaderEntry{
		bucket:   kv.Bucket(),
		key:      key,
		value:    message.Data,
		revision: message.Sequence,
		created:  message.Time,
		op:       kvOperation(message.Header),
		header:   message.Header,
	}
}
