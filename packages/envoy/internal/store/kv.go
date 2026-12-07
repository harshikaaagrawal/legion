package store

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/kvchunk"
	"github.com/sjawhar/envoy/internal/kvwatch"
)

// JSONKeys are the object keys encoding/json writes for t's exported fields. A record type that
// keeps the keys of a newer build passes them to DecodeKeeping as the keys it knows.
func JSONKeys(t reflect.Type) []string {
	keys := make([]string, 0, t.NumField())
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		switch name {
		case "-":
			continue
		case "":
			name = field.Name
		}
		keys = append(keys, name)
	}
	return keys
}

// DecodeKeeping reads data into value, the fields value's type names, and returns the JSON of every
// key of the object not in known, or nil when there is none: the fields a newer build writes, which
// EncodeKeeping writes back.
//
// The object's keys are read first, with no value decoded (onlyKnownKeys), and the object is
// decoded into a map only when one of them is not in known, so a record of this build's own -
// nearly every record - costs value's decode alone. That map's decode is not only work thrown
// away: each decoder encoding/json pools keeps the strings it made (makeString in
// encoding/json/v2), so a string many records repeat, such as a session's "aside" capability, is
// one allocation they share, and the map's keys decoded between two records' values take its
// place there ("topics" and "aside" share a slot), each record then keeping a copy of its own:
// 1.6 MB over the 100,000 records session.TestKnownSessionsMemoryForAHundredThousandRecords holds.
func DecodeKeeping(data []byte, value any, known []string) (map[string]json.RawMessage, error) {
	if err := json.Unmarshal(data, value); err != nil {
		return nil, err
	}
	if onlyKnownKeys(data, known) {
		return nil, nil
	}
	var all map[string]json.RawMessage
	if err := json.Unmarshal(data, &all); err != nil {
		return nil, err
	}
	for _, key := range known {
		delete(all, key)
	}
	if len(all) == 0 {
		return nil, nil
	}
	return all, nil
}

// onlyKnownKeys reports whether data is a JSON object each of whose keys is written, with no
// escape, as one of known. It decodes no value and keeps no string, and it answers false for
// anything else - a key written with an escape, a key the object repeats, text it cannot read - so
// DecodeKeeping decodes that object whole and decides as it always has.
func onlyKnownKeys(data []byte, known []string) bool {
	scanner, held := keyScanners.Get().(*keyScanner)
	if !held {
		scanner = &keyScanner{}
		scanner.decoder = jsontext.NewDecoder(&scanner.reader)
	}
	defer keyScanners.Put(scanner)
	scanner.reader.Reset(data)
	scanner.decoder.Reset(&scanner.reader)
	if scanner.decoder.PeekKind() != '{' {
		return false
	}
	if _, err := scanner.decoder.ReadToken(); err != nil {
		return false
	}
	for scanner.decoder.PeekKind() == '"' {
		name, err := scanner.decoder.ReadValue()
		if err != nil || !slices.Contains(known, string(name[1:len(name)-1])) {
			return false
		}
		if err := scanner.decoder.SkipValue(); err != nil {
			return false
		}
	}
	_, err := scanner.decoder.ReadToken()
	return err == nil
}

// keyScanner reads one object's keys for onlyKnownKeys. The decoder and the reader under it are
// kept between reads (keyScanners), as internal/dispatch/api's eventBodyTexts keeps its payload
// scanner, since every record a cache decodes is read so and each would otherwise allocate a
// buffer its size.
type keyScanner struct {
	reader  bytes.Reader
	decoder *jsontext.Decoder
}

// keyScanners holds those scanners between reads.
var keyScanners sync.Pool

// EncodeKeeping writes value's fields and the unknown keys it was decoded with (DecodeKeeping) as one
// object, value's fields winning over an unknown key of the same name.
func EncodeKeeping(value any, unknown map[string]json.RawMessage) ([]byte, error) {
	known, err := json.Marshal(value)
	if err != nil || len(unknown) == 0 {
		return known, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(known, &fields); err != nil {
		return nil, err
	}
	all := maps.Clone(unknown)
	maps.Copy(all, fields)
	return json.Marshal(all)
}

type Registry struct {
	// requestWait is the JetStream MaxWait Open gave the handles it opened both buckets with,
	// registryRequestWait unless a test set another (WithRequestWait); Rewatch reopens the role
	// claim bucket with it too.
	requestWait time.Duration
	// kvMu guards roleKV, which Rewatch moves to a replacement connection. The interest bucket's
	// handle is the watcher's (kvwatch.Watcher.KV).
	kvMu                  sync.RWMutex
	roleKV                bus.KeyValue
	log                   *slog.Logger
	now                   func() time.Time
	openedAt              time.Time
	restoredRoleRevisions map[string]uint64
	mu                    sync.RWMutex
	// cache is the copy of the interest bucket: its interests with the layout each is stored in,
	// its revision fence, marks and read epoch (kvwatch.Copy, newInterestCopy), which every write
	// site reaches through.
	cache kvwatch.Copy[storedRow]
	// chunks is the copy of the interest bucket's chunks (kvchunk.Prefix), fed and swept by the
	// same reads as cache (interestCache): the cache joins a chunked record's row from it
	// (decodeStoredLocked), and the reaper collects from it the chunks no row names
	// (collectInterestChunks).
	chunks *kvchunk.Chunks
	// index indexes the cached interests' topic patterns by subject token (subjectIndex), which is
	// what Match walks rather than every cached interest. The copy's own hooks keep it
	// in step (indexInterestLocked, unindexInterestLocked), so a recreated bucket's read takes its
	// departed sessions out of it at the sweep that removes their rows.
	index *subjectIndex
	// watcher feeds the cache from the interest bucket. Every watcher it installs reads the whole
	// bucket again (interestCache): the cache keeps every interest through the read and removes
	// the ones the read found no evidence of only once it completes. Once a read has completed the
	// cache is consistent with the bucket, and Match answers every "is this session subscribed?"
	// question without falling through.
	watcher *kvwatch.Watcher
	// roleWatcher feeds roleHolders from the role bucket, so a session's roles are read from the
	// claims with no bucket call (RolesHeldBy), which answers only while its copy can be served
	// (kvwatch.Watcher.Servable). A role's holder is never read from it: every act that turns on
	// who holds a role reads that role's claim record (RoleClaim). holdersMu guards
	// roleHolders, the copy of the role bucket: the session each role's claim names, its revision
	// fence, which keeps a delayed watcher record from undoing a claim this registry wrote or read,
	// its marks and its read epoch (kvwatch.Copy, newRoleHolderCopy), so a claim write this registry
	// made through a handle on a bucket since recreated cannot land in the new bucket's view and
	// fence out its lower revisions. It guards roleRepair too, what the watcher's whole reads of the
	// bucket repaired in that copy (roleCache, RoleClaimRepair), which each read's hooks write
	// beside the copy they repair.
	roleWatcher *kvwatch.Watcher
	holdersMu   sync.RWMutex
	roleHolders kvwatch.Copy[string]
	roleRepair  roleClaimRepair
	// renewalFailures is this registry's record of the role claim renewals that failed, by role
	// and holder session (RenewalFailedWithin), under a mutex of its own (role_renewal.go).
	renewalFailures renewalFailures
	// changedRoles is every role whose holder the work under holdersMu stored or removed, which
	// unlockHoldersAndNotify reports once that lock is released. Guarded by holdersMu.
	changedRoles []string
	// roleChangeMu guards onRoleChange, the functions OnRoleHolderChange registered, by
	// registration number.
	roleChangeMu   sync.Mutex
	onRoleChange   map[uint64]func(role string)
	nextRoleChange uint64
	// legacySubjects counts the old-form names callers give the registry (LegacySubjectCounter);
	// nil counts nothing.
	legacySubjects LegacySubjectCounter
	// timers is the clock the registry's own timers run on (WithTimerClock); nil, as in a Registry
	// this package's tests build as a literal, is clock.Real() (timerClock).
	timers clock.Clock
	// chunkBarrierWait bounds how long collectInterestChunks waits for the copy to catch up with
	// the bucket's stream; zero uses kvchunk.WriteBound, and only tests set it.
	chunkBarrierWait time.Duration
}

// OpenOption configures the registry.
type OpenOption func(*openOpts)

type openOpts struct {
	replicas       int
	now            func() time.Time
	timers         clock.Clock
	log            *slog.Logger
	roleWatch      []kvwatch.Option
	legacySubjects LegacySubjectCounter
	// roleScan is the role claim scan's test seams (roleScanSeams), all off unless this package's
	// tests set them.
	roleScan roleScanSeams
	// requestWait is the JetStream MaxWait of the registry's handles, registryRequestWait unless a
	// test sets it (WithRequestWait).
	requestWait time.Duration
}

// WithLogger sets the logger the registry and its cache watcher write through. The listener passes
// its own, so the registry's lines and the watcher's (internal/kvwatch) are the JSON records with
// machine_id that the rest of its output is; the default is slog.Default(), which is what every
// other caller and the tests use. The listener must not set that default instead: it also routes
// the stdlib log package's output into the same handler, and the deployed CloudWatch metric filters
// for publish failures, webhook refusals and dropped stream subjects are space-delimited text
// patterns anchored on that package's date and time prefix
// (defined in the deployment repository's listener infrastructure), so JSON there silently stops three
// alarms. No deployed pattern matches a line from this package or from internal/kvwatch.
func WithLogger(log *slog.Logger) OpenOption {
	return func(o *openOpts) { o.log = log }
}

// WithReplicas sets the deployment's replica count (bus.ReplicasEnvVar, default 1) for the interest
// and role buckets: the count a new bucket is created at, and the count an existing bucket with
// fewer copies is raised to at open (bus.EnsureKeyValue) and by the listener's keeper after it
// (bus.WithKeptBuckets). It stays there while every program of the deployment carries one count.
func WithReplicas(n int) OpenOption {
	return func(o *openOpts) { o.replicas = n }
}

// WithClock sets the registry's clock: the time every interest and role claim records, the reaper's
// staleness window, and a restored role claim's grace window, which starts when Open returns. Tests
// move it to end a window without waiting for it.
func WithClock(now func() time.Time) OpenOption {
	return func(o *openOpts) { o.now = now }
}

// WithTimerClock sets the clock the registry's own timers run on: a claim's tries
// (claimTriesContext) read the time left to their caller's deadline on it and arm their own deadline
// on it, since it is to be the clock that armed the caller's deadline. It is a test seam: the
// listener passes none, and the default is clock.Real(), the clock the listener's routes arm their
// budgets on. A test whose routes run on a clocktest fake (cmd/listener's listenerDeps.clock) hands
// the registry the same fake, so a claim those routes make ends its tries only where the test moves
// that fake. WithClock is the
// time the registry records and judges windows by.
func WithTimerClock(c clock.Clock) OpenOption {
	return func(o *openOpts) { o.timers = c }
}

// WithRoleClaimWatch adds options to the role claim watcher's own, after them, so a test sets the
// watcher's AfterFunc (kvwatch.WithAfterFunc), its clock (kvwatch.WithNow) or the interval of its
// scheduled read (kvwatch.WithScheduledRead) and fires the scheduled read itself rather than wait
// a minute for it, without reaching into the registry. The listener passes none.
func WithRoleClaimWatch(options ...kvwatch.Option) OpenOption {
	return func(o *openOpts) { o.roleWatch = append(o.roleWatch, options...) }
}

// registryRequestWait is the wait every JetStream request the registry makes through the handles
// it opens gets unless a test sets another (WithRequestWait), which no deployment does: the opens
// of both buckets (Open), the role claim bucket's reopen (Rewatch), and the reads, writes and cache
// watches made through those handles, while callers' own contexts bound them besides
// (bus.BoundedOn for reads and writes, and bus.Bounded for the two role-bucket scans). The one
// exception is the delete-marker read of a key a read found missing (bus.KeyValue.GetLatest): it
// waits the request wait of the bus client that owns the handle's connection (bus.WithRequestWait),
// or bus.RequestTimeout where none does, so a test whose rows reach it gives that client the same
// wait.
const registryRequestWait = 10 * time.Second

// WithRequestWait sets the JetStream MaxWait Open gives the handles it opens the interest and role
// claim buckets with, and Rewatch the role claim bucket's, which bounds every bucket open, read,
// write, claim and cache watch the registry makes on them, registryRequestWait (10 s) unless a test
// sets it, except the delete-marker read of GetLatest on a key that is missing, which waits the
// owning bus client's request wait (bus.WithRequestWait) and bus.RequestTimeout where none owns the
// connection: a test whose rows need each call answered sets the time left to its shared give-up
// here and on that client, so a call the server answers late is not ended at 10 s. A d of zero or
// less keeps registryRequestWait. No deployment sets it.
func WithRequestWait(d time.Duration) OpenOption {
	return func(o *openOpts) {
		if d > 0 {
			o.requestWait = d
		}
	}
}

// LegacySubjectCounter counts each name a caller gave in its old form, under a kind label: an
// interest a registration names (LegacyTopicWarnings) or a stored row holds when it is read into a
// session's consumer filter (CountStoredLegacyTopics), a role a claim names (ClaimedRole), or a
// role a publish to its lane, a message on the role lane or a holder lookup names (ReadRole). The
// listener passes its envoy_listener_legacy_subjects_total counter, whose movement is what tells
// an operator a reader or a writer of the old form is still about.
type LegacySubjectCounter interface {
	Inc(labels ...[2]string)
}

// WithLegacySubjectCounter sets the counter of the old-form names callers give the registry
// (LegacySubjectCounter). A registry opened without one counts nothing and names the old forms
// all the same.
func WithLegacySubjectCounter(counter LegacySubjectCounter) OpenOption {
	return func(o *openOpts) { o.legacySubjects = counter }
}

// Open opens the interest and role claim buckets on conn, creating or raising each to the
// registry's copies (bus.EnsureKeyValue) for as long as ctx lasts, and restores the role claims:
// the role claim scan (scanRoleClaims) reads the revision of each claim, which a restored holder's
// grace is read from. A run of the scan during which conn reconnects is made again, from an empty
// result, up to four runs in all, and that path ends 70 s after the first run started
// (roleClaimScanDeadline); a run that meets no reconnect on a connection that stays connected keeps
// only the scan's idle bound (kvwatch.ScanIdleTimeout), however long it lasts. A scan that keeps no
// run fails Open with an error that names the role claim scan, which fails the listener's start.
func Open(ctx context.Context, conn *nats.Conn, options ...OpenOption) (*Registry, error) {
	opts := openOpts{replicas: 1, now: time.Now, log: slog.Default(), requestWait: registryRequestWait}
	for _, o := range options {
		o(&opts)
	}
	js, err := conn.JetStream(nats.MaxWait(opts.requestWait))
	if err != nil {
		return nil, err
	}
	kv, err := bus.EnsureKeyValue(ctx, conn, js, &nats.KeyValueConfig{Bucket: bus.InterestBucket, Replicas: opts.replicas, Storage: nats.FileStorage})
	if err != nil {
		return nil, err
	}
	roleKV, err := bus.EnsureKeyValue(ctx, conn, js, &nats.KeyValueConfig{Bucket: bus.RoleClaimBucket, Replicas: opts.replicas, Storage: nats.FileStorage})
	if err != nil {
		return nil, err
	}
	restoredRoleRevisions, err := scanRoleClaims(conn, roleKV, kvwatch.ScanIdleTimeout, opts.log, opts.roleScan)
	if err != nil {
		return nil, err
	}
	r := &Registry{
		requestWait:           opts.requestWait,
		roleKV:                roleKV,
		log:                   opts.log,
		index:                 newSubjectIndex(),
		now:                   opts.now,
		timers:                opts.timers,
		openedAt:              opts.now(),
		restoredRoleRevisions: restoredRoleRevisions,
		legacySubjects:        opts.legacySubjects,
	}
	r.cache = newInterestCopy(r)
	r.chunks = kvchunk.NewChunks(r.now)
	r.roleHolders = newRoleHolderCopy(r)
	r.watcher = kvwatch.New("interest registry", kv, interestCache{r}, kvwatch.WithLogger(opts.log))
	r.roleWatcher = r.newRoleWatcher(roleKV, opts.roleWatch...)
	// No eager load: the watchers populate the caches asynchronously. A synchronous load of N
	// individual kv.Get() calls blocks indefinitely when the KV stream leader is on a remote node.
	r.watcher.Start()
	r.roleWatcher.Start()
	return r, nil
}

// newRoleWatcher returns the watcher that feeds the holder view from kv. A read whose scan timed
// out is read again by the watcher itself, so a view RolesHeldBy refuses becomes servable without
// waiting for a Rewatch, and the bucket is read whole again roleClaimRepairInterval after each read
// that completed, which repairs a copy that drifted from the bucket in either direction (roleCache
// counts what each such read repaired). options follow the watcher's own, so one of them replaces
// the scheduled read's interval (WithRoleClaimWatch).
func (r *Registry) newRoleWatcher(kv bus.KeyValue, options ...kvwatch.Option) *kvwatch.Watcher {
	options = append([]kvwatch.Option{kvwatch.WithLogger(r.log), kvwatch.WithScheduledRead(roleClaimRepairInterval)}, options...)
	return kvwatch.New("role claims", kv, roleCache{r}, options...)
}

// Ping verifies both KV buckets are reachable through the current NATS connection and reports
// either watcher's terminal error, including a bucket recreated under it (kvwatch.Watcher.Check).
// /healthz and the listener monitor use failures to report an unavailable dependency while NATS
// reconnects.
func (r *Registry) Ping() error {
	if err := r.watcher.Check(); err != nil {
		return err
	}
	if err := r.roleWatcher.Check(); err != nil {
		return err
	}
	return r.WatchErr()
}

// Servable reports whether the copy List answers from can be served (kvwatch.Watcher.Servable):
// nil once a read of the interest bucket has completed and the copy follows it, or stopped
// following it no longer ago than the stale bound, and kvwatch.ErrRefilling otherwise. It reads the
// watcher's state only, never the cache. The role claim view has its own answer (RolesHeldBy).
func (r *Registry) Servable() error {
	return r.watcher.Servable()
}

// NeedsRead reports whether either copy does not follow its bucket with no read under way to make
// it, which only a Rewatch repairs (kvwatch.Watcher.NeedsRead).
func (r *Registry) NeedsRead() bool {
	return r.watcher.NeedsRead() || r.roleWatcher.NeedsRead()
}

// Disconnected says the connection both caches' watchers read through was lost
// (kvwatch.Watcher.Disconnected).
func (r *Registry) Disconnected() {
	r.watcher.Disconnected()
	r.roleWatcher.Disconnected()
}

// WatchErr is the interest watcher's terminal error, else the role claim watcher's, or nil while
// both run, so the listener can tell a rebuildable dead cache from a transient KV timeout.
func (r *Registry) WatchErr() error {
	if err := r.watcher.Err(); err != nil {
		return err
	}
	return r.roleWatcher.Err()
}

// StopWatch retires both watchers for a shutdown (kvwatch.Watcher.Stop).
func (r *Registry) StopWatch() {
	r.watcher.Stop()
	r.roleWatcher.Stop()
}

// EndWatch ends both watchers at shutdown, together and within ctx, while the connection still
// carries requests (kvwatch.Watcher.End).
func (r *Registry) EndWatch(ctx context.Context) {
	var ended sync.WaitGroup
	ended.Go(func() { r.watcher.End(ctx) })
	ended.Go(func() { r.roleWatcher.End(ctx) })
	ended.Wait()
}

func (r *Registry) interests() bus.KeyValue {
	return r.watcher.KV()
}

// logger is the logger Open was given, or the default one. A Registry the package's own unit tests
// build as a literal has no logger, and its zero value logging where slog.Default() points is the
// same thing every caller but the listener gets.
func (r *Registry) logger() *slog.Logger {
	if r.log == nil {
		return slog.Default()
	}
	return r.log
}

// timerClock is the clock the registry's own timers run on (WithTimerClock): the one a test gave,
// or clock.Real() for the listener's Open and for a Registry the package's own tests build as a
// literal and give none.
func (r *Registry) timerClock() clock.Clock {
	return cmp.Or[clock.Clock](r.timers, clock.Real())
}

// Logger is the logger the registry logs through: the listener's own, which it passes to Open, so
// a route that reads the registry logs what it makes of a read there too.
func (r *Registry) Logger() *slog.Logger {
	return r.logger()
}

func (r *Registry) roles() bus.KeyValue {
	r.kvMu.RLock()
	defer r.kvMu.RUnlock()
	return r.roleKV
}

// Rewatch reopens both buckets on conn and replaces the cache's watcher with one there
// (kvwatch.Watcher.Rewatch). A NATS server restart loses the watcher's ordered consumer, and
// nats.go replaces it only once it notices the missed heartbeats, up to twenty seconds later;
// until then a cache misses every write another listener makes, and a drain deletes a consumer
// the server no longer has. The listener's reconnect hook calls this, so the caches follow their
// buckets from the reconnect on. A failure to open the role bucket or to rewatch the interest
// watcher moves nothing: both watchers and both handles stay where they were. The role claim
// watcher is rewatched last, once the interest watcher and the role handle have moved, and its
// failure is returned with the role claim view left on its previous watcher. The move waits on
// nothing past ctx, which a reconnect hook passes as the run's context (bus.OpenKeyValue,
// kvwatch.Watcher.Rewatch).
func (r *Registry) Rewatch(ctx context.Context, conn *nats.Conn) error {
	// The role bucket opens first, so a failure leaves both handles on the previous connection
	// rather than the interests on conn and the roles behind.
	js, err := conn.JetStream(nats.MaxWait(r.requestWait))
	if err != nil {
		return fmt.Errorf("open role registry JetStream: %w", err)
	}
	roleKV, err := bus.OpenKeyValue(ctx, conn, js, r.roles().Bucket())
	if err != nil {
		return fmt.Errorf("open role KV bucket: %w", err)
	}
	if err := r.watcher.Rewatch(ctx, conn); err != nil {
		return err
	}
	r.kvMu.Lock()
	r.roleKV = roleKV
	r.kvMu.Unlock()
	return r.roleWatcher.Rewatch(ctx, conn)
}

// CachedInterest returns sessionID's interest from the cache alone, and whether the cache holds
// one; it never reads the bucket. It is Cached, under the name the listener's durable delivery
// reads the cache by (cmd/listener/durable.go).
func (r *Registry) CachedInterest(sessionID string) (Interest, bool) {
	return r.Cached(sessionID)
}
