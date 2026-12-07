package bus

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// watchRefusalBucket is the bucket the rows below watch.
const watchRefusalBucket = "envoy_watch_refusal"

// watchRefusalCreate is the subject of a consumer create on watchRefusalBucket's stream for the
// consumer name, followed by filter when there is one: the subject nats.go sends a watch's create
// to, with the name nats.go would pick in name's place.
func watchRefusalCreate(name string, filter ...string) string {
	return jsAPI("CONSUMER.CREATE", append([]string{"KV_" + watchRefusalBucket, name}, filter...)...)
}

// watchBuilt is what a watch answered: its watcher, or its error.
type watchBuilt struct {
	watcher jetstream.KeyWatcher
	err     error
}

// heldWatch is a jetstream handle whose watches wait for release before they make the real
// watch, and hand what the real watch returned to built as well as to their caller. A row keeps
// the watch's own consumer create back while the connection earns another request's refusal, and
// reads what the construction returned even when the call under test stopped waiting for it.
// release may be called more than once; startHeldWatchWith also calls it as the test ends, so a
// row that fails while the create is held leaves no watch waiting.
type heldWatch struct {
	jetstream.KeyValue
	started  chan struct{}
	released chan struct{}
	release  func()
	built    chan watchBuilt
}

func (h *heldWatch) hold(watch func() (jetstream.KeyWatcher, error)) (jetstream.KeyWatcher, error) {
	close(h.started)
	<-h.released
	watcher, err := watch()
	h.built <- watchBuilt{watcher: watcher, err: err}
	return watcher, err
}

func (h *heldWatch) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	return h.hold(func() (jetstream.KeyWatcher, error) { return h.KeyValue.Watch(ctx, keys, opts...) })
}

func (h *heldWatch) WatchFiltered(ctx context.Context, keys []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	return h.hold(func() (jetstream.KeyWatcher, error) { return h.KeyValue.WatchFiltered(ctx, keys, opts...) })
}

// startHeldWatch is startHeldWatchWith on a client that hands what each read of its record that a
// refusal's signal woke found (WithSignalledRecordRead) to the channel it returns after the
// client, the held handle and the channel the watch answers on. The watch is the one send that
// waits on the record while a row runs, so each read handed over is the watch's.
func startHeldWatch(t *testing.T, deny string, watch func(context.Context, KeyValue) (jetstream.KeyWatcher, error)) (*Client, *heldWatch, <-chan watchBuilt, <-chan error) {
	t.Helper()
	// Room for more reads than a row can see, one per refusal the connection earns while the
	// watch waits on the record, where a row earns at most one: the hook never holds the watch.
	reads := make(chan error, 4)
	client, held, answered := startHeldWatchWith(t, deny, watch, WithSignalledRecordRead(func(found error) { reads <- found }))
	return client, held, answered, reads
}

// startHeldWatchWith starts a server whose user may publish to anything but deny, opens
// watchRefusalBucket through a client of that user built with options, and starts watch on a
// handle of the bucket whose watches are held (heldWatch). It returns once the watch is held, with
// the client, whose record the watch reads, the held handle, and the channel the watch answers on.
// The client reads the seed from an environment of its own (testnats.SeedOnly), not from the
// process's, so rows that each start their own server run in parallel, and its JetStream requests,
// the bucket's create among them, wait to the test's give-up (answered) unless options set a wait
// of their own. The bucket's ensure and the watch both run under testwait.Context(t), whose
// deadline is the test's give-up, and not under t.Context(), which has none: the watch sends its
// consumer create through the legacy JetStream context of the jetstream handle wrapKeyValue opens
// (jetstream.New(conn)), and nats.go gives a request whose context has no deadline that context's
// own wait, its default five seconds (nats.go@v1.55.0 js.go:318, jsm.go:1845-1846), which a loaded
// machine can outlast with nothing wrong. A row that lets the create go needs it answered before
// that wait ends: by the server where the grant allows it, and by the refusal's signal where the
// grant refuses it, which a row reads as the answer only when it came before the wait ran out. Its
// wait for the hold reads the answer channel too: a watch that answered never reaches the hold, and
// the wait fails at once with its answer, where a wait for the hold alone would run on to the test
// binary's deadline.
func startHeldWatchWith(t *testing.T, deny string, watch func(context.Context, KeyValue) (jetstream.KeyWatcher, error), options ...ConnectOption) (*Client, *heldWatch, <-chan watchBuilt) {
	t.Helper()
	seed, public := testnats.User(t)
	uri := testnats.StartNkeyDenied(t, public, deny)
	client, err := Connect([]string{uri}, answered(t, append([]ConnectOption{WithEnvironment(testnats.SeedOnly(seed))}, options...)...)...)
	if err != nil {
		t.Fatalf("connect the client: %v", err)
	}
	t.Cleanup(client.Close)
	ctx := testwait.Context(t)
	kv, err := EnsureKeyValue(ctx, client.Conn, client.JS(), &nats.KeyValueConfig{Bucket: watchRefusalBucket, Storage: nats.MemoryStorage})
	if err != nil {
		t.Fatalf("create the bucket: %v", err)
	}
	released := make(chan struct{})
	held := &heldWatch{KeyValue: kv.WatchHandle(), started: make(chan struct{}), released: released, release: sync.OnceFunc(func() { close(released) }), built: make(chan watchBuilt, 1)}
	t.Cleanup(held.release)
	handle := NewKeyValue(kv.Legacy(), held, kv.Streams())
	watched := make(chan watchBuilt, 1)
	go func() {
		watcher, err := watch(ctx, handle)
		watched <- watchBuilt{watcher: watcher, err: err}
	}()
	select {
	case <-held.started:
	case got := <-watched:
		t.Fatalf("the watch answered before it reached its held construction: %v", got.err)
	case <-testwait.Context(t).Done():
		t.Fatal("the watch had not reached its held construction by the test's deadline")
	}
	return client, held, watched
}

// refuse has client's connection publish to subject, which its grant refuses, and flushes the
// publish. It returns no moment to read the record from: a row reads the record for any refusal of
// subject (the zero moment), which is this publish's, since the row's connection, on a server of
// the row's own, earns the refusal of subject only once, so no other refusal of it is in the record.
func refuse(t *testing.T, client *Client, subject string) {
	t.Helper()
	if err := client.Conn.Publish(subject, nil); err != nil {
		t.Fatalf("publish to %s: %v", subject, err)
	}
	if err := client.Conn.Flush(); err != nil {
		t.Fatalf("flush the publish to %s: %v", subject, err)
	}
}

// stopWatch stops watcher and reads it until it closes.
func stopWatch(watcher jetstream.KeyWatcher) {
	_ = watcher.Stop()
	go DrainWatcher(watcher)
}

// watcherEnds reports whether watcher's updates close, which they do only once its subscription
// has ended: a watcher nobody stopped keeps them open for as long as its context lasts. Its one
// bound is the test binary's deadline less testwait's margin (testwait.Context), so a stopped
// watcher that is slow to close on a loaded machine still ends, and one left running does not.
func watcherEnds(t *testing.T, watcher jetstream.KeyWatcher) bool {
	expired := testwait.Context(t).Done()
	for {
		select {
		case _, open := <-watcher.Updates():
			if !open {
				return true
			}
		case <-expired:
			return false
		}
	}
}

// A watch answers with the refusal of its own consumer create, or with its own watcher, and never
// with the refusal of another consumer's create on the same bucket and connection. nats.go picks a
// watch's consumer name as it sends the create, so the refusal a watch reads is one of a create of
// its own shape: the bucket's stream, one name, and the watch's own filter when it has one key, or
// no filter in the subject when it has several. Each watch, of one key and of several, takes four
// rows: no refusal at all; the refusal of another consumer's create, of another key, recorded while
// the watch's own create is held back, which must leave the watch its watcher and the refusal in
// the record for the request that earned it; its own create refused, which must still end at once
// naming that refusal, from the read of the record the refusal's signal wakes and not from the read
// the watch makes once its create's own wait ran out; and a refusal of a create of its own shape
// that the grant gives one named consumer only, which answers the watch before its own create is
// sent, and must not leave the watcher that create then builds running with nobody holding it. The
// client reports each read of its record that a refusal's signal wakes (WithSignalledRecordRead),
// and the rows read those reports where they would otherwise give the watch a span to answer in.
func TestAWatchIsAnsweredByItsOwnCreateAndNotByAnotherConsumersRefusal(t *testing.T) {
	t.Parallel()
	bucketKeys := "$KV." + watchRefusalBucket + "."
	other := watchRefusalCreate("unrelated", bucketKeys+"denied")
	for _, watch := range []struct {
		name string
		call func(context.Context, KeyValue) (jetstream.KeyWatcher, error)
		// own is a grant pattern that refuses every create of this watch's shape, and named is one
		// create of that shape, of a consumer named "named".
		own, named string
		// refused matches the refusal of this watch's own create, whose name nats.go picked.
		refused *regexp.Regexp
	}{
		{
			name: "WatchKeys",
			call: func(ctx context.Context, kv KeyValue) (jetstream.KeyWatcher, error) {
				return kv.WatchKeys(ctx, "allowed")
			},
			own:     watchRefusalCreate("*", bucketKeys+"allowed"),
			named:   watchRefusalCreate("named", bucketKeys+"allowed"),
			refused: regexp.MustCompile(`Permissions Violation for Publish to "` + regexp.QuoteMeta(watchRefusalCreate("")) + `[^."]+` + regexp.QuoteMeta("."+bucketKeys+"allowed") + `"`),
		},
		{
			name: "WatchFilteredKeys",
			call: func(ctx context.Context, kv KeyValue) (jetstream.KeyWatcher, error) {
				return kv.WatchFilteredKeys(ctx, []string{"allowed.a", "allowed.b"})
			},
			own:     watchRefusalCreate("*"),
			named:   watchRefusalCreate("named"),
			refused: regexp.MustCompile(`Permissions Violation for Publish to "` + regexp.QuoteMeta(watchRefusalCreate("")) + `[^."]+"`),
		},
	} {
		t.Run(watch.name, func(t *testing.T) {
			t.Parallel()
			t.Run("no refusal", func(t *testing.T) {
				t.Parallel()
				_, held, answered, _ := startHeldWatch(t, other, watch.call)
				held.release()
				got := testwait.Receive(t, "the answer of the watch the grant allows", answered)
				if got.err != nil {
					t.Fatalf("a watch the grant allows = %v, want its watcher", got.err)
				}
				stopWatch(got.watcher)
			})

			t.Run("another consumer's create is refused", func(t *testing.T) {
				t.Parallel()
				client, held, answered, reads := startHeldWatch(t, other, watch.call)
				refuse(t, client, other)
				early := func(got watchBuilt) {
					held.release()
					if built := testwait.Receive(t, "what the watch's own create built", held.built); built.err == nil {
						stopWatch(built.watcher)
					}
					if got.err == nil {
						stopWatch(got.watcher)
					}
					t.Fatalf("the watch answered %v before its own create was sent, on the refusal of another consumer's create", got.err)
				}
				testwait.Until(t, "the record to hold the server's refusal of "+other+" (the last read is whether it did)", func() (bool, bool) {
					select {
					case got := <-answered:
						early(got)
					default:
					}
					holds := client.holdsRefusal(other, time.Time{})
					return holds, holds
				})
				// The other consumer's refusal is the one refusal the connection earns, and the
				// record is written before the signal that wakes the watch's read of it, so the
				// first read the client reports comes after the refusal was recorded. A watch that
				// took the refusal answers from that read; one that left it goes on waiting for its
				// own create, so nothing has answered it by the time the read is reported.
				if found := testwait.Receive(t, "the watch's read of the record the refusal's signal woke", reads); found != nil {
					early(testwait.Receive(t, "the answer of the watch whose read took another consumer's refusal", answered))
				}
				select {
				case got := <-answered:
					early(got)
				default:
				}
				held.release()
				got := testwait.Receive(t, "the watch's answer once its own create was let through", answered)
				if got.err != nil {
					t.Fatalf("a watch the grant allows = %v, want its watcher", got.err)
				}
				if built := testwait.Receive(t, "what the watch's own create built", held.built); built.watcher != got.watcher {
					t.Fatalf("the watch answered a watcher its own construction did not build")
				}
				stopWatch(got.watcher)
				if err := client.deniedPublish(other, time.Time{}); !errors.Is(err, ErrPublishDenied) {
					t.Fatalf("the record's refusal of %s, after the watch = %v, want it left there for the request that earned it", other, err)
				}
			})

			t.Run("its own create is refused", func(t *testing.T) {
				t.Parallel()
				_, held, answered, reads := startHeldWatch(t, watch.own, watch.call)
				held.release()
				got := testwait.Receive(t, "the answer of the watch whose own create the grant refuses", answered)
				if !errors.Is(got.err, ErrPublishDenied) {
					t.Fatalf("a watch whose own create the grant refuses = %v, want ErrPublishDenied", got.err)
				}
				if !watch.refused.MatchString(got.err.Error()) {
					t.Fatalf("the refused watch = %v, want it to name the refusal of its own create (%s)", got.err, watch.refused)
				}
				// The client reports a read the refusal's signal woke before that read's send
				// answers, so a watch the signal answered has its read reported by the time the row
				// holds its answer. A watch that read the refusal only once its create's own wait ran
				// out has no such read to report: that read is not one a signal woke.
				select {
				case found := <-reads:
					if found == nil || !watch.refused.MatchString(found.Error()) {
						t.Fatalf("the watch's read of the record its refusal's signal woke found %v, want the refusal of its own create (%s)", found, watch.refused)
					}
				default:
					t.Fatalf("the refused watch answered %v with no read of the record its refusal's signal woke before it: it took the refusal only once its create's own wait ran out, not as the refusal arrived", got.err)
				}
			})

			t.Run("a create of its own shape is refused", func(t *testing.T) {
				t.Parallel()
				client, held, answered, reads := startHeldWatch(t, watch.named, watch.call)
				refuse(t, client, watch.named)
				var got watchBuilt
				// Either answer passes. The refusal is the one the connection earns while the watch
				// is held, so the first read the client reports is the watch's read of the record
				// once the refusal was recorded: one that took it answers the watch from it, before
				// the row lets the watch's own create through; one that did not leaves the watch
				// waiting for that create.
				early := testwait.Receive(t, "the watch's read of the record the refusal's signal woke", reads) != nil
				if early {
					got = testwait.Receive(t, "the answer of the watch whose read took the refusal", answered)
				}
				held.release()
				if !early {
					got = testwait.Receive(t, "the watch's answer once its own create was let through", answered)
				}
				built := testwait.Receive(t, "what the watch's own create built", held.built)
				if built.err != nil {
					t.Fatalf("the watch's own create = %v, want it allowed: the grant refuses only the consumer named %q", built.err, "named")
				}
				if got.err == nil {
					if got.watcher != built.watcher {
						t.Fatalf("the watch answered a watcher its own construction did not build")
					}
					stopWatch(got.watcher)
					return
				}
				if !watcherEnds(t, built.watcher) {
					stopWatch(built.watcher)
					t.Fatalf("the watch answered %v, and the watcher its own create then built was still running at the test's deadline, with nobody holding it", got.err)
				}
			})
		})
	}
}

// The hook WithSignalledRecordRead sets changes no answer. Three clients, each on a server of its
// own, make the same send: a watch whose create's shape the grant refuses, held before its create
// goes out while its connection earns the refusal of another create of that shape. Each answers
// ErrPublishDenied naming that refusal. The client built without the option and the one built with
// its zero value have no hook, so the read of the record the refusal's signal woke calls nothing,
// and does not panic on the nil it holds; the client built with a hook hands it what that read
// found, the same refusal. The held watch's own send cannot answer it, so each answer comes from
// that read, the one the hook is called at (refusedByRecord), and a hook that dropped the report of
// a read that took a refusal fails the third row.
func TestTheSignalledRecordReadHookChangesNoAnswer(t *testing.T) {
	t.Parallel()
	bucketKeys := "$KV." + watchRefusalBucket + "."
	// own refuses every create of the watch's shape, and named is one of them, of a consumer named
	// "named", which the row's connection publishes while the watch is held.
	own := watchRefusalCreate("*", bucketKeys+"allowed")
	named := watchRefusalCreate("named", bucketKeys+"allowed")
	refusal := `Permissions Violation for Publish to "` + named + `"`
	watch := func(ctx context.Context, kv KeyValue) (jetstream.KeyWatcher, error) {
		return kv.WatchKeys(ctx, "allowed")
	}
	for _, row := range []struct {
		name string
		// start starts the held watch on a client of the row's own and returns the client, the
		// channel the watch answers on, and the channel the client's hook hands its reports to,
		// nil when the client has no hook.
		start func(t *testing.T) (*Client, <-chan watchBuilt, <-chan error)
	}{
		{
			name: "without the option",
			start: func(t *testing.T) (*Client, <-chan watchBuilt, <-chan error) {
				client, _, answered := startHeldWatchWith(t, own, watch)
				return client, answered, nil
			},
		},
		{
			name: "with the option's zero value",
			start: func(t *testing.T) (*Client, <-chan watchBuilt, <-chan error) {
				client, _, answered := startHeldWatchWith(t, own, watch, WithSignalledRecordRead(nil))
				return client, answered, nil
			},
		},
		{
			name: "with a hook",
			start: func(t *testing.T) (*Client, <-chan watchBuilt, <-chan error) {
				client, _, answered, reads := startHeldWatch(t, own, watch)
				return client, answered, reads
			},
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			client, answered, reads := row.start(t)
			refuse(t, client, named)
			got := testwait.Receive(t, "the answer of the held watch once its connection earned the refusal of "+named, answered)
			if !errors.Is(got.err, ErrPublishDenied) || !strings.Contains(got.err.Error(), refusal) {
				t.Fatalf("the held watch = %v, want ErrPublishDenied naming %s", got.err, refusal)
			}
			if reads == nil {
				if client.signalledRecordRead != nil {
					t.Fatalf("a client built %s has a hook, want none: the read the refusal's signal woke has nothing to call", row.name)
				}
				return
			}
			// The hook runs before the read's send returns, so its report is in reads by the time
			// the row holds the watch's answer, which only that read could give a held watch.
			select {
			case found := <-reads:
				if !errors.Is(found, ErrPublishDenied) || !strings.Contains(found.Error(), refusal) {
					t.Fatalf("the hook's report of the read the refusal's signal woke = %v, want ErrPublishDenied naming %s", found, refusal)
				}
			default:
				t.Fatalf("the held watch answered %v and the hook reported no read: the read the refusal's signal woke, the one that answered it, was not handed to the hook", got.err)
			}
		})
	}
}
