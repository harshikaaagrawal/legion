package bus

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testnats"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A start whose lookup of a bucket the server refuses under the connection's grant ends at that
// one send, with an error naming the refusal and the subject it was refused to, rather than
// sending the lookup again: a request a grant does not cover is refused again however often it is
// sent. The server answers such a request with nothing and reports the refusal on the connection
// (recordPublishDenial), so without that record the step would read the silence as a member still
// working and send the lookup again until the start's hang guard passed, ending with a bare
// "KV_envoy_denied_lookup STREAM.INFO: ... context deadline exceeded".
//
// The relay counts the sends of the lookup's subject, which is the count this row is about; it
// drops none, so every send it counts reached the server and was refused there. The refusal answers
// the send as it arrives, not at the end of the send's own wait: each wait of the send runs on the
// client's clock, which the row never moves (the lookup's read limit and the start's hang guard), or
// to the test's give-up (nats.go's own wait of the lookup, relayedJetStream), so the start ends, if
// at all, on the refusal.
func TestADeniedBucketLookupIsNotSentAgain(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_lookup"
	seed, public := testnats.User(t)
	// Every subject a start of this bucket publishes to except its lookup's, so the refusal the
	// row reads is the one of that subject and of nothing else.
	grant := testnats.StartNkeyGranted(t, public,
		accountInfoSubject(), createSubject(bucket), "$JS.API.STREAM.UPDATE.KV_"+bucket, "_INBOX.>")
	fake := clocktest.New(time.Now())
	relay := testnats.StartUnansweredRelayOn(t, grant.URL, openSubject(bucket))
	// The call under test reads the record of the refusal through the client that owns the
	// connection (clientOwning), so the connection is a client's and not a bare one.
	conn, js := relayedJetStream(t, relay, fake, WithEnvironment(testnats.SeedOnly(seed)))

	relay.Arm(0)
	opened := runCall(func() (KeyValue, error) {
		return EnsureKeyValue(t.Context(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage})
	})
	_, err := opened.await(t, "the start whose lookup the grant refuses to end on the refusal: no wait of its lookup ends within the row")

	if !errors.Is(err, ErrPublishDenied) {
		t.Fatalf("a start whose bucket lookup the server refused = %v, want ErrPublishDenied", err)
	}
	if !strings.Contains(err.Error(), `Permissions Violation for Publish to "`+openSubject(bucket)+`"`) {
		t.Fatalf("the refused lookup was reported as %q, which does not carry the server's violation of %s",
			err, openSubject(bucket))
	}
	if sends := relay.Sent(); sends != 1 {
		t.Fatalf("lookups sent = %d, want 1: a request the server refused is not sent again", sends)
	}
}

// grantedClient is a client of a single server whose one user may publish only to allow, the
// connection a start opens its buckets on (a client's, so the server's refusals are recorded),
// with the user's seed handed to the client alone (WithEnvironment) and the client's own timers on
// fake (WithClock), and a JetStream context on it whose requests each wait RequestTimeout on fake
// (fakeWaitJetStream), or, the lookup inside js.KeyValue, to the test's give-up (untilGiveUp). A
// row that never moves fake sees a request end only on an answer or a refusal.
func grantedClient(t *testing.T, fake *clocktest.Fake, allow ...string) (*nats.Conn, nats.JetStreamContext) {
	t.Helper()
	seed, public := testnats.User(t)
	grant := testnats.StartNkeyGranted(t, public, append([]string{"_INBOX.>"}, allow...)...)
	client, err := Connect([]string{grant.URL}, answered(t, WithClock(fake), WithEnvironment(testnats.SeedOnly(seed)))...)
	if err != nil {
		t.Fatalf("connect the granted client: %v", err)
	}
	t.Cleanup(client.Close)
	return client.Conn, fakeWaitJetStreamOn(t, client.Conn, fake)
}

// A start that raises a bucket the grant does not let it update ends at once, with the server's
// refusal of the update and the setting it asked for, rather than after the update's own ten
// second wait with a bare "context deadline exceeded" that names neither. Every wait of the raise
// runs on a clock the row never moves (grantedClient), so the raise ends, if at all, on the refusal.
func TestARaiseTheGrantRefusesEndsAtOnceNamingTheRefusal(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_raise"
	stream := "KV_" + bucket
	conn, js := grantedClient(t, clocktest.New(time.Now()), accountInfoSubject(), openSubject(bucket), createSubject(bucket))
	if _, err := EnsureKeyValue(t.Context(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage}); err != nil {
		t.Fatalf("create the one-copy bucket: %v", err)
	}
	raised := runCall(func() (KeyValue, error) {
		return EnsureKeyValue(t.Context(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage, Replicas: 3})
	})
	_, err := raised.await(t, "the raise the grant refuses to end on the refusal: no wait of it ends within the row")
	if !errors.Is(err, ErrPublishDenied) {
		t.Fatalf("a raise the grant refuses = %v, want ErrPublishDenied", err)
	}
	for _, want := range []string{"raise " + stream + ": " + ReplicasEnvVar + "=3: ", `Permissions Violation for Publish to "$JS.API.STREAM.UPDATE.` + stream + `"`} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refused raise = %v, want it to name %q", err, want)
		}
	}
}

// A start that creates a bucket the grant does not let it create ends at once, with the server's
// refusal of the create, rather than after the create's own wait. Every wait of the create runs on
// a clock the row never moves (grantedClient), so the create ends, if at all, on the refusal.
func TestACreateTheGrantRefusesEndsAtOnceNamingTheRefusal(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_create"
	conn, js := grantedClient(t, clocktest.New(time.Now()), accountInfoSubject(), openSubject(bucket))
	created := runCall(func() (KeyValue, error) {
		return EnsureKeyValue(t.Context(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage})
	})
	_, err := created.await(t, "the create the grant refuses to end on the refusal: no wait of it ends within the row")
	if !errors.Is(err, ErrPublishDenied) {
		t.Fatalf("a create the grant refuses = %v, want ErrPublishDenied", err)
	}
	if want := `Permissions Violation for Publish to "` + createSubject(bucket) + `"`; !strings.Contains(err.Error(), want) {
		t.Fatalf("the refused create = %v, want it to name %q", err, want)
	}
}

// A durable consumer's create and delete that the grant refuses end at once, naming the refusal,
// rather than after the request's own ten second wait with a bare "context deadline exceeded":
// the listener's start creates its durable, and Dispatch's take-over of a held durable deletes
// and creates one, through the client's own JetStream context (readsRefusals). The create's read
// of the consumer, which nats.go sends first, is granted, so the refusal the create ends on is its
// own; no stream is needed, since the read answers "stream not found" and nats.go goes on to the
// create. Each call is given its own wait of RequestTimeout on a clock the row never moves
// (fakeWait), in place of the client's own request wait, so it ends, if at all, on the refusal.
func TestAConsumerCreateAndDeleteTheGrantRefusesEndAtOnceNamingTheRefusal(t *testing.T) {
	t.Parallel()
	const stream, consumer = "ENVOY_DENIED_CONSUMERS", "denied"
	seed, public := testnats.User(t)
	grant := testnats.StartNkeyGranted(t, public, "_INBOX.>", jsAPI("CONSUMER.INFO", stream, consumer))
	client, err := Connect([]string{grant.URL}, answered(t, WithEnvironment(testnats.SeedOnly(seed)))...)
	if err != nil {
		t.Fatalf("connect the granted client: %v", err)
	}
	t.Cleanup(client.Close)
	fake := clocktest.New(time.Now())
	for _, row := range []struct {
		name, subject string
		call          func(wait nats.JSOpt) error
	}{
		{"create", jsAPI("CONSUMER.CREATE", stream, consumer), func(wait nats.JSOpt) error {
			_, err := client.JS().AddConsumer(stream, &nats.ConsumerConfig{Durable: consumer, AckPolicy: nats.AckExplicitPolicy}, wait)
			return err
		}},
		{"delete", jsAPI("CONSUMER.DELETE", stream, consumer), func(wait nats.JSOpt) error { return client.JS().DeleteConsumer(stream, consumer, wait) }},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			wait, release := fakeWait(t.Context(), fake)
			defer release()
			called := runCall(func() (struct{}, error) { return struct{}{}, row.call(wait) })
			_, err := called.await(t, "the "+row.name+" the grant refuses to end on the refusal: its wait runs on a clock the row never moves")
			if !errors.Is(err, ErrPublishDenied) {
				t.Fatalf("a %s the grant refuses = %v, want ErrPublishDenied", row.name, err)
			}
			if want := `Permissions Violation for Publish to "` + row.subject + `"`; !strings.Contains(err.Error(), want) {
				t.Fatalf("the refused %s = %v, want it to name %q", row.name, err, want)
			}
		})
	}
}

// refusedWait is nats.go's wait for requests where nats.go gives the request no context of its
// own: a legacy bucket handle's reads and writes, which wait the MaxWait of the JetStream context
// the handle was looked up on and take nothing from that context's own nats.Context
// (nats.go@v1.55.0 jsm.go getJSContextOpts, js.go PublishMsg), and the stream message reads of a
// client that takes them (WithStreamMessageReads), which wait the client's request wait
// (WithRequestWait). The short wait ends tries, not the row. A request the row needs answered, the
// lookup that opens a handle (shortWaitKeyValue) and a row's control read, is sent again through
// testwait while its wait ends unanswered. A request the row needs refused (refusedInTime) or left
// unanswered beside refusals of another subject (requireUnansweredBesideInTime) is sent again
// through testwait while the refusals it is judged by are not in the record by the end of its
// wait, as below. Every answer, a refusal or a success, is judged at once and never sent again.
// Each resend is safe because it changes no state the row reads: a bucket lookup and a read change
// nothing, and a write the grant refuses is never applied (no write the server may apply is made
// on the short wait). No verdict depends on how short the wait is or how many tries a request
// took. refusedInTime and requireUnansweredBesideInTime arm the relay again before each try
// (relay.arm), which resets its count of the request's sends, so the count each of them reads is
// that try's own and holds nothing sent before it. shortWaitKeyValue's retry and a row's control
// read arm nothing and read no count. Because the bus reads the record of a refusal only once such
// a wait has ended (refusedAfter), a refusal the connection records after that is, by the bus's
// design, a plain timeout, so a try that ends so, or whose refusals beside the call arrive only
// after its wait, is sent again once those refusals are in the record.
const refusedWait = 500 * time.Millisecond

// refusedInTime makes call, whose own request to subject the grant refuses and relay counts, until
// the call ends naming that refusal, and returns its error. The call waits refusedWait for an
// answer, and the bus reads owner's record of the refusal only once that wait has ended
// (refusedAfter): an attempt that ends unanswered while owner's record of its refusal came only
// after that is, by the bus's design, a plain timeout and not yet one the row can judge, and is made
// again, a fresh call with the relay armed afresh, once the record holds that refusal, so no
// attempt's refusal or count reaches the next. Each attempt sends subject once. Any other end fails
// the row at once, and a bus that never names the refusal fails it at the give-up, naming the last
// attempt's error.
func refusedInTime(t *testing.T, relay *testnats.UnansweredRelay, owner *Client, what, subject string, call func() error) error {
	t.Helper()
	return testwait.Until(t, "the "+what+" the grant refuses to end naming the refusal of "+subject, func() (error, bool) {
		relay.Arm(0)
		sentAt := time.Now()
		called := runCall(func() (struct{}, error) { return struct{}{}, call() })
		_, err := called.await(t, "the "+what+" the grant refuses to end, at its own wait")
		refused := errors.Is(err, ErrPublishDenied)
		switch {
		case refused:
		case unanswered(err):
			testwait.Until(t, "the record of the refusal of "+subject+" that the "+what+" ended without", func() (bool, bool) {
				held := owner.holdsRefusal(subject, sentAt)
				return held, held
			})
		default:
			t.Fatalf("the %s, whose own request %s the grant refuses, = %v, want ErrPublishDenied", what, subject, err)
		}
		if sends := relay.Sent(); sends != 1 {
			t.Fatalf("sends of %s = %d, want 1: the refused %s is sent once and names its refusal after its own wait", subject, sends, what)
		}
		return err, refused
	})
}

// shortWaitKeyValue opens bucket's handle on conn, as a rebuild opens one (OpenKeyValue), through a
// JetStream context of the row's own whose MaxWait is refusedWait, so the handle's reads and writes
// wait refusedWait for their answer. The short wait ends tries, not the row: the lookup that opens
// the handle is sent again through testwait only when its wait ends unanswered, and every answer
// (success or another error) is judged at once. Resending the lookup is safe because a bucket
// lookup changes nothing, and no verdict reads how many tries it took.
func shortWaitKeyValue(t *testing.T, conn *nats.Conn, bucket string) KeyValue {
	t.Helper()
	js, err := conn.JetStream(nats.MaxWait(refusedWait))
	if err != nil {
		t.Fatalf("open the JetStream context of the short wait: %v", err)
	}
	return testwait.Until(t, "the open of "+bucket+"'s handle on the short wait to be answered", func() (KeyValue, bool) {
		kv, err := OpenKeyValue(t.Context(), conn, js, bucket)
		if unanswered(err) {
			return kv, false
		}
		if err != nil {
			t.Fatalf("open the handle on bucket %s: %v", bucket, err)
		}
		return kv, true
	})
}

// A watch of the bucket that the grant refuses ends at once with the server's refusal
// (watchRefused). A read and a write of a key the grant refuses name the refusal too, after their
// own wait: they are the calls the bus makes on every request it serves, so they read the record
// only when the server left them unanswered (refusedAfterOn), and a call the server answers costs
// what it cost before. At main each of them reported a bare timeout.
//
// The rows share a server whose user may publish to the requests a start of the bucket sends and
// not to any row's request, and the bucket, which the test creates there once. Each row has a
// client of that user through a relay of its own that counts the sends of the row's request. The
// watch, on the handle a start of the row's client opens, is given a context that ends only at the
// test's give-up (testwait.Context), so it ends, if at all, on the refusal. A read and a write wait
// out their own wait before they read the record: they go through a handle whose wait is
// refusedWait (shortWaitKeyValue), and each attempt of theirs is sent once (refusedInTime).
func TestAKeyReadWriteAndWatchTheGrantRefusesNameTheRefusal(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_write"
	stream := "KV_" + bucket
	config := &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage}
	seed, public := testnats.User(t)
	grant := testnats.StartNkeyGranted(t, public, "_INBOX.>", accountInfoSubject(), openSubject(bucket), createSubject(bucket))
	user := WithEnvironment(testnats.SeedOnly(seed))
	creatorClock := clocktest.New(time.Now())
	creator, err := Connect([]string{grant.URL}, answered(t, WithClock(creatorClock), user)...)
	if err != nil {
		t.Fatalf("connect the client that creates the bucket: %v", err)
	}
	t.Cleanup(creator.Close)
	if _, err := EnsureKeyValue(t.Context(), creator.Conn, fakeWaitJetStreamOn(t, creator.Conn, creatorClock), config); err != nil {
		t.Fatalf("create the bucket: %v", err)
	}
	for _, row := range []struct {
		name    string
		refused string
		// short is whether the row's request goes through a handle whose wait is refusedWait
		// (shortWaitKeyValue), as a read or a write of a key does, which the relay counts; the
		// watch's goes through the handle a start opens, and its create carries a name nats.go
		// picks as it sends it, so the relay cannot count it.
		short bool
		// call makes the row's request, under ctx, on kv, the row's handle.
		call func(ctx context.Context, kv KeyValue) error
	}{
		{"watch", jsAPI("CONSUMER.CREATE", stream), false, func(ctx context.Context, kv KeyValue) error {
			watcher, err := kv.WatchKeys(ctx, "key")
			if err == nil {
				_ = watcher.Stop()
			}
			return err
		}},
		{"put", "$KV." + bucket + ".key", true, func(_ context.Context, kv KeyValue) error {
			_, err := kv.Put("key", []byte("value"))
			return err
		}},
		{"get", jsAPI("DIRECT.GET", stream, "$KV."+bucket+".key"), true, func(_ context.Context, kv KeyValue) error {
			_, err := kv.Get("key")
			return err
		}},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			fake := clocktest.New(time.Now())
			relay := testnats.StartUnansweredRelayOn(t, grant.URL, row.refused)
			client := relayedClient(t, relay, WithClock(fake), user)
			ctx := testwait.Context(t)

			var err error
			if row.short {
				short := shortWaitKeyValue(t, client.Conn, bucket)
				err = refusedInTime(t, relay, client, row.name, row.refused, func() error { return row.call(ctx, short) })
			} else {
				kv, openErr := EnsureKeyValue(t.Context(), client.Conn, fakeWaitJetStreamOn(t, client.Conn, fake), config)
				if openErr != nil {
					t.Fatalf("open the bucket on the row's client: %v", openErr)
				}
				relay.Arm(0)
				called := runCall(func() (struct{}, error) { return struct{}{}, row.call(ctx, kv) })
				_, err = called.await(t, "the "+row.name+" the grant refuses to end")
				if !errors.Is(err, ErrPublishDenied) {
					t.Fatalf("a %s the grant refuses = %v, want ErrPublishDenied", row.name, err)
				}
			}
			if want := `Permissions Violation for Publish to "` + row.refused; !strings.Contains(err.Error(), want) {
				t.Fatalf("the refused %s = %v, want it to name %q", row.name, err, want)
			}
		})
	}
}

// refusingGetLegacy is a legacy handle whose Get earns the server's refusal of subject, a request
// the Get itself never sends, as a read by revision running beside it does when the grant does not
// cover a direct get by sequence, and then draws no answer of its own, as a read the server lost
// does. It answers only once owner's record holds that refusal (holdsRefusal), read without taking
// it out, so the Get's own read of the record, after the answer, is the one that could take it. It
// waits for that record through testwait (InHelper: the Get's caller hands it no t), so a record a
// loaded machine writes late is still read, and a record never written ends the Get with the
// wait's error at the test's give-up.
type refusingGetLegacy struct {
	nats.KeyValue
	conn    *nats.Conn
	owner   *Client
	subject string
}

func (l refusingGetLegacy) Get(key string) (nats.KeyValueEntry, error) {
	sentAt := time.Now()
	if err := l.conn.Publish(l.subject, nil); err != nil {
		return nil, err
	}
	if err := l.conn.Flush(); err != nil {
		return nil, err
	}
	if err := testwait.InHelper("refusingGetLegacy.Get", "the record to hold the refusal of "+l.subject, func() bool {
		return l.owner.holdsRefusal(l.subject, sentAt)
	}); err != nil {
		return nil, err
	}
	return nil, nats.ErrTimeout
}

// holdsRefusal reports whether c's record holds a refusal of subject recorded at or after sentAt,
// and leaves it there, unlike deniedPublish, which takes the refusal it reports out.
func (c *Client) holdsRefusal(subject string, sentAt time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, denial := range c.deniedPublishes[subject] {
		if !denial.at.Before(sentAt) {
			return true
		}
	}
	return false
}

// A read of a key takes only the refusal of a subject it sends: when a Get draws no answer and the
// record holds a refusal of the bare direct get of the bucket's stream, which only a read by
// revision sends, the Get reports its own silence, and the refusal stays in the record for the
// read that earned it. The grant is shaped as the listener's bucket grant is (natsgrant.KVWrite),
// every direct get by subject, the leader get and the keys, without the bare
// direct get.
func TestARefusalOfASubjectAReadDoesNotSendAnswersItNothing(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_cross"
	stream := "KV_" + bucket
	bare := jsAPI("DIRECT.GET", stream)
	conn, js := grantedClient(t, clocktest.New(time.Now()), accountInfoSubject(), openSubject(bucket), createSubject(bucket),
		"$KV."+bucket+".>", bare+".>", jsAPI("STREAM.MSG.GET", stream))
	kv, err := EnsureKeyValue(t.Context(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage})
	if err != nil {
		t.Fatalf("create the bucket: %v", err)
	}
	owner := clientOwning(conn)
	if owner == nil {
		t.Fatal("no client owns the connection, so nothing records the server's refusals")
	}
	sentAt := time.Now()
	refusing := NewKeyValue(refusingGetLegacy{KeyValue: kv.Legacy(), conn: conn, owner: owner, subject: bare}, kv.WatchHandle(), kv.Streams())
	_, err = refusing.Get("key")
	if errors.Is(err, ErrPublishDenied) || !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("a Get that drew no answer beside a refusal of %s, which a Get never sends = %v, want its own nats.ErrTimeout", bare, err)
	}
	if denial := owner.deniedPublish(bare, sentAt); denial == nil {
		t.Fatalf("the record holds no refusal of %s after the Get: the Get took it, or it was never recorded and this row holds nothing", bare)
	}
}

// A client that owns the notification stream, on a grant that does not let it read the stream or
// does not let it create the stream, fails its start at once with the server's refusal, rather than
// sending the request until the start's hang guard passes and ending with an error that names the
// guard and not the grant. The ensure's read limits and its hang guard run on the client's clock,
// which the row never moves (WithClock), and nats.go's wait of each of its requests runs to the
// test's give-up (answered), so the start ends, if at all, on the refusal.
func TestAStreamEnsureTheGrantRefusesEndsAtOnceNamingTheRefusal(t *testing.T) {
	t.Parallel()
	for _, row := range []struct {
		name    string
		allow   []string
		refused string
	}{
		{"read", []string{jsAPI("INFO"), jsAPI("STREAM.CREATE", Stream)}, jsAPI("STREAM.INFO", Stream)},
		{"create", []string{jsAPI("INFO"), jsAPI("STREAM.INFO", Stream)}, jsAPI("STREAM.CREATE", Stream)},
	} {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()
			seed, public := testnats.User(t)
			grant := testnats.StartNkeyGranted(t, public, append([]string{"_INBOX.>"}, row.allow...)...)
			options := answered(t, WithEnvironment(testnats.SeedOnly(seed)), WithClock(clocktest.New(time.Now())))
			started := runCall(func() (*Client, error) { return ConnectOwningStream([]string{grant.URL}, options...) })
			client, err := started.await(t, "the start whose stream ensure the grant refuses to end on the refusal: no wait of it ends within the row")
			if err == nil {
				client.Close()
				t.Fatal("a client whose grant refuses the stream's ensure started")
			}
			if !errors.Is(err, ErrPublishDenied) {
				t.Fatalf("the refused ensure = %v, want ErrPublishDenied", err)
			}
			if want := `Permissions Violation for Publish to "` + row.refused + `"`; !strings.Contains(err.Error(), want) {
				t.Fatalf("the refused ensure = %v, want it to name %q", err, want)
			}
		})
	}
}

// An open of an existing bucket (OpenKeyValue, a rebuild's and the listener's task relay's) whose
// lookup the server refuses under the connection's grant ends with that refusal, naming the
// subject refused, as a start's lookup does (TestADeniedBucketLookupIsNotSentAgain): the server
// answers the refused STREAM.INFO with nothing, and the open reads the refusal from the
// connection's record. The test pins that an open names the refused subject, which the task relay
// logs as the subject the listener's grant is missing.
func TestADeniedBucketOpenNamesTheRefusedSubject(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_open"
	seed, public := testnats.User(t)
	grant := testnats.StartNkeyGranted(t, public, accountInfoSubject(), "_INBOX.>")
	// A client's connection, as every caller of OpenKeyValue holds one: the refusal is read from the
	// record of the client that owns it (clientOwning). The seed comes from a lookup of the test's
	// own rather than the process environment, so the test runs beside the others.
	client, err := Connect([]string{grant.URL}, WithEnvironment(testnats.SeedOnly(seed)))
	if err != nil {
		t.Fatalf("connect the client whose connection opens the bucket: %v", err)
	}
	t.Cleanup(client.Close)
	js, err := client.Conn.JetStream(nats.MaxWait(time.Second))
	if err != nil {
		t.Fatalf("open JetStream: %v", err)
	}

	_, err = OpenKeyValue(context.Background(), client.Conn, js, bucket)

	if !errors.Is(err, ErrPublishDenied) {
		t.Fatalf("an open whose bucket lookup the server refused = %v, want ErrPublishDenied", err)
	}
	if !strings.Contains(err.Error(), `Permissions Violation for Publish to "`+openSubject(bucket)+`"`) {
		t.Fatalf("the refused open was reported as %q, which does not carry the server's violation of %s",
			err, openSubject(bucket))
	}
}

// A start whose lookup of a bucket draws no answer is not ended by the server's refusal of a
// subject that lookup never published to: a refusal of another subject is not this send's
// answer, so the lookup is sent again, and the start ends at its hang guard. refusedBy reads
// the record under the subjects the step publishes to, and that list is what keeps the two apart:
// a read of whatever refusal the connection holds would end this start at its first send with
// another subject's violation, and every other row of this package would still pass, since no
// other one records a refusal the step under it did not earn.
//
// The grant covers every subject a start of this bucket publishes to, so nothing the call sends
// is refused, and the relay drops every send of the lookup, so the call draws no answer at all.
// The refusal the row plants beside it is of the delete of the bucket's stream, which no step of
// EnsureKeyValue publishes to, so it is the only refusal the connection can record: any
// ErrPublishDenied the call ends with is that refusal, read by a step that did not earn it, and the
// row names that first. Only then does it require the record itself, because a row that never saw
// the refusal recorded would pass whatever refusedBy read, and requires it recorded before the
// call ended, since one recorded after could not have answered it.
//
// The start's waits run on the client's clock (relayedJetStream): the row plants the refusal
// while the first lookup waits, with that clock still at its start, and only then moves the clock
// past each lookup's read limit, and at last to the start's hang guard (lookupsUntilTheGuard). The
// waits for the record end when the call does (untilOrEnded), so a step that took the refusal is
// named at once, not at the test binary's deadline.
func TestARefusalOfAnotherSubjectDoesNotAnswerAnUnansweredLookup(t *testing.T) {
	t.Parallel()
	const bucket = "envoy_denied_other_subject"
	// The delete of the bucket's own stream: a subject no step of this call publishes to, and
	// one no other connection on this server earns a refusal of, since it names this bucket.
	deleteSubject := "$JS.API.STREAM.DELETE.KV_" + bucket
	lookup := "KV_" + bucket + " STREAM.INFO"
	seed, public := testnats.User(t)
	// Every subject a start of this bucket publishes to, so the only refusal the connection can
	// record is the one the row plants.
	grant := testnats.StartNkeyGranted(t, public, openSubject(bucket), createSubject(bucket),
		accountInfoSubject(), "$JS.API.STREAM.UPDATE.KV_"+bucket, "_INBOX.>")
	start := time.Now()
	fake := clocktest.New(start)
	relay := testnats.StartUnansweredRelayOn(t, grant.URL, openSubject(bucket))
	// The row asserts the bus's own guard (startHangGuard), so it sets that over answered's.
	conn, js := relayedJetStream(t, relay, fake, WithEnvironment(testnats.SeedOnly(seed)), WithStartHangGuard(startHangGuard))
	owner := clientOwning(conn)
	if owner == nil {
		t.Fatal("no client owns the connection the start looks the bucket up on, so nothing records the server's refusals")
	}

	// Every send of the lookup is dropped, so the step sends until its hang guard passes: each
	// send a read waited for up to its read limit (readAgain), sent again after it.
	relay.Arm(1 << 30)
	opened := runCall(func() (KeyValue, error) {
		return EnsureKeyValue(context.Background(), conn, js, &nats.KeyValueConfig{Bucket: bucket, Storage: nats.MemoryStorage})
	})
	_, denial := refusalOfAnotherSubject(t, relay, owner, conn, deleteSubject, opened.ended)
	lookupsUntilTheGuard(t, fake, relay, start, opened)
	_, err := opened.await(t, "the start to end at its hang guard")

	if errors.Is(err, ErrPublishDenied) {
		t.Fatalf("a start whose lookup nothing answered ended after %d sends with %v, want no ErrPublishDenied: the refusal beside it, of %s, is of a subject the lookup never published to",
			relay.Sent(), err, deleteSubject)
	}
	if denial == nil {
		t.Fatalf("the connection recorded no refusal of %s while the lookup was in flight, so the start met none and this row holds nothing",
			deleteSubject)
	}
	if err == nil || !strings.Contains(err.Error(), lookup) || !errors.Is(err, errHangGuard) {
		t.Fatalf("a start whose lookup nothing answered = %v, want %q and the start's hang guard: a send another subject's refusal does not answer ends on the wait it held",
			err, lookup)
	}
	if sends := relay.Sent(); sends < 2 {
		t.Fatalf("lookups sent = %d, want at least 2: a send a refusal of another subject does not answer is sent again", sends)
	}
	if strings.Contains(err.Error(), deleteSubject) {
		t.Fatalf("the start's error %q carries %s, a subject no step of it publishes to", err, deleteSubject)
	}
}

// refusalOfAnotherSubject has the connection earn the server's refusal of subject, which its grant
// does not cover, while the step under test waits for an answer, and returns the moment it
// published the two refusals, zero when the step ended (ended) before its first send and it
// published none, and the refusal the client recorded of it: nil when the step ended before both
// refusals were in the record, since a refusal recorded once the step was over could not have
// answered it. It runs on the test's goroutine while the step runs on its own (runCall), and its
// waits end when the step does (untilOrEnded), so a step that took a refusal it did not earn is
// judged at once. Its caller reads that answer once it has judged the step's own error: a refusal
// that was never recorded is one the step could not have read either.
func refusalOfAnotherSubject(t *testing.T, relay *testnats.UnansweredRelay, owner *Client, conn *nats.Conn, subject string, ended func() bool) (time.Time, error) {
	t.Helper()
	// The refusal is published once the step's first send is on the wire, so it is recorded at
	// or after the moment that send began and deniedPublish's sentAt guard cannot skip it as an
	// earlier publish's.
	if !untilOrEnded(t, "the step's first send of "+relay.Subject(), ended, func() bool { return relay.Sent() >= 1 }) {
		return time.Time{}, nil
	}
	sentAt := time.Now()
	// Two publishes, because the read below takes the violation it reads out of the record
	// (deniedPublish): one violation is this row's proof that the refusal was recorded, and the
	// other is left in the record, where a send reading a refusal of any subject rather than of
	// its own finds it. With one, the row would prove the record and leave nothing to catch that
	// reading.
	for range 2 {
		if err := conn.Publish(subject, nil); err != nil {
			t.Fatalf("publish to %s, which the connection's grant does not cover: %v", subject, err)
		}
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush the publishes the server refuses: %v", err)
	}
	// Both refusals must be in the record before one is taken: nats.go hands each -ERR to the
	// client's error handler on its own callback goroutine (nc.ach), so the flush above can return
	// with the second refusal not yet recorded. A row that judged the record then would read the
	// missing refusal as one the step took (besideRefusal's requireLeft); it did, under load, in CI.
	recorded := untilOrEnded(t, "both refusals of "+subject+" in the connection's record", ended, func() bool {
		return owner.recordedDenials(subject, sentAt) >= 2
	})
	if !recorded || ended() {
		return sentAt, nil
	}
	return sentAt, owner.deniedPublish(subject, sentAt)
}

// recordedDenials is how many refusals of subject the record holds that were recorded at or after
// sentAt, read without taking any (deniedPublish takes one).
func (c *Client) recordedDenials(subject string, sentAt time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	recorded := 0
	for _, denial := range c.deniedPublishes[subject] {
		if !denial.at.Before(sentAt) {
			recorded++
		}
	}
	return recorded
}
