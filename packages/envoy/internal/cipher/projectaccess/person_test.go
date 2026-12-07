package projectaccess_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/cipher/projectaccess"
	"github.com/sjawhar/envoy/internal/cipher/projectaccess/projectaccesstest"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// personServer answers Dispatch's person route with what answer gives for the person asked about
// and the number of the call for that person, and counts every call.
func personServer(t *testing.T, answer func(person string, call int) (int, string)) (*httptest.Server, func() int) {
	t.Helper()
	var mu sync.Mutex
	calls := map[string]int{}
	total := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/access/person" {
			t.Errorf("the client asked %s, want only the person route", r.URL.Path)
		}
		person := r.URL.Query().Get("person")
		mu.Lock()
		calls[person]++
		total++
		call := calls[person]
		mu.Unlock()
		status, body := answer(person, call)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server, func() int { mu.Lock(); defer mu.Unlock(); return total }
}

// TestPersonAnswersHeldAndAsOf: Person reads the person route's held and as_of beside its member
// kind, asks about the canonical login, and stamps the answer with the moment it asked. A member
// kind the broker does not know is still an answer here, since its held decodes. The stand-in
// answers held as its test sets it, and an as_of that only moves forward.
func TestPersonAnswersHeldAndAsOf(t *testing.T) {
	answers := map[string]string{
		"ada@example.com": `{"person":"ada@example.com","member_kind":"full","held":true,"as_of":"2026-11-16T00:00:05.25Z"}`,
		"bob@example.com": `{"person":"bob@example.com","member_kind":"restricted","held":false,"as_of":"2026-11-16T00:00:06Z"}`,
		"gus@example.com": `{"person":"gus@example.com","member_kind":"guest","held":true,"as_of":"2026-11-16T00:00:07Z"}`,
	}
	server, _ := personServer(t, func(person string, _ int) (int, string) {
		if answers[person] == "" {
			t.Errorf("the client asked about %q, want a canonical login the test serves", person)
		}
		return http.StatusOK, answers[person]
	})
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	clock := &fakeClock{now: time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)}
	client.UseClock(clock.read)
	for _, c := range []struct {
		ask  string
		want projectaccess.PersonAnswer
	}{
		{" Ada@Example.com ", projectaccess.PersonAnswer{MemberKind: "full", Held: true, AsOf: time.Date(2026, 11, 16, 0, 0, 5, 250_000_000, time.UTC)}},
		{"bob@example.com", projectaccess.PersonAnswer{MemberKind: "restricted", Held: false, AsOf: time.Date(2026, 11, 16, 0, 0, 6, 0, time.UTC)}},
		{"gus@example.com", projectaccess.PersonAnswer{MemberKind: "guest", Held: true, AsOf: time.Date(2026, 11, 16, 0, 0, 7, 0, time.UTC)}},
	} {
		got, err := client.Person(t.Context(), c.ask)
		if err != nil {
			t.Fatalf("Person(%q) = %v, want the answer %+v", c.ask, err, c.want)
		}
		if got.MemberKind != c.want.MemberKind || got.Held != c.want.Held || !got.AsOf.Equal(c.want.AsOf) || !got.AskedAt.Equal(clock.read()) {
			t.Fatalf("Person(%q) = %+v, want %+v asked at %v", c.ask, got, c.want, clock.read())
		}
		clock.advance(time.Second)
	}

	standIn := projectaccesstest.NewServer(t, nil, map[string]string{"ada@example.com": projectaccess.MemberFull})
	standIn.SetHeld("ada@example.com", true)
	answered := projectaccess.New(standIn.URL, standIn.Account, nil)
	before := time.Now()
	ada, err := answered.Person(t.Context(), "ada@example.com")
	if err != nil || !ada.Held || ada.MemberKind != projectaccess.MemberFull {
		t.Fatalf("Person(ada) at the stand-in = %+v, %v; want held, a full member", ada, err)
	}
	bob, err := answered.Person(t.Context(), "bob@example.com")
	if err != nil || bob.Held || bob.MemberKind != projectaccess.MemberNone {
		t.Fatalf("Person(bob) at the stand-in = %+v, %v; want not held, no member", bob, err)
	}
	if ada.AsOf.Before(before.Truncate(time.Microsecond)) || !bob.AsOf.After(ada.AsOf) || bob.AsOf.After(time.Now()) {
		t.Fatalf("the stand-in answered ada as of %v and bob, asked after her, as of %v; want times from the asks, the later one later", ada.AsOf, bob.AsOf)
	}
}

// TestPersonAnswersNotHeldUntil: Person reads the person route's not_held_until, the deadline an
// IAP deployment's Dispatch puts on every answer that is not held, and passes it on as Dispatch
// spelled it; an answer naming none, as every answer outside IAP and every held one, answers the
// zero time. Every read of one cached answer carries the same deadline, never one moved from the
// moment it was read, and the stand-in answers the deadline its test sets on a not-held answer
// alone, as Dispatch does.
//
// Control: askPerson decoding no not_held_until; ada's answer reads back with none, and the test
// fails naming her.
func TestPersonAnswersNotHeldUntil(t *testing.T) {
	adaUntil := time.Date(2026, 11, 17, 0, 0, 5, 250_000_000, time.UTC)
	answers := map[string]string{
		"ada@example.com": `{"person":"ada@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05.25Z","not_held_until":"2026-11-17T00:00:05.25Z"}`,
		"bob@example.com": `{"person":"bob@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:06Z"}`,
		"cy@example.com":  `{"person":"cy@example.com","member_kind":"full","held":true,"as_of":"2026-11-16T00:00:07Z"}`,
	}
	server, calls := personServer(t, func(person string, _ int) (int, string) { return http.StatusOK, answers[person] })
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	clock := &fakeClock{now: time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)}
	client.UseClock(clock.read)
	for _, c := range []struct {
		person string
		until  time.Time
	}{{"ada@example.com", adaUntil}, {"bob@example.com", time.Time{}}, {"cy@example.com", time.Time{}}} {
		got, err := client.Person(t.Context(), c.person)
		if err != nil || !got.NotHeldUntil.Equal(c.until) {
			t.Fatalf("Person(%s) = %+v, %v; want not_held_until %v", c.person, got, err, c.until)
		}
	}
	clock.advance(projectaccess.CacheTTL - time.Second)
	if got, err := client.Person(t.Context(), "ada@example.com"); err != nil || !got.NotHeldUntil.Equal(adaUntil) || calls() != 3 {
		t.Fatalf("Person(ada) from the cache = %+v, %v after %d calls; want the deadline Dispatch answered, %v, and no new call", got, err, calls(), adaUntil)
	}

	standIn := projectaccesstest.NewServer(t, nil, map[string]string{"ada@example.com": projectaccess.MemberFull})
	standIn.SetNotHeldUntil("ada@example.com", adaUntil)
	answered := projectaccess.New(standIn.URL, standIn.Account, nil)
	if got, err := answered.Person(t.Context(), "ada@example.com"); err != nil || got.Held || !got.NotHeldUntil.Equal(adaUntil) {
		t.Fatalf("Person(ada) at the stand-in = %+v, %v; want not held until %v", got, err, adaUntil)
	}
	standIn.SetHeld("dee@example.com", true)
	standIn.SetNotHeldUntil("dee@example.com", adaUntil)
	if got, err := answered.Person(t.Context(), "dee@example.com"); err != nil || !got.Held || !got.NotHeldUntil.IsZero() {
		t.Fatalf("Person(dee) at the stand-in, held with a deadline set = %+v, %v; want held and no deadline, as Dispatch answers a held person", got, err)
	}
}

// TestPersonAnswersErrNoHeldFieldFromTheCacheForThirtySeconds: an answer with no held, from a
// Dispatch older than the hold, is ErrNoHeldField and never read as not held. Person answers it
// from the cache for CacheTTL, as every answer, and asks Dispatch again once thirty seconds have
// passed since it asked, so such a Dispatch is asked once per person per thirty seconds, not six
// times.
//
// Control: Person keeping such an answer five seconds, as it did; its read just under thirty
// seconds later asks Dispatch again, and the test fails naming that read.
func TestPersonAnswersErrNoHeldFieldFromTheCacheForThirtySeconds(t *testing.T) {
	server, calls := personServer(t, func(person string, _ int) (int, string) {
		return http.StatusOK, `{"person":"` + person + `","member_kind":"full","as_of":"2026-11-16T00:00:05Z"}`
	})
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	clock := &fakeClock{now: time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)}
	client.UseClock(clock.read)
	ask := func(wantCalls int, when string) {
		t.Helper()
		answer, err := client.Person(t.Context(), "ada@example.com")
		if !errors.Is(err, projectaccess.ErrNoHeldField) {
			t.Fatalf("Person(ada) %s = %+v, %v; want ErrNoHeldField", when, answer, err)
		}
		if got := calls(); got != wantCalls {
			t.Fatalf("Person(ada) %s asked Dispatch %d times in all, want %d", when, got, wantCalls)
		}
	}
	ask(1, "first")
	clock.advance(projectaccess.CacheTTL - time.Millisecond)
	ask(1, "just under thirty seconds later")
	clock.advance(time.Millisecond)
	ask(2, "thirty seconds later")
}

// TestAFailedReadIsTheNextReadsAnswerWhicheverReadAsked: a read of the person route that failed is
// the answer to the person's next reads for two seconds, whichever of MemberKind and Person made
// it and whichever reads next: a Person read's failure fails the MemberKind read after it with no
// call of its own, and a MemberKind read's failure fails the Person read after it the same way.
// Once two seconds have passed, the next read asks Dispatch again.
//
// The fault: a Person read keeping no failure and taking none, as it did beside the hold gate's
// own memory; the MemberKind read after its failure asks Dispatch, and the test fails naming that
// read.
func TestAFailedReadIsTheNextReadsAnswerWhicheverReadAsked(t *testing.T) {
	server, calls := personServer(t, func(string, int) (int, string) {
		return http.StatusServiceUnavailable, `{"error":"down"}`
	})
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	clock := &fakeClock{now: time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)}
	client.UseClock(clock.read)
	read := func(person string, byPerson bool, wantCalls int, when string) {
		t.Helper()
		var err error
		if byPerson {
			_, err = client.Person(t.Context(), person)
		} else {
			_, err = client.MemberKind(t.Context(), person)
		}
		if !projectaccess.Unanswered(err) {
			t.Fatalf("the read of %s %s = %v; want the failure of a read Dispatch did not answer", person, when, err)
		}
		if got := calls(); got != wantCalls {
			t.Fatalf("the read of %s %s asked Dispatch %d times in all, want %d", person, when, got, wantCalls)
		}
	}
	read("ada@example.com", true, 1, "by Person, first")
	read("ada@example.com", false, 1, "by MemberKind right after Person's failed")
	read("bob@example.com", false, 2, "by MemberKind, first")
	read("bob@example.com", true, 2, "by Person right after MemberKind's failed")
	clock.advance(2 * time.Second)
	read("ada@example.com", false, 3, "by MemberKind two seconds after the failure")
}

// TestMemberKindReadsAnAnswerWithNoHeld: MemberKind reads member_kind from the one cached person
// answer whether or not it has held, so an older Dispatch still answers it, and keeps it thirty
// seconds; Person reads the same entry.
func TestMemberKindReadsAnAnswerWithNoHeld(t *testing.T) {
	server, calls := personServer(t, func(person string, _ int) (int, string) {
		return http.StatusOK, `{"person":"` + person + `","member_kind":"restricted"}`
	})
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	clock := &fakeClock{now: time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)}
	client.UseClock(clock.read)
	kind := func(wantCalls int, when string) {
		t.Helper()
		got, err := client.MemberKind(t.Context(), "ada@example.com")
		if err != nil || got != projectaccess.MemberRestricted {
			t.Fatalf("MemberKind(ada) %s = %q, %v; want restricted", when, got, err)
		}
		if n := calls(); n != wantCalls {
			t.Fatalf("MemberKind(ada) %s asked Dispatch %d times in all, want %d", when, n, wantCalls)
		}
	}
	kind(1, "first")
	if _, err := client.Person(t.Context(), "ada@example.com"); !errors.Is(err, projectaccess.ErrNoHeldField) || calls() != 1 {
		t.Fatalf("Person(ada) right after MemberKind = %v with %d calls in all, want ErrNoHeldField from the same answer, 1 call", err, calls())
	}
	clock.advance(projectaccess.CacheTTL - time.Second)
	kind(1, "just under thirty seconds later")
	clock.advance(time.Second)
	kind(2, "thirty seconds later")
}

// TestConcurrentAsksForOnePersonShareOneCall: Person and MemberKind asked at once about one person
// make one call to Dispatch, and every caller gets its answer.
func TestConcurrentAsksForOnePersonShareOneCall(t *testing.T) {
	entered, release := make(chan struct{}, 16), make(chan struct{})
	var releaseOnce sync.Once
	free := func() { releaseOnce.Do(func() { close(release) }) }
	server, calls := personServer(t, func(person string, _ int) (int, string) {
		entered <- struct{}{}
		<-release
		return http.StatusOK, `{"person":"` + person + `","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
	})
	t.Cleanup(free)
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	errs := make(chan error, 8)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			if i%2 == 0 {
				answer, err := client.Person(context.Background(), "ada@example.com")
				if err == nil && (answer.Held || answer.MemberKind != projectaccess.MemberFull) {
					err = errors.New("Person answered " + answer.MemberKind)
				}
				errs <- err
				return
			}
			kind, err := client.MemberKind(context.Background(), "ada@example.com")
			if err == nil && kind != projectaccess.MemberFull {
				err = errors.New("MemberKind answered " + kind)
			}
			errs <- err
		})
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("no ask reached Dispatch")
	}
	// Every caller has had time to reach Dispatch on its own, which only a shared call stops.
	time.Sleep(200 * time.Millisecond)
	free()
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("a concurrent caller got %v, want ada's answer: a full member, not held", err)
		}
	}
	if got := calls(); got != 1 {
		t.Fatalf("eight concurrent asks about ada made %d calls to Dispatch, want 1", got)
	}
}

// TestACallerThatStopsWaitingLeavesTheSharedAskRunning: the call a person's askers share is not
// the first caller's: that caller stops waiting when its own context ends, and a caller that
// joined the same ask still gets Dispatch's answer from that one call.
func TestACallerThatStopsWaitingLeavesTheSharedAskRunning(t *testing.T) {
	entered, release := make(chan struct{}, 16), make(chan struct{})
	var releaseOnce sync.Once
	free := func() { releaseOnce.Do(func() { close(release) }) }
	server, calls := personServer(t, func(person string, _ int) (int, string) {
		entered <- struct{}{}
		<-release
		return http.StatusOK, `{"person":"` + person + `","member_kind":"full","held":true,"as_of":"2026-11-16T00:00:05Z"}`
	})
	t.Cleanup(free)
	client := projectaccess.New(server.URL, projectaccesstest.StaticAccount("token"), nil)
	first, stop := context.WithCancel(context.Background())
	firstDone := make(chan error, 1)
	go func() {
		_, err := client.Person(first, "ada@example.com")
		firstDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the first ask never reached Dispatch")
	}
	stop()
	select {
	case err := <-firstDone:
		if err == nil {
			t.Fatal("the first caller, whose context ended while Dispatch had not answered, got an answer, want its context's end")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the first caller went on waiting after its context ended")
	}
	second := make(chan error, 1)
	go func() {
		answer, err := client.Person(context.Background(), "ada@example.com")
		if err == nil && !answer.Held {
			err = errors.New("Person answered ada not held")
		}
		second <- err
	}()
	time.Sleep(200 * time.Millisecond)
	free()
	if err := <-second; err != nil {
		t.Fatalf("the second caller = %v, want ada's answer, held", err)
	}
	if got := calls(); got != 1 {
		t.Fatalf("the two callers made %d calls to Dispatch, want 1: the first caller's end does not end the ask", got)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestClientFailureTTLControlsAllThreeWindows pins Client.FailureTTL for all three windows it
// governs — kept failed reads (from return time), unknown member-kind cache entries (from ask
// time), and in-flight call age before errStillAsking — plus sweep eviction of aged failures,
// while leaving unset clients on the literal 2 s default and full-member caching on 30 s.
func TestClientFailureTTLControlsAllThreeWindows(t *testing.T) {
	start := time.Date(2026, 11, 16, 0, 0, 10, 0, time.UTC)
	// customTTL is the FailureTTL of the custom client and of the sweep's.
	const customTTL = 50 * time.Millisecond

	t.Run("unset keeps the literal 2s default", func(t *testing.T) {
		var mu sync.Mutex
		failDown := true
		unknownKind := "guest"
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var releaseOnce sync.Once
		free := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(free)

		server, calls := personServer(t, func(person string, _ int) (int, string) {
			mu.Lock()
			down := failDown
			kind := unknownKind
			mu.Unlock()
			switch person {
			case "fail@example.com":
				if down {
					return http.StatusServiceUnavailable, `{"error":"down"}`
				}
				return http.StatusOK, `{"person":"fail@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			case "unknown@example.com":
				return http.StatusOK, `{"person":"unknown@example.com","member_kind":"` + kind + `","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			case "hang@example.com":
				entered <- struct{}{}
				<-release
				return http.StatusOK, `{"person":"hang@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			default:
				t.Errorf("unexpected person %q", person)
				return http.StatusInternalServerError, `{}`
			}
		})

		clock := &fakeClock{now: start}
		client := projectaccess.NewOn(clocktest.New(start), server.URL, projectaccesstest.StaticAccount("token"), nil)
		client.UseClock(clock.read)

		// 1. Kept failed read: reused at 2s - 1ms, asked again at 2s.
		if _, err := client.MemberKind(t.Context(), "fail@example.com"); !projectaccess.Unanswered(err) || calls() != 1 {
			t.Fatalf("first failed MemberKind(fail) = %v with %d calls; want unanswered and 1 call", err, calls())
		}
		mu.Lock()
		failDown = false
		mu.Unlock()
		clock.advance(2*time.Second - time.Millisecond)
		if _, err := client.MemberKind(t.Context(), "fail@example.com"); !projectaccess.Unanswered(err) || calls() != 1 {
			t.Fatalf("MemberKind(fail) at 2s-1ms = %v with %d calls; want kept failure and 1 call", err, calls())
		}
		clock.advance(time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "fail@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != 2 {
			t.Fatalf("MemberKind(fail) at 2s = %q, %v with %d calls; want full and 2 calls", kind, err, calls())
		}

		// 2. Unknown member kind: reused at 2s - 1ms, asked again at 2s.
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); !errors.Is(err, projectaccess.ErrUnknownMemberKind) || calls() != 3 {
			t.Fatalf("first MemberKind(unknown) = %q, %v with %d calls; want ErrUnknownMemberKind and 3 calls", kind, err, calls())
		}
		mu.Lock()
		unknownKind = projectaccess.MemberFull
		mu.Unlock()
		clock.advance(2*time.Second - time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); !errors.Is(err, projectaccess.ErrUnknownMemberKind) || calls() != 3 {
			t.Fatalf("MemberKind(unknown) at 2s-1ms = %q, %v with %d calls; want cached ErrUnknownMemberKind and 3 calls", kind, err, calls())
		}
		clock.advance(time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != 4 {
			t.Fatalf("MemberKind(unknown) at 2s = %q, %v with %d calls; want full and 4 calls", kind, err, calls())
		}

		// 3. In-flight call age: joins at 2s - 1ms, answers errStillAsking naming 2s at 2s.
		joined := make(chan struct{}, 1)
		projectaccess.SetJoined(client, func() { joined <- struct{}{} })
		firstDone := make(chan error, 1)
		go func() {
			_, err := client.MemberKind(t.Context(), "hang@example.com")
			firstDone <- err
		}()
		testwait.Receive(t, "the hanging ask to reach Dispatch", entered)

		clock.advance(2*time.Second - time.Millisecond)
		joinCtx, cancelJoin := context.WithCancel(t.Context())
		joinDone := make(chan error, 1)
		go func() {
			_, err := client.MemberKind(joinCtx, "hang@example.com")
			joinDone <- err
		}()
		testwait.Receive(t, "the reader at 2s-1ms to join the in-flight call", joined)
		cancelJoin()
		if err := testwait.Receive(t, "the cancelled joining reader to return", joinDone); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled joining reader = %v, want context.Canceled", err)
		}

		clock.advance(time.Millisecond)
		beforeStillAsking := calls()
		_, err := client.MemberKind(t.Context(), "hang@example.com")
		if !projectaccess.Unanswered(err) || !strings.Contains(err.Error(), "dispatch has not answered a call already in flight") || !strings.Contains(err.Error(), "for over 2s") || calls() != beforeStillAsking {
			t.Fatalf("MemberKind(hang) at 2s = %v (calls %d, before %d); want errStillAsking naming 2s with no new call", err, calls(), beforeStillAsking)
		}

		free()
		if err := testwait.Receive(t, "the released hanging ask to finish", firstDone); err != nil {
			t.Fatalf("released hanging ask = %v, want nil", err)
		}
	})

	t.Run("custom 50ms controls all three without changing CacheTTL", func(t *testing.T) {
		const callLag = 20 * time.Millisecond

		var mu sync.Mutex
		failDown := true
		unknownKind := "guest"
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var releaseOnce sync.Once
		free := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(free)

		clock := &fakeClock{now: start}
		server, calls := personServer(t, func(person string, call int) (int, string) {
			mu.Lock()
			down := failDown
			kind := unknownKind
			mu.Unlock()
			switch person {
			case "fail@example.com":
				if down {
					clock.advance(callLag)
					return http.StatusServiceUnavailable, `{"error":"down"}`
				}
				return http.StatusOK, `{"person":"fail@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			case "unknown@example.com":
				if call == 1 {
					clock.advance(callLag)
				}
				return http.StatusOK, `{"person":"unknown@example.com","member_kind":"` + kind + `","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			case "hang@example.com":
				entered <- struct{}{}
				<-release
				return http.StatusOK, `{"person":"hang@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			case "full@example.com":
				return http.StatusOK, `{"person":"full@example.com","member_kind":"full","held":false,"as_of":"2026-11-16T00:00:05Z"}`
			default:
				t.Errorf("unexpected person %q", person)
				return http.StatusInternalServerError, `{}`
			}
		})

		client := projectaccess.NewOn(clocktest.New(start), server.URL, projectaccesstest.StaticAccount("token"), nil)
		client.FailureTTL = customTTL
		client.UseClock(clock.read)

		// 1. Kept failed read: counted from return time (reused at 49ms after return = 69ms after
		// ask, retried at 50ms after return).
		if _, err := client.MemberKind(t.Context(), "fail@example.com"); !projectaccess.Unanswered(err) || calls() != 1 {
			t.Fatalf("first failed MemberKind(fail) = %v with %d calls; want unanswered and 1 call", err, calls())
		}
		mu.Lock()
		failDown = false
		mu.Unlock()
		clock.advance(customTTL - time.Millisecond)
		if _, err := client.MemberKind(t.Context(), "fail@example.com"); !projectaccess.Unanswered(err) || calls() != 1 {
			t.Fatalf("MemberKind(fail) 49ms after return = %v with %d calls; want kept failure and 1 call", err, calls())
		}
		clock.advance(time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "fail@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != 2 {
			t.Fatalf("MemberKind(fail) 50ms after return = %q, %v with %d calls; want full and 2 calls", kind, err, calls())
		}

		// 2. Unknown member kind: counted from ask time (call took 20ms, so 29ms after return is
		// 49ms after ask, and 30ms after return is 50ms after ask).
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); !errors.Is(err, projectaccess.ErrUnknownMemberKind) || calls() != 3 {
			t.Fatalf("first MemberKind(unknown) = %q, %v with %d calls; want ErrUnknownMemberKind and 3 calls", kind, err, calls())
		}
		mu.Lock()
		unknownKind = projectaccess.MemberFull
		mu.Unlock()
		clock.advance(customTTL - callLag - time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); !errors.Is(err, projectaccess.ErrUnknownMemberKind) || calls() != 3 {
			t.Fatalf("MemberKind(unknown) 49ms after ask = %q, %v with %d calls; want cached ErrUnknownMemberKind and 3 calls", kind, err, calls())
		}
		clock.advance(time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "unknown@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != 4 {
			t.Fatalf("MemberKind(unknown) 50ms after ask = %q, %v with %d calls; want full and 4 calls", kind, err, calls())
		}

		// 3. In-flight call age: joins at 49ms, answers errStillAsking naming 50ms at 50ms.
		joined := make(chan struct{}, 1)
		projectaccess.SetJoined(client, func() { joined <- struct{}{} })
		firstDone := make(chan error, 1)
		go func() {
			_, err := client.MemberKind(t.Context(), "hang@example.com")
			firstDone <- err
		}()
		testwait.Receive(t, "the hanging ask to reach Dispatch", entered)

		clock.advance(customTTL - time.Millisecond)
		joinCtx, cancelJoin := context.WithCancel(t.Context())
		joinDone := make(chan error, 1)
		go func() {
			_, err := client.MemberKind(joinCtx, "hang@example.com")
			joinDone <- err
		}()
		testwait.Receive(t, "the reader at 49ms to join the in-flight call", joined)
		cancelJoin()
		if err := testwait.Receive(t, "the cancelled joining reader to return", joinDone); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled joining reader = %v, want context.Canceled", err)
		}

		clock.advance(time.Millisecond)
		beforeStillAsking := calls()
		_, err := client.MemberKind(t.Context(), "hang@example.com")
		if !projectaccess.Unanswered(err) || !strings.Contains(err.Error(), "dispatch has not answered a call already in flight") || !strings.Contains(err.Error(), "for over 50ms") || calls() != beforeStillAsking {
			t.Fatalf("MemberKind(hang) at 50ms = %v (calls %d, before %d); want errStillAsking naming 50ms with no new call", err, calls(), beforeStillAsking)
		}

		free()
		if err := testwait.Receive(t, "the released hanging ask to finish", firstDone); err != nil {
			t.Fatalf("released hanging ask = %v, want nil", err)
		}

		// 4. Full member answer stays cached for CacheTTL (30s - 1ms reused, 30s expired).
		beforeFull := calls()
		if kind, err := client.MemberKind(t.Context(), "full@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != beforeFull+1 {
			t.Fatalf("first MemberKind(full) = %q, %v with %d calls; want full and %d calls", kind, err, calls(), beforeFull+1)
		}
		clock.advance(30*time.Second - time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "full@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != beforeFull+1 {
			t.Fatalf("MemberKind(full) at 30s-1ms = %q, %v with %d calls; want cached full and %d calls", kind, err, calls(), beforeFull+1)
		}
		clock.advance(time.Millisecond)
		if kind, err := client.MemberKind(t.Context(), "full@example.com"); err != nil || kind != projectaccess.MemberFull || calls() != beforeFull+2 {
			t.Fatalf("MemberKind(full) at 30s = %q, %v with %d calls; want refreshed full and %d calls", kind, err, calls(), beforeFull+2)
		}
	})

	t.Run("a sweep drops each failure as old as FailureTTL and keeps the younger ones", func(t *testing.T) {
		// settleLocked runs a sweep once maxCached failures are kept.
		maxCached := projectaccess.MaxCached
		var sweepCalls atomic.Int64
		sweepHTTP := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			sweepCalls.Add(1)
			return &http.Response{
				StatusCode: http.StatusServiceUnavailable,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body:       io.NopCloser(strings.NewReader(`{"error":"down"}`)),
			}, nil
		})}
		sweepClock := &fakeClock{now: start}
		sweepClient := projectaccess.New("http://dispatch.test", projectaccesstest.StaticAccount("token"), sweepHTTP)
		sweepClient.FailureTTL = customTTL
		sweepClient.UseClock(sweepClock.read)

		if _, err := sweepClient.MemberKind(t.Context(), "old@example.com"); !projectaccess.Unanswered(err) {
			t.Fatalf("old failure = %v, want unanswered", err)
		}
		sweepClock.advance(10 * time.Millisecond)
		for i := 1; i < maxCached; i++ {
			if _, err := sweepClient.MemberKind(t.Context(), fmt.Sprintf("young-%d@example.com", i)); !projectaccess.Unanswered(err) {
				t.Fatalf("young-%d failure = %v, want unanswered", i, err)
			}
		}
		// Now failures holds maxCached entries: old at age 50ms (>= FailureTTL) and maxCached-1
		// young entries at age 40ms (< FailureTTL).
		sweepClock.advance(40 * time.Millisecond)
		if _, err := sweepClient.MemberKind(t.Context(), "fresh@example.com"); !projectaccess.Unanswered(err) {
			t.Fatalf("fresh failure = %v, want unanswered", err)
		}
		afterFresh := sweepCalls.Load()
		if _, err := sweepClient.MemberKind(t.Context(), "fresh@example.com"); !projectaccess.Unanswered(err) || sweepCalls.Load() != afterFresh {
			t.Fatalf("re-reading fresh immediately after sweep made %d new calls (err=%v); want 0 (sweep must evict old >= 50ms to make room)", sweepCalls.Load()-afterFresh, err)
		}
		if _, err := sweepClient.MemberKind(t.Context(), "young-1@example.com"); !projectaccess.Unanswered(err) || sweepCalls.Load() != afterFresh {
			t.Fatalf("re-reading young-1 (age 40ms) after sweep made %d new calls (err=%v); want 0 (sweep must keep failures < 50ms)", sweepCalls.Load()-afterFresh, err)
		}
		// All maxCached slots are occupied by failures < 50ms (maxCached-1 young at 40ms + fresh at
		// 0ms), so overflow cannot be stored until young ages out.
		if _, err := sweepClient.MemberKind(t.Context(), "overflow@example.com"); !projectaccess.Unanswered(err) {
			t.Fatalf("overflow failure = %v, want unanswered", err)
		}
		afterOverflow := sweepCalls.Load()
		if _, err := sweepClient.MemberKind(t.Context(), "overflow@example.com"); !projectaccess.Unanswered(err) || sweepCalls.Load() != afterOverflow+1 {
			t.Fatalf("re-reading overflow while all %d entries are < 50ms made %d new calls (err=%v); want 1 (young entries must not be evicted)", maxCached, sweepCalls.Load()-afterOverflow, err)
		}
		// Advance 10ms so all maxCached-1 young entries reach 50ms and sweep evicts them, making
		// room for overflow.
		sweepClock.advance(10 * time.Millisecond)
		if _, err := sweepClient.MemberKind(t.Context(), "overflow@example.com"); !projectaccess.Unanswered(err) {
			t.Fatalf("overflow failure after young entries aged out = %v, want unanswered", err)
		}
		afterEvict := sweepCalls.Load()
		if _, err := sweepClient.MemberKind(t.Context(), "overflow@example.com"); !projectaccess.Unanswered(err) || sweepCalls.Load() != afterEvict {
			t.Fatalf("re-reading overflow after young entries reached 50ms made %d new calls (err=%v); want 0", sweepCalls.Load()-afterEvict, err)
		}
	})
}
