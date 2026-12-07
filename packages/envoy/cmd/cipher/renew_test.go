package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/cipher/api/unreadablekeysettest"
	"github.com/sjawhar/envoy/internal/cipher/leasetime"
	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/logtest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// syncWriter is a stderr a renew loop running on its own goroutine writes and a test reads.
type syncWriter = logtest.Buffer

// renewStart is where the fake clock of each renewLoop test stands until the test moves it.
var renewStart = time.Date(2026, time.December, 3, 9, 0, 0, 0, time.UTC)

// awaitRenewWait waits until renewLoop, running on a goroutine of its own on fake, has armed its
// one wait, for at; only then does the test move the fake. It fails the test at once, naming the
// exit code, when the loop has returned instead (a refusal it should have retried was treated as
// terminal), and when it has armed another wait than the one for at. A loop that does neither
// fails where the waits of these tests give up (testwait.Until), naming the wait it expected.
func awaitRenewWait(t *testing.T, fake *clocktest.Fake, result <-chan int, what string, at time.Time) {
	t.Helper()
	deadline := at.Format(time.RFC3339Nano)
	testwait.Until(t, fmt.Sprintf("renew loop's wait on %s, armed for %s", what, deadline), func() ([]time.Time, bool) {
		select {
		case code := <-result:
			t.Fatalf("renew loop exited %d on %s, want it to wait and retry", code, what)
		default:
		}
		armed := fake.Armed()
		if len(armed) > 1 || (len(armed) == 1 && !armed[0].Equal(at)) {
			t.Fatalf("renew loop armed %v on %s, want its one wait armed for %s", armed, what, deadline)
		}
		return armed, len(armed) == 1
	})
}

// noWaitClock is a clock renewLoop must never wait on: each of its ways to wait fails the test at
// once, which ends the test there, since the loop runs on the test's own goroutine, rather than
// leave the loop waiting on a timer nothing moves. Its Now is the fake's, which nothing moves.
type noWaitClock struct {
	*clocktest.Fake
	t *testing.T
	// want is what the loop should have done instead, for the failure's text.
	want string
}

func renewalSession(t *testing.T, broker string) (*client, Signer, string, string) {
	t.Helper()
	dir := newKeyDir(t)
	t.Setenv("AGENT_SECRETS_URL", broker)
	t.Setenv("AGENT_SECRETS_KEY_DIR", dir)
	t.Setenv("AGENT_SECRETS_HELPER_SOCK", "")
	base, enrollmentID, signer, err := sessionContext(io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return newClient(base), signer, enrollmentID, dir
}

// waited fails the test: the loop called how.
func (c noWaitClock) waited(how string) {
	c.t.Helper()
	c.t.Fatalf("renew loop called %s on its clock; %s", how, c.want)
}

func (c noWaitClock) Sleep(_ context.Context, d time.Duration) error {
	c.waited(fmt.Sprintf("Sleep(%v)", d))
	return nil
}

func (c noWaitClock) After(d time.Duration) <-chan time.Time {
	c.waited(fmt.Sprintf("After(%v)", d))
	return nil
}

func (c noWaitClock) NewTimer(d time.Duration) clock.Timer {
	c.waited(fmt.Sprintf("NewTimer(%v)", d))
	return nil
}

func (c noWaitClock) AfterFunc(d time.Duration, _ func()) clock.Timer {
	c.waited(fmt.Sprintf("AfterFunc(%v)", d))
	return nil
}

func (c noWaitClock) WithTimeout(_ context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	c.waited(fmt.Sprintf("WithTimeout(%v)", d))
	return nil, nil
}

func (c noWaitClock) WithTimeoutCause(_ context.Context, d time.Duration, _ error) (context.Context, context.CancelFunc) {
	c.waited(fmt.Sprintf("WithTimeoutCause(%v)", d))
	return nil, nil
}

func (c noWaitClock) WithDeadline(_ context.Context, at time.Time) (context.Context, context.CancelFunc) {
	c.waited("WithDeadline(" + at.Format(time.RFC3339Nano) + ")")
	return nil, nil
}

// TestRenewSendsThePodsCurrentToken: renewLoop reads the projected token again before every
// request. The loop waits on a fake clock the test moves once the wait is armed, so the rotation
// and the terminal broker refusal are steps, not wall-clock delays, and the wait after the first
// renewal is a third of its hour's lease to the nanosecond. ENROLLMENT_NOT_LIVE exits
// exitRenewRefused so the worker shim can stop instead of restarting a renewer whose enrollment
// has ended.
func TestRenewSendsThePodsCurrentToken(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("first-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := clocktest.New(renewStart)
	var mu sync.Mutex
	var bodies []string
	first := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read renew body: %v", err)
		}
		mu.Lock()
		bodies = append(bodies, string(raw))
		n := len(bodies)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			if err := os.WriteFile(tokenFile, []byte("rotated-token\n"), 0o600); err != nil {
				t.Errorf("rotate token: %v", err)
			}
			first <- struct{}{}
			_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": fake.Now().Add(time.Hour)})
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "ENROLLMENT_NOT_LIVE", "error": "enrollment is not live"})
	}))
	defer srv.Close()
	client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stderr bytes.Buffer
	result := make(chan int, 1)
	go func() {
		result <- renewLoop(ctx, client, signer, enrollmentID, tokenFile, leasetime.Production(), &stderr, fake)
	}()
	testwait.Receive(t, "the first renewal", first)
	// A third of the hour's lease.
	next := renewStart.Add(20 * time.Minute)
	awaitRenewWait(t, fake, result, "the wait after the first renewal", next)
	fake.Set(next)
	if code := testwait.Receive(t, "renew loop exit", result); code != exitRenewRefused {
		t.Fatalf("renew loop exit = %d, want terminal-refusal code %d", code, exitRenewRefused)
	}
	if got := stderr.String(); !strings.Contains(got, "enrollment "+enrollmentID) || !strings.Contains(got, "HTTP 401 ENROLLMENT_NOT_LIVE") {
		t.Fatalf("terminal refusal stderr %q, want enrollment, HTTP status and broker code", got)
	}
	mu.Lock()
	got := append([]string(nil), bodies...)
	mu.Unlock()
	want := []string{`{"pod_token":"first-token"}`, `{"pod_token":"rotated-token"}`}
	if len(got) != len(want) {
		t.Fatalf("renew bodies %q, want %q", got, want)
	}
	for i := range want {
		if strings.TrimSpace(got[i]) != want[i] {
			t.Fatalf("renew body %d = %q, want %q", i, got[i], want[i])
		}
	}
}

// TestRenewWithoutAPodTokenFileSendsNoBody: a box renewal posts no body, and a refusal outside the
// terminal set (here an iat-skewed PROOF_INVALID) reaches the retry wait, production's first
// backoff of 2 s, rather than exit 76.
func TestRenewWithoutAPodTokenFileSendsNoBody(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	var mu sync.Mutex
	var bodies [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read renew body: %v", err)
		}
		mu.Lock()
		bodies = append(bodies, raw)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "PROOF_INVALID", "error": "proof invalid: iat outside the allowed skew"})
	}))
	defer srv.Close()
	client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
	fake := clocktest.New(renewStart)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan int, 1)
	go func() {
		result <- renewLoop(ctx, client, signer, enrollmentID, "", leasetime.Production(), io.Discard, fake)
	}()
	awaitRenewWait(t, fake, result, "an iat-skewed PROOF_INVALID", renewStart.Add(2*time.Second))
	mu.Lock()
	got := append([][]byte(nil), bodies...)
	mu.Unlock()
	if len(got) != 1 || len(got[0]) != 0 {
		t.Fatalf("renew bodies %q, want one request with no body", got)
	}
	cancel()
	if code := testwait.Receive(t, "renew loop exit after cancellation", result); code != 0 {
		t.Fatalf("renew loop exit after retry cancellation = %d, want 0", code)
	}
}

// TestRenewStopsOnlyForTerminalBrokerCodes: POD_TOKEN_REQUIRED and ENROLLMENT_NOT_LIVE exit 76,
// and so does an older broker's PROOF_INVALID that says the enrollment is not live (its renew
// handler's and its proof check's wording), since that broker has no ENROLLMENT_NOT_LIVE to send.
// The loop's clock fails the test at any wait (noWaitClock), so a terminal code that regresses to
// a retry fails at once, and the fake under it was never armed nor moved.
func TestRenewStopsOnlyForTerminalBrokerCodes(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	for _, tc := range []struct {
		code, message string
		status        int
	}{
		{"POD_TOKEN_REQUIRED", "a pod enrollment's renewal must carry its projected token", http.StatusForbidden},
		{"ENROLLMENT_NOT_LIVE", "enrollment is not live", http.StatusUnauthorized},
		{"PROOF_INVALID", "enrollment is not live", http.StatusUnauthorized},
		{"PROOF_INVALID", "proof invalid: not live", http.StatusUnauthorized},
	} {
		t.Run(tc.code+" "+tc.message, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": tc.code, "error": tc.message})
			}))
			defer srv.Close()
			client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			fake := clocktest.New(renewStart)
			clk := noWaitClock{Fake: fake, t: t, want: fmt.Sprintf("want it to exit %d at once on %s %q", exitRenewRefused, tc.code, tc.message)}
			if got := renewLoop(ctx, client, signer, enrollmentID, "", leasetime.Production(), io.Discard, clk); got != exitRenewRefused {
				t.Fatalf("renew loop exit = %d, want %d", got, exitRenewRefused)
			}
			if !fake.Now().Equal(renewStart) || fake.Arms() != 0 {
				t.Fatalf("renew loop exited with its clock at %s and %d waits armed on it, want it at %s with none", fake.Now(), fake.Arms(), renewStart)
			}
		})
	}
}

// TestRenewRetriesEveryOtherRefusal: a refusal outside the terminal set keeps the retry backoff.
// POD_IDENTITY_MISMATCH is among them because an older broker answers it for a token it could not
// verify while its issuer or key set was unreachable (a current one answers 503 ISSUER_UNAVAILABLE,
// whose Retry-After renew waits out); a real mismatch is bounded by the lease, after which the next
// renewal is ENROLLMENT_NOT_LIVE. POD_TOKEN_EXPIRED is retried with the token the file holds next,
// and PROOF_INVALID that does not say "not live" (clock skew, key, URL) can clear on its own. Each
// retry waits production's backoff, 2 s and then 4 s.
func TestRenewRetriesEveryOtherRefusal(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	for _, tc := range []struct {
		code, message string
		status        int
	}{
		{"POD_IDENTITY_MISMATCH", "the projected token does not identify this pod", http.StatusForbidden},
		{"POD_TOKEN_EXPIRED", "the projected token has expired (oidc: token expired at 2026-10-11T07:41:46Z)", http.StatusForbidden},
		{"PROOF_INVALID", "proof invalid: iat outside the allowed skew", http.StatusUnauthorized},
		{"PROOF_INVALID", "proof invalid: htm/htu do not match the request", http.StatusUnauthorized},
	} {
		t.Run(tc.code+" "+tc.message, func(t *testing.T) {
			tokenFile := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenFile, []byte("a-pod-token\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			requests := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				requests++
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": tc.code, "error": tc.message})
			}))
			defer srv.Close()
			client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
			fake := clocktest.New(renewStart)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan int, 1)
			go func() {
				result <- renewLoop(ctx, client, signer, enrollmentID, tokenFile, leasetime.Production(), io.Discard, fake)
			}()
			retry := renewStart.Add(2 * time.Second)
			awaitRenewWait(t, fake, result, tc.code, retry)
			fake.Set(retry)
			awaitRenewWait(t, fake, result, tc.code+" again", retry.Add(4*time.Second))
			mu.Lock()
			got := requests
			mu.Unlock()
			if got != 2 {
				t.Fatalf("broker requests after two %s refusals = %d, want 2", tc.code, got)
			}
			cancel()
			if code := testwait.Receive(t, "renew loop exit after cancellation", result); code != 0 {
				t.Fatalf("renew loop exit after cancellation = %d, want 0", code)
			}
		})
	}
}

// TestRenewRefusesAnUnreadableOrBlankPodTokenFile: a configured token file must be nonblank before
// cmdRenew sends anything. A blank projected file is never silently turned into the legacy
// bodyless renewal, at startup or after a successful renewal, and the refusal is an ERROR naming
// the enrollment, since the broker hears nothing and the lease lapses.
func TestRenewRefusesAnUnreadableOrBlankPodTokenFile(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv); it signals the test process or changes its signal handling (main.cmdRenew's signal.NotifyContext).
	var requests int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_ = json.NewEncoder(w).Encode(map[string]string{"code": "PROOF_INVALID", "error": "enrollment is not live"})
	}))
	defer srv.Close()
	keyDir := newKeyDir(t)
	t.Setenv("AGENT_SECRETS_URL", srv.URL)
	t.Setenv("AGENT_SECRETS_KEY_DIR", keyDir)
	t.Setenv("AGENT_SECRETS_HELPER_SOCK", "")
	for name, content := range map[string]*string{
		"unreadable": nil,
		"blank":      new(" \n\t "),
	} {
		t.Run(name, func(t *testing.T) {
			requests = 0
			path := filepath.Join(t.TempDir(), "token")
			if content != nil {
				if err := os.WriteFile(path, []byte(*content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			var stderr bytes.Buffer
			if code := cmdRenew([]string{"--pod-token-file", path}, io.Discard, &stderr); code != exitUsageError ||
				!strings.Contains(stderr.String(), "--pod-token-file") || strings.Contains(stderr.String(), path) {
				t.Fatalf("renew --pod-token-file %s: exit %d stderr %q, want usage naming the file by --pod-token-file, never by its path", name, code, stderr.String())
			}
			if want := "ERROR: enrollment " + testEnrollmentID + " cannot read its pod token"; !strings.Contains(stderr.String(), want) {
				t.Fatalf("renew --pod-token-file %s: stderr %q, want %q", name, stderr.String(), want)
			}
			if requests != 0 {
				t.Fatalf("blank/unreadable token sent %d broker requests, want none", requests)
			}
		})
	}
}

// TestRenewNeverSendsABlankLaterToken: after one successful renewal, a token file that turns blank
// is a local transient error and starts the retry wait, printed as an ERROR naming the enrollment;
// it never makes a second, bodyless request.
func TestRenewNeverSendsABlankLaterToken(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("first-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	fake := clocktest.New(renewStart)
	first := make(chan struct{}, 1)
	var mu sync.Mutex
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests++
		n := requests
		mu.Unlock()
		if n != 1 {
			t.Errorf("unexpected broker request %d", n)
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "ENROLLMENT_NOT_LIVE", "error": "enrollment is not live"})
			return
		}
		if err := os.WriteFile(tokenFile, []byte(" \n"), 0o600); err != nil {
			t.Errorf("blank the token: %v", err)
		}
		first <- struct{}{}
		_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": fake.Now().Add(time.Hour)})
	}))
	defer srv.Close()
	client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan int, 1)
	var stderr syncWriter
	go func() {
		result <- renewLoop(ctx, client, signer, enrollmentID, tokenFile, leasetime.Production(), &stderr, fake)
	}()
	testwait.Receive(t, "the first renewal", first)
	// A third of the hour's lease, then production's first backoff.
	next := renewStart.Add(20 * time.Minute)
	awaitRenewWait(t, fake, result, "the wait after the first renewal", next)
	fake.Set(next)
	awaitRenewWait(t, fake, result, "a blank later token", next.Add(2*time.Second))
	mu.Lock()
	got := requests
	mu.Unlock()
	if got != 1 {
		t.Fatalf("blank later token sent %d broker requests, want one", got)
	}
	if want := "ERROR: enrollment " + enrollmentID + " cannot read its pod token"; !strings.Contains(stderr.String(), want) {
		t.Fatalf("blank later token stderr %q, want %q", stderr.String(), want)
	}
	cancel()
	if code := testwait.Receive(t, "renew loop exit after cancellation", result); code != 0 {
		t.Fatalf("renew loop exit after cancellation = %d, want 0", code)
	}
}

// TestRenewTestSecondRefusedInOrdinaryBuildAndScalesBackoff: AGENT_SECRETS_RENEW_TEST_SECOND is a
// test's time unit for renew's loop. This package's tests are an ordinary build, which refuses it
// as a usage error before it sends the broker anything, and never prints its value. A test's build
// (renewTestSecondAllowed, which one row sets) takes a unit from 1ms to 1s for a pod's or a box's
// renewal and refuses every other value, and --sign-in; and renewLoop on the model that unit
// scales waits that model's backoffs, and a third of the lease read on its own clock. The settings
// file refuses the setting naming it, while a key the file does not take stays unnamed.
func TestRenewTestSecondRefusedInOrdinaryBuildAndScalesBackoff(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (t.Setenv, main.renewalSession, main.writeClientConfig); it sets the package variables renewTestSecondAllowed and clientConfig (main.loadClientConfig).
	const marker = "secret-marker"
	t.Run("the ordinary build refuses it before it sends anything", func(t *testing.T) {
		var requests atomic.Int64
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "ENROLLMENT_NOT_LIVE", "error": "enrollment is not live"})
		}))
		defer srv.Close()
		t.Setenv("AGENT_SECRETS_URL", srv.URL)
		t.Setenv("AGENT_SECRETS_KEY_DIR", newKeyDir(t))
		t.Setenv("AGENT_SECRETS_HELPER_SOCK", "")
		tokenFile := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(tokenFile, []byte("a-pod-token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		want := "agent-secrets renew: " + renewTestSecondVar + " is for tests alone and is refused by this build; unset it\n"
		for _, row := range []struct {
			name, value string
			args        []string
		}{
			{"a pod's renewal at a short unit", "50ms", []string{"--pod-token-file", tokenFile}},
			{"a box's renewal set to a marker", marker, nil},
		} {
			t.Run(row.name, func(t *testing.T) {
				requests.Store(0)
				t.Setenv(renewTestSecondVar, row.value)
				var stderr bytes.Buffer
				code := cmdRenew(row.args, io.Discard, &stderr)
				if sent := requests.Load(); code != exitUsageError || sent != 0 || stderr.String() != want {
					t.Fatalf("renew %q with %s set: exit %d, %d broker requests, stderr %q; want exit %d, no request and stderr %q, which prints no value",
						row.args, renewTestSecondVar, code, sent, stderr.String(), exitUsageError, want)
				}
			})
		}
	})
	t.Run("renewLoop on a scaled model waits its backoffs and a third of the lease on its clock", func(t *testing.T) {
		const unit = 50 * time.Millisecond
		const lease = 30 * unit
		fake := clocktest.New(renewStart)
		var mu sync.Mutex
		requests := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			requests++
			n := requests
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			switch n {
			case 6:
				_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": fake.Now().Add(lease)})
			case 7:
				_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": fake.Now().Add(-time.Minute)})
			default:
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "PROOF_INVALID", "error": "proof invalid: iat outside the allowed skew"})
			}
		}))
		defer srv.Close()
		client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		result := make(chan int, 1)
		var stderr syncWriter
		go func() {
			result <- renewLoop(ctx, client, signer, enrollmentID, "", leasetime.Production().Scale(unit), &stderr, fake)
		}()
		steps := []struct {
			what string
			wait time.Duration
		}{
			{"the first refusal", 100 * time.Millisecond},
			{"the second refusal", 200 * time.Millisecond},
			{"the third refusal", 400 * time.Millisecond},
			{"the fourth refusal", 500 * time.Millisecond},
			{"the fifth refusal", 500 * time.Millisecond},
			{"a renewal granting a lease of 30 units", leasetime.RenewAfter(lease)},
			{"a renewal whose lease had already ended", leasetime.RenewAfter(unit)},
			{"the first refusal after a renewal", 100 * time.Millisecond},
		}
		at := renewStart
		for i, step := range steps {
			at = at.Add(step.wait)
			awaitRenewWait(t, fake, result, step.what, at)
			if i < len(steps)-1 {
				fake.Set(at)
			}
		}
		cancel()
		if code := testwait.Receive(t, "renew loop exit after cancellation", result); code != 0 {
			t.Fatalf("renew loop exit after cancellation = %d, want 0", code)
		}
		mu.Lock()
		got := requests
		mu.Unlock()
		if got != len(steps) {
			t.Fatalf("broker requests = %d, want one for each of the %d waits", got, len(steps))
		}
		var retries []string
		for line := range strings.Lines(stderr.String()) {
			if _, after, ok := strings.Cut(strings.TrimSpace(line), "; retrying in "); ok {
				retries = append(retries, after)
			}
		}
		if want := []string{"100ms", "200ms", "400ms", "500ms", "500ms", "100ms"}; !slices.Equal(retries, want) {
			t.Fatalf("renew loop printed retries in %q, want %q; stderr %q", retries, want, stderr.String())
		}
	})
	t.Run("a test build takes a unit from 1ms to 1s for a pod's or a box's renewal alone", func(t *testing.T) {
		allowed := renewTestSecondAllowed
		renewTestSecondAllowed = true
		t.Cleanup(func() { renewTestSecondAllowed = allowed })
		t.Setenv(renewTestSecondVar, "")
		for _, signIn := range []bool{false, true} {
			if model, err := renewModel(signIn); err != nil || model != leasetime.Production() {
				t.Fatalf("renewModel(%t) with %s unset = %+v, %v; want leasetime.Production()", signIn, renewTestSecondVar, model, err)
			}
		}
		for _, row := range []struct {
			value string
			unit  time.Duration
		}{{"1ms", time.Millisecond}, {"50ms", 50 * time.Millisecond}, {"1s", time.Second}} {
			t.Setenv(renewTestSecondVar, row.value)
			if model, err := renewModel(false); err != nil || model != leasetime.Production().Scale(row.unit) {
				t.Fatalf("renewModel with %s=%s = %+v, %v; want leasetime.Production().Scale(%v)", renewTestSecondVar, row.value, model, err, row.unit)
			}
		}
		refused := renewTestSecondVar + " is no duration from 1ms to 1s " + valueNotPrinted + "; unset it"
		for _, value := range []string{"0", " ", "999us", "1001ms", "abc"} {
			t.Setenv(renewTestSecondVar, value)
			if model, err := renewModel(false); err == nil || err.Error() != refused || model != (leasetime.Model{}) {
				t.Fatalf("renewModel with %s=%q = %+v, %v; want no model and %q, which prints no value", renewTestSecondVar, value, model, err, refused)
			}
		}
		t.Setenv(renewTestSecondVar, "50ms")
		want := renewTestSecondVar + " does not apply to --sign-in; unset it"
		if model, err := renewModel(true); err == nil || err.Error() != want || model != (leasetime.Model{}) {
			t.Fatalf("renewModel for --sign-in with %s=50ms = %+v, %v; want no model and %q", renewTestSecondVar, model, err, want)
		}
	})
	t.Run("the settings file refuses it naming it, and a key it does not take stays unnamed", func(t *testing.T) {
		path := writeClientConfig(t, renewTestSecondVar+"="+marker+"\n")
		want := path + " line 1 sets " + renewTestSecondVar + ", which is for tests alone and never allowed in the settings file; remove it"
		if err := loadClientConfig(); err == nil || err.Error() != want || clientConfig != nil {
			t.Fatalf("loadClientConfig of %s=%s = %v, settings %v; want nothing read and %q, which prints no value", renewTestSecondVar, marker, err, clientConfig, want)
		}
		path = writeClientConfig(t, "ARBITRARY_UNKNOWN_SETTING=marker-of-the-value\n")
		err := loadClientConfig()
		if err == nil || clientConfig != nil {
			t.Fatalf("loadClientConfig of a key the file does not take = %v, settings %v; want it refused and nothing read", err, clientConfig)
		}
		wantNamedNotPrinted(t, "the refusal", err.Error(), []string{path + " line 1 sets a key this file does not take (not printed)"}, "ARBITRARY_UNKNOWN_SETTING", "marker-of-the-value", renewTestSecondVar)
	})
}

func TestUsageDocumentsPermanentRenewalRefusalExit(t *testing.T) {
	t.Parallel()
	if !strings.Contains(usage(), "76 permanent renewal refusal") {
		t.Fatalf("usage does not document exit 76: %q", usage())
	}
}

// TestRenewHelpNamesTheTerminalSet: renew's help names every member of terminalRenewal, so the
// help and the set Permanent reads cannot drift apart.
func TestRenewHelpNamesTheTerminalSet(t *testing.T) {
	t.Parallel()
	summary := strings.ReplaceAll(lookupCommand("renew").summary, "\n", " ")
	for _, want := range append(append([]string(nil), terminalRenewal.Codes...), terminalRenewal.LegacyCode, `"`+terminalRenewal.LegacyMessage+`"`) {
		if !strings.Contains(summary, want) {
			t.Errorf("renew help %q does not name %s", summary, want)
		}
	}
	if strings.Contains(summary, "POD_IDENTITY_MISMATCH") {
		t.Errorf("renew help %q names POD_IDENTITY_MISMATCH, which retries", summary)
	}
}

// TestRenewWaitsOutA503sRetryAfter: a renewal the broker answers 503 with Retry-After, its answer
// when it could not check the pod's token because the issuer's key set could not be read, is tried
// again after the larger of renew's own backoff (production's 2 s, doubling to 10 s) and that
// wait, a wait above a minute read as a minute. Each answer is the broker's own
// (unreadablekeysettest) with its Retry-After alone changed per row. "5 s at 2 s": the first retry
// waits the 5 s over the 2 s backoff. "5 s at 10 s": the backoff passes the 5 s at its third step,
// 8 s, and the fourth waits the backoff's 10 s. "90 s": 60 s. "a front door's 503": a 503 that is
// not the broker's ISSUER_UNAVAILABLE, such as a front door's with no broker behind it, keeps the
// 2 s backoff whatever wait it names, the schedule the broker's lease bound walks.
//
// The loop waits on a fake clock, which the test moves only once the loop has armed the wait the
// row names (awaitRenewWait), so each wait is read to the nanosecond and no renewal can reach the
// stand-in before the test moves the clock to the end of the wait before it. The stand-in answers
// a row's 503s, one for each wait the row names, then the 200 a renewal gets in this file's other
// tests, a lease of an hour on the fake clock, and counts the renewals it is sent: when the loop
// arms its wait after the nth 503, the stand-in has been sent n renewals. The run ends on the
// stand-in's 200, which the loop takes as a renewal: the wait it arms next is the lease's renewal
// step, a third of the hour, and no retry wait.
func TestRenewWaitsOutA503sRetryAfter(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (main.renewalSession, t.Setenv at renew_test.go:69).
	fixture := unreadablekeysettest.Read(t).JSONRoute
	for _, row := range []struct {
		name       string
		retryAfter string
		frontDoor  bool
		want       []time.Duration
	}{
		{"5 s at 2 s", "5", false, []time.Duration{5 * time.Second}},
		{"5 s at 10 s", "5", false, []time.Duration{5 * time.Second, 5 * time.Second, 8 * time.Second, 10 * time.Second}},
		{"90 s", "90", false, []time.Duration{time.Minute}},
		{"a front door's 503", "30", true, []time.Duration{2 * time.Second}},
	} {
		t.Run(row.name, func(t *testing.T) {
			tokenFile := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(tokenFile, []byte("a-pod-token\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			answer := fixture.Asking(row.retryAfter)
			fake := clocktest.New(renewStart)
			var mu sync.Mutex
			renewals := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				mu.Lock()
				renewals++
				n := renewals
				mu.Unlock()
				if n > len(row.want) {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": fake.Now().Add(time.Hour)})
					return
				}
				if row.frontDoor {
					w.Header().Set("Retry-After", row.retryAfter)
					http.Error(w, "no healthy upstream", http.StatusServiceUnavailable)
					return
				}
				answer.Write(w)
			}))
			defer srv.Close()
			sent := func() int {
				mu.Lock()
				defer mu.Unlock()
				return renewals
			}
			client, signer, enrollmentID, _ := renewalSession(t, srv.URL)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			result := make(chan int, 1)
			go func() {
				result <- renewLoop(ctx, client, signer, enrollmentID, tokenFile, leasetime.Production(), io.Discard, fake)
			}()
			at := renewStart
			for i, wait := range row.want {
				at = at.Add(wait)
				awaitRenewWait(t, fake, result, fmt.Sprintf("its %s wait after 503 %d asking %s s", wait, i+1, row.retryAfter), at)
				if n := sent(); n != i+1 {
					t.Fatalf("the stand-in was sent %d renewals when renew armed its wait after 503 %d, want %d", n, i+1, i+1)
				}
				fake.Set(at)
			}
			awaitRenewWait(t, fake, result, "the renewal the stand-in answered 200 with a lease of an hour", at.Add(leasetime.RenewAfter(time.Hour)))
			if n, want := sent(), len(row.want)+1; n != want {
				t.Fatalf("the stand-in was sent %d renewals, want %d: one for each 503, then the one it answered 200", n, want)
			}
			cancel()
			if code := testwait.Receive(t, "renew loop exit after cancellation", result); code != 0 {
				t.Fatalf("renew loop exit after cancellation = %d, want 0", code)
			}
		})
	}
}
