package gcp

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/envoy/testexec"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/testwait"
)

// The front door's certificate scripts (dispatch_frontdoor.go), run rather than read: each test
// renders a script as the Deployment does, for paths rooted in the test's own directories, and runs
// it on the shell shellCommand names, against real certificates on disk and a stand-in API
// server holding Secret <hostname>-tailnet-tls. A missing tool fails the test rather than skipping
// it: without it nothing here judges the scripts.

const (
	frontDoorTestFQDN = "example-dispatch.example-tailnet.ts.net"
	frontDoorTestPod  = "example-dispatch-tailnet-"
)

// requireFrontDoorTools fails the test unless every tool the certificate scripts call is on PATH.
func requireFrontDoorTools(t *testing.T) {
	t.Helper()
	for _, tool := range []string{"sh", "curl", "openssl", "base64", "date", "sed", "tr", "grep"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("%s is not on PATH; frontDoorToolsImage carries it, and this test fails rather than skips", tool)
		}
	}
}

// runFrontDoorScript runs script with env added, and returns what it wrote to stdout and stderr
// and how it exited.
func runFrontDoorScript(t *testing.T, script string, env ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut strings.Builder
	cmd := shellCommand(t, "-c", script)
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err = cmd.Run()
	if killedBySignal(cmd) {
		t.Fatalf("the script did not finish:\n%s\n%s", out.String(), errOut.String())
	}
	return out.String(), errOut.String(), err
}

// writeFrontDoorCert writes a self-signed certificate for name, expiring at notAfter, as
// <dir>/<base>.crt and <base>.key, and returns its PEM.
func writeFrontDoorCert(t *testing.T, dir, base, name string, notAfter time.Time) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		DNSNames:     []string{name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     notAfter,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, base+".key"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))
	certPEM := string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))
	require.NoError(t, os.WriteFile(filepath.Join(dir, base+".crt"), []byte(certPEM), 0o644))
	return certPEM
}

// frontDoorTestToken is the ServiceAccount token newFrontDoorCertPaths mounts, the one bearer the
// test API servers admit, so a request that carried none, or another, is refused.
const frontDoorTestToken = "not-a-real-token"

// newFrontDoorCertPaths roots a dispatchCertPaths in the test's own directories, with tailscaled's
// certificate cache created as tailscaled creates it, and a token for the scripts to present.
func newFrontDoorCertPaths(t *testing.T, secretURL string) dispatchCertPaths {
	t.Helper()
	p := dispatchCertPaths{service: tailnetServicePaths{mount: t.TempDir()}, secret: t.TempDir(), tokens: t.TempDir(), secretURL: secretURL}
	require.NoError(t, os.MkdirAll(p.cache(), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(p.tokens, "token"), []byte(frontDoorTestToken), 0o600))
	return p
}

// The pod's grace period holds the tailscale container's preStop hook and then containerboot's own
// shutdown, so a replaced pod's node drains and logs out before the kubelet kills it.
func TestDispatchFrontDoorGraceCoversTheShutdown(t *testing.T) {
	t.Parallel()
	require.GreaterOrEqual(t, dispatchFrontDoorGraceSeconds, tailnetShutdownSeconds)
}

// cert-seed copies a published certificate, its key and the ACME account key into tailscaled's
// cache, owner-only, before tailscaled starts, and creates the state directory as the pod's uid.
// The negative controls: a Secret with any of the three keys missing or empty seeds nothing, and
// the pod starts with an empty cache and no error.
func TestDispatchCertSeedSeedsTheCacheFromThePublishedSecret(t *testing.T) {
	t.Parallel()
	requireFrontDoorTools(t)
	p := dispatchCertPaths{service: tailnetServicePaths{mount: t.TempDir()}, secret: t.TempDir()}
	published := writeFrontDoorCert(t, p.secret, "tls", frontDoorTestFQDN, time.Now().Add(60*24*time.Hour))
	require.NoError(t, os.WriteFile(filepath.Join(p.secret, "acme-account.key.pem"), []byte("account key"), 0o644))

	stdout, stderr, err := runFrontDoorScript(t, dispatchCertSeedScript(p, frontDoorTestFQDN))
	require.NoError(t, err, stderr)
	require.Contains(t, stdout, "seeded the cached certificate for "+frontDoorTestFQDN)
	info, err := os.Stat(p.service.stateDir())
	require.NoError(t, err, "cert-seed creates the state directory")
	require.True(t, info.IsDir())
	info, err = os.Stat(p.cache())
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm(), "the cache is searchable by the pod's uid alone")
	for file, mode := range map[string]os.FileMode{frontDoorTestFQDN + ".crt": 0o644, frontDoorTestFQDN + ".key": 0o600, "acme-account.key.pem": 0o600} {
		info, err := os.Stat(filepath.Join(p.cache(), file))
		require.NoError(t, err, file)
		require.Equal(t, mode, info.Mode().Perm(), file)
	}
	cached, err := os.ReadFile(filepath.Join(p.cache(), frontDoorTestFQDN+".crt"))
	require.NoError(t, err)
	require.Equal(t, published, string(cached))

	for _, missing := range []string{"tls.crt", "tls.key", "acme-account.key.pem"} {
		t.Run("without "+missing, func(t *testing.T) {
			q := dispatchCertPaths{service: tailnetServicePaths{mount: t.TempDir()}, secret: t.TempDir()}
			writeFrontDoorCert(t, q.secret, "tls", frontDoorTestFQDN, time.Now().Add(60*24*time.Hour))
			require.NoError(t, os.WriteFile(filepath.Join(q.secret, "acme-account.key.pem"), []byte("account key"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(q.secret, missing), nil, 0o644), "the kubelet mounts a key with no value as an empty file")
			stdout, stderr, err := runFrontDoorScript(t, dispatchCertSeedScript(q, frontDoorTestFQDN))
			require.NoError(t, err, "an unpublished certificate is no error: %s", stderr)
			require.Contains(t, stdout, "no published certificate in "+q.secret)
			entries, err := os.ReadDir(q.cache())
			require.NoError(t, err, "the cache exists for tailscaled")
			require.Empty(t, entries, "nothing is seeded")
		})
	}
}

// frontDoorSecretStore is the one Kubernetes Secret every front-door pod's publisher patches,
// behind a server that applies each merge patch to it, writes it where the kubelet's mount shows
// it, and records what was written.
type frontDoorSecretStore struct {
	dir    string
	url    string
	mu     sync.Mutex
	writes []map[string]string
}

func newFrontDoorSecretStore(t *testing.T) *frontDoorSecretStore {
	t.Helper()
	s := &frontDoorSecretStore{dir: t.TempDir()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			http.Error(w, "want PATCH, got "+r.Method, http.StatusBadRequest)
			return
		}
		if got := r.Header.Get("Content-Type"); got != "application/merge-patch+json" {
			http.Error(w, "want a merge patch, got "+got, http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+frontDoorTestToken {
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var patch struct{ Data map[string]string }
		if err := json.Unmarshal(body, &patch); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		s.writes = append(s.writes, patch.Data)
		for key, encoded := range patch.Data {
			raw, err := base64.StdEncoding.DecodeString(encoded)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if err := os.WriteFile(filepath.Join(s.dir, key), raw, 0o600); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(server.Close)
	s.url = server.URL + "/api/v1/namespaces/dispatch/secrets/example-dispatch-tailnet-tls"
	return s
}

func (s *frontDoorSecretStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.writes)
}

// hold puts a certificate in the Secret, as the kubelet's mount shows it.
func (s *frontDoorSecretStore) hold(t *testing.T, certPEM string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(s.dir, "tls.crt"), []byte(certPEM), 0o600))
}

// published is the certificate in the Secret now, or "" when it holds none.
func (s *frontDoorSecretStore) published(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(s.dir, "tls.crt"))
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	require.NoError(t, err)
	return string(b)
}

// publishPod is one front-door pod's publisher: its own tailscaled cache and one pass of the loop.
type publishPod struct {
	paths  dispatchCertPaths
	script string
}

// newPublishPod renders dispatchCertPublishScript for a pod writing into store, with the claim gate
// and the endless loop (dispatchCertPublishLoop) replaced by one publish so a test drives one pass.
// The substitution must bite, or the test would hang on the loop, so the tail is asserted first.
func newPublishPod(t *testing.T, store *frontDoorSecretStore) *publishPod {
	t.Helper()
	requireFrontDoorTools(t)
	paths := newFrontDoorCertPaths(t, store.url)
	paths.secret = store.dir
	script := dispatchCertPublishScript(paths, frontDoorTestFQDN)
	require.True(t, strings.HasSuffix(script, dispatchCertPublishLoop), "the publisher ends with the loop this test replaces:\n%s", script)
	return &publishPod{paths: paths, script: strings.TrimSuffix(script, dispatchCertPublishLoop) + "publish\n"}
}

// holds puts a certificate for name, expiring at notAfter, in this pod's cache under the Service
// name's file, with the ACME account key beside it.
func (p *publishPod) holds(t *testing.T, name string, notAfter time.Time) {
	t.Helper()
	writeFrontDoorCert(t, p.paths.cache(), frontDoorTestFQDN, name, notAfter)
	require.NoError(t, os.WriteFile(filepath.Join(p.paths.cache(), "acme-account.key.pem"), []byte("account key"), 0o600))
}

// publish runs one pass with env added. The loop keeps going past a failure by design, so a
// non-zero exit is the test's problem and not the behaviour under test.
func (p *publishPod) publish(t *testing.T, env ...string) {
	t.Helper()
	stdout, stderr, err := runFrontDoorScript(t, p.script, env...)
	require.NoError(t, err, "one pass of the publisher: %s %s", stdout, stderr)
}

// run runs passes passes in one shell, as the container does.
func (p *publishPod) run(t *testing.T, passes int) (stdout, stderr string, err error) {
	t.Helper()
	return runFrontDoorScript(t, p.script+strings.Repeat("publish\n", passes-1))
}

// A pod publishes its certificate only when it is later than the published one: a later one
// replaces the Secret's, an earlier one leaves it. An order, not a difference, so pods holding
// different certificates do not overwrite each other for ever.
func TestDispatchCertPublishWritesOnlyALaterCertificate(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	later := writeFrontDoorCert(t, t.TempDir(), "later", frontDoorTestFQDN, time.Now().Add(80*24*time.Hour))
	store.hold(t, later)

	earlier := newPublishPod(t, store)
	earlier.holds(t, frontDoorTestFQDN, time.Now().Add(40*24*time.Hour))
	earlier.publish(t)
	require.Zero(t, store.count(), "a pod whose certificate expires before the published one writes nothing")
	require.Equal(t, later, store.published(t))

	latest := newPublishPod(t, store)
	latest.holds(t, frontDoorTestFQDN, time.Now().Add(85*24*time.Hour))
	latest.publish(t)
	require.Equal(t, 1, store.count(), "a pod whose certificate expires after the published one writes it")
	require.NotEqual(t, later, store.published(t))
	latest.publish(t)
	require.Equal(t, 1, store.count(), "and then goes quiet: the published certificate is its own")
}

// The ServiceAccount's token and the certificate's private keys reach the API server, and no
// command's arguments, which every process of the pod can read. The publisher runs under a curl
// that writes down every argument it is handed and then runs the real one. The server admits only
// the mounted token, so the write proves the bearer arrived; the record must hold the Secret's
// URL, so it is the publish call's own, and none of the three.
func TestDispatchCertPublishPutsNoCredentialInACommandLine(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	p := newPublishPod(t, store)
	p.holds(t, frontDoorTestFQDN, time.Now().Add(60*24*time.Hour))
	realCurl, err := exec.LookPath("curl")
	require.NoError(t, err)
	shim := t.TempDir()
	record := filepath.Join(shim, "arguments")
	require.NoError(t, testexec.WriteFile(filepath.Join(shim, "curl"),
		[]byte(fmt.Sprintf("#!/bin/sh\nprintf '%%s\\n' \"$@\" >>%q\nexec %q \"$@\"\n", record, realCurl)), 0o755))

	p.publish(t, "PATH="+shim+string(os.PathListSeparator)+os.Getenv("PATH"))
	require.Equal(t, 1, store.count(), "the publish reached the API server, which admits only the mounted token")
	arguments, err := os.ReadFile(record)
	require.NoError(t, err)
	require.Contains(t, string(arguments), store.url, "the record is the publish call's own")
	key, err := os.ReadFile(filepath.Join(p.paths.cache(), frontDoorTestFQDN+".key"))
	require.NoError(t, err)
	for what, secret := range map[string]string{
		"the ServiceAccount token":      frontDoorTestToken,
		"the certificate's private key": base64.StdEncoding.EncodeToString(key),
		"the ACME account key":          base64.StdEncoding.EncodeToString([]byte("account key")),
	} {
		require.False(t, strings.Contains(string(arguments), secret), "%s is in curl's command line", what)
	}
}

// Two pods whose certificates expire at the same instant converge. The comparison is -le for
// exactly this case: with -lt neither pod would see the other's as later or equal, and both would
// write every pass for ever.
func TestDispatchCertPublishConvergesOnAnEqualExpiry(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	expiry := time.Now().Add(60 * 24 * time.Hour).Truncate(time.Second)
	a, b := newPublishPod(t, store), newPublishPod(t, store)
	a.holds(t, frontDoorTestFQDN, expiry)
	b.holds(t, frontDoorTestFQDN, expiry)

	a.publish(t)
	require.Equal(t, 1, store.count(), "pod A writes into an empty Secret")
	for pass := range 3 {
		b.publish(t)
		a.publish(t)
		require.Equal(t, 1, store.count(), "after pass %d: pod B's certificate expires at the same instant as the published one, so neither pod writes again", pass+1)
	}
}

// A certificate in the Secret for another name is replaced, however long it has left: the order
// the loop decides by holds only between certificates for one name.
func TestDispatchCertPublishReplacesACertificateForAnotherName(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	stale := writeFrontDoorCert(t, t.TempDir(), "stale", "old-name.example-tailnet.ts.net", time.Now().Add(300*24*time.Hour))
	store.hold(t, stale)

	p := newPublishPod(t, store)
	p.holds(t, frontDoorTestFQDN, time.Now().Add(30*24*time.Hour))
	p.publish(t)
	require.Equal(t, 1, store.count(), "a certificate for another name is not comparable with this pod's and is replaced")
	require.NotEqual(t, stale, store.published(t))
	p.publish(t)
	require.Equal(t, 1, store.count(), "the pod does not rewrite its own certificate")
}

// The name match reads the subjectAltName and matches it whole: a name that only begins with the
// Service's, or a wildcard over it, is no match, so the published certificate is replaced.
func TestDispatchCertPublishMatchesTheNameExactly(t *testing.T) {
	t.Parallel()
	for _, name := range []string{frontDoorTestFQDN + ".other.example", "*.example-tailnet.ts.net", "x" + frontDoorTestFQDN} {
		t.Run(name, func(t *testing.T) {
			store := newFrontDoorSecretStore(t)
			store.hold(t, writeFrontDoorCert(t, t.TempDir(), "near", name, time.Now().Add(300*24*time.Hour)))
			p := newPublishPod(t, store)
			p.holds(t, frontDoorTestFQDN, time.Now().Add(30*24*time.Hour))
			p.publish(t)
			require.Equal(t, 1, store.count(), "a certificate for %s is not one for %s", name, frontDoorTestFQDN)
		})
	}
}

// The name check must not rest on openssl's exit status: on the OpenSSL 3.0 releases images carry,
// `openssl x509 -checkhost` over a certificate for another name prints its verdict and exits 0.
// This drives the publisher with an openssl that answers -checkhost that way.
func TestDispatchCertPublishReplacesACertificateForAnotherNameWhenCheckhostExitsZero(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	stale := writeFrontDoorCert(t, t.TempDir(), "stale", "old-name.example-tailnet.ts.net", time.Now().Add(300*24*time.Hour))
	store.hold(t, stale)
	real, err := exec.LookPath("openssl")
	require.NoError(t, err)
	shim := t.TempDir()
	require.NoError(t, testexec.WriteFile(filepath.Join(shim, "openssl"), []byte(fmt.Sprintf(`#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "-checkhost" ]; then
    %[1]q "$@"
    exit 0
  fi
done
exec %[1]q "$@"
`, real)), 0o755))

	p := newPublishPod(t, store)
	p.holds(t, frontDoorTestFQDN, time.Now().Add(30*24*time.Hour))
	p.publish(t, "PATH="+shim+string(os.PathListSeparator)+os.Getenv("PATH"))
	require.Equal(t, 1, store.count(), "with an openssl whose -checkhost exits 0 either way, a certificate for another name is still replaced")
	require.NotEqual(t, stale, store.published(t))
}

// A cache this container's identity cannot read ends the container, naming the path and its uid:
// skipping the pass instead would leave the Secret empty with nothing saying why, and an identity
// that cannot read the cache now never will.
func TestDispatchCertPublishExitsWhenItCannotReadTheCache(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("running as euid 0, which permission bits do not restrict, so no path in the cache can be made unreadable")
	}
	for _, c := range []struct {
		name string
		path func(p *publishPod) string
	}{
		{"certs directory", func(p *publishPod) string { return p.paths.cache() }},
		{"key", func(p *publishPod) string { return filepath.Join(p.paths.cache(), frontDoorTestFQDN+".key") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newFrontDoorSecretStore(t)
			p := newPublishPod(t, store)
			p.holds(t, frontDoorTestFQDN, time.Now().Add(30*24*time.Hour))
			path := c.path(p)
			info, err := os.Stat(path)
			require.NoError(t, err)
			require.NoError(t, os.Chmod(path, 0))
			t.Cleanup(func() { _ = os.Chmod(path, info.Mode().Perm()) })

			_, stderr, err := p.run(t, 1)
			var exit *exec.ExitError
			require.ErrorAs(t, err, &exit, "one pass over an unreadable %s exits non-zero (stderr: %q)", c.name, stderr)
			require.Contains(t, stderr, path)
			require.Contains(t, stderr, "uid "+strconv.Itoa(os.Getuid()))
			require.Zero(t, store.count())
		})
	}
}

// Until tailscaled's first order the cache is empty, which is normal: the pass writes nothing,
// exits 0, and says once, not every 60 s, what it waits for.
func TestDispatchCertPublishSaysOnceThatItIsWaitingForACertificate(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	p := newPublishPod(t, store)
	stdout, stderr, err := p.run(t, 2)
	require.NoError(t, err, stderr)
	require.Equal(t, 1, strings.Count(stdout, "waiting for tailscaled to cache a certificate under "+p.paths.cache()), stdout)
	require.Zero(t, store.count())
}

// certPublishRun is cert-publish's whole program running in the background: its exit, once
// exited is closed, the files its output goes to, and the files the pauses of its publishing loop
// and of its claim gate are recorded in.
type certPublishRun struct {
	cmd                    *exec.Cmd
	exited                 chan struct{}
	err                    error
	stdout, stderr         string
	loopPaused, gatePaused string
}

// output is what the program has written so far.
func (r *certPublishRun) output(t *testing.T) (stdout, stderr string) {
	t.Helper()
	out, err := os.ReadFile(r.stdout)
	require.NoError(t, err)
	errOut, err := os.ReadFile(r.stderr)
	require.NoError(t, err)
	return string(out), string(errOut)
}

// pauses is the pid of each pause the publishing loop has begun so far, in order.
func (r *certPublishRun) pauses(t *testing.T) []int {
	t.Helper()
	return recordedPIDs(t, r.loopPaused)
}

// gatePauses is the pid of each pause the claim gate has begun so far, in order: the gate pauses
// only once one of its passes has returned.
func (r *certPublishRun) gatePauses(t *testing.T) []int {
	t.Helper()
	return recordedPIDs(t, r.gatePaused)
}

// recordedPIDs reads the pids the sleep on PATH appended to path, each with a newline, before it
// slept. A line with no newline yet is still being written, so it is not counted.
func recordedPIDs(t *testing.T, path string) []int {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	require.NoError(t, err)
	lines := strings.Split(string(b), "\n")
	pids := make([]int, 0, len(lines)-1)
	for _, line := range lines[:len(lines)-1] {
		pid, err := strconv.Atoi(line)
		require.NoError(t, err, "a pause recorded no pid:\n%s", b)
		pids = append(pids, pid)
	}
	return pids
}

// startCertPublish starts cert-publish's whole program for paths, the claim gate and the
// publishing loop as the container runs them, with a sleep first on PATH that records the pid of
// each of the loop's 60 s pauses (pauses) and of the gate's 30 s pauses (gatePauses). It cuts
// each of the loop's pauses to a fifth of a second or, when realPublishPause is set, makes each
// last until the test ends it; when killGate is set it kills the gate at its 30 s pause, as an
// out-of-memory kill would end it. The output goes to files, so the test reads it while the
// program runs, and the shell leads a process group of its own, which the test's cleanup kills
// with every process the program started. The shell's one bound is the test binary's deadline
// (shellCommandUntilTheTestDeadline): each test of it waits for an event of the program with no
// span of its own.
func startCertPublish(t *testing.T, paths dispatchCertPaths, killGate, realPublishPause bool) *certPublishRun {
	t.Helper()
	requireFrontDoorTools(t)
	realSleep, err := exec.LookPath("sleep")
	require.NoError(t, err)
	gatePause := fmt.Sprintf("exec %q 30", realSleep)
	if killGate {
		gatePause = `kill -KILL "$PPID"`
	}
	publishPause := fmt.Sprintf("exec %q 0.2", realSleep)
	if realPublishPause {
		// A day: longer than any test binary runs, so the pause never ends by itself.
		publishPause = fmt.Sprintf("exec %q 86400", realSleep)
	}
	shim := t.TempDir()
	loopPaused, gatePaused := filepath.Join(shim, "loop-pauses"), filepath.Join(shim, "gate-pauses")
	require.NoError(t, testexec.WriteFile(filepath.Join(shim, "sleep"), []byte(fmt.Sprintf(`#!/bin/sh
case "$1" in
60) echo $$ >>%[4]q; %[3]s ;;
30) echo $$ >>%[5]q; %[2]s ;;
*) exec %[1]q "$@" ;;
esac
`, realSleep, gatePause, publishPause, loopPaused, gatePaused)), 0o755))

	dir := t.TempDir()
	run := &certPublishRun{
		exited:     make(chan struct{}),
		stdout:     filepath.Join(dir, "stdout"),
		stderr:     filepath.Join(dir, "stderr"),
		loopPaused: loopPaused,
		gatePaused: gatePaused,
	}
	stdout, err := os.Create(run.stdout)
	require.NoError(t, err)
	defer stdout.Close()
	stderr, err := os.Create(run.stderr)
	require.NoError(t, err)
	defer stderr.Close()
	cmd := shellCommandUntilTheTestDeadline(t, "-c", dispatchCertPublishScript(paths, frontDoorTestFQDN))
	cmd.Env = append(os.Environ(), "PATH="+shim+string(os.PathListSeparator)+os.Getenv("PATH"), "HOSTNAME="+frontDoorTestPod+"a")
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	require.NoError(t, cmd.Start())
	run.cmd = cmd
	go func() {
		run.err = cmd.Wait()
		close(run.exited)
	}()
	t.Cleanup(func() {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-run.exited
		// What the program said, for a test that failed waiting for something in it.
		if t.Failed() {
			stdout, stderr := run.output(t)
			t.Logf("cert-publish wrote:\n%s%s", stdout, stderr)
		}
	})
	return run
}

// Only the claim gate lets the pod advertise, and nothing in the container restarts it by itself:
// when it dies, the publishing loop's next pass says so in one line naming it and exits 1, so the
// container restarts and the pod's restart count shows it. The negative control: with the gate
// alive, the loop keeps running and says nothing of it.
func TestDispatchCertPublishExitsWhenTheClaimGateDies(t *testing.T) {
	t.Parallel()
	const gateLine = "the claim gate (pid "
	store := newFrontDoorSecretStore(t)

	t.Run("the gate dies", func(t *testing.T) {
		run := startCertPublish(t, newFrontDoorCertPaths(t, store.url), true, false)
		testwait.Receive(t, "cert-publish to exit once the claim gate it needs was killed", run.exited)
		stdout, stderr := run.output(t)
		var exit *exec.ExitError
		require.ErrorAs(t, run.err, &exit, "cert-publish exits non-zero once its gate is gone (stderr: %q)", stderr)
		require.Equal(t, 1, exit.ExitCode(), stderr)
		require.Equal(t, 1, strings.Count(stderr, gateLine), "one line names the gate:\n%s", stderr)
		require.Contains(t, stdout, "node id is not read yet", "the gate ran its pass before it was killed")
	})

	t.Run("the gate lives", func(t *testing.T) {
		run := startCertPublish(t, newFrontDoorCertPaths(t, store.url), false, false)
		running := func() {
			select {
			case <-run.exited:
				stdout, stderr := run.output(t)
				t.Fatalf("cert-publish exited (%v) with its gate alive:\n%s%s", run.err, stdout, stderr)
			default:
			}
		}
		// Each pass of the publishing loop checks the gate before it publishes
		// (dispatchCertPublishLoop), and the first pass's own line is written by the publish that
		// follows that check. The gate runs beside the loop in a process of its own and writes its
		// own pass's line when it gets there, which can come after the loop's, so both lines are
		// waited for, and the gate's first pause too: the gate pauses only once its pass has
		// returned, so a gate that ends after its pass never gets there.
		begun := testwait.Until(t, "the publishing loop's first pass, which follows its first reading of the gate, and the gate's own first pass and the pause after it", func() (int, bool) {
			running()
			stdout, _ := run.output(t)
			ready := len(run.gatePauses(t)) > 0 &&
				strings.Contains(stdout, "waiting for tailscaled to cache a certificate") &&
				strings.Contains(stdout, "node id is not read yet")
			// Counted after the gate's pause was seen, so every pause past this count began after it.
			return len(run.pauses(t)), ready
		})
		// The loop's checks so far may all have come before the gate's pause. The loop's pause after
		// the next one begins only once the loop has checked the gate again after that pause began,
		// and found it alive.
		testwait.Until(t, "two more pauses of the publishing loop, the second after a check of the gate made once the gate was in its pause", func() (int, bool) {
			running()
			n := len(run.pauses(t))
			return n, n >= begun+2
		})
		running()
		stdout, stderr := run.output(t)
		require.NotContains(t, stderr, gateLine)
		require.Contains(t, stdout, "node id is not read yet", "the gate runs")
	})
}

// cert-publish is its container's PID 1, which Linux sends no signal it has no handler for, so
// it exits 0 on SIGTERM, and at once while its publishing loop sleeps its 60 seconds: the sleep
// runs under wait, which a trapped signal ends. Without the trap the test's shell dies of the
// signal ("signal: terminated"); with a foreground sleep it exits only when the sleep returns,
// and here the loop's pause lasts until the test ends it, so such a cert-publish never exits and
// the wait for its exit fails by name. The pause the loop is in is the mid-wait fact: nothing
// reads it after the exit, since a correct trap may end and reap that sleep before it exits, and
// a check that the sleep still runs would then fail a right program.
func TestDispatchCertPublishExitsOnSIGTERM(t *testing.T) {
	t.Parallel()
	store := newFrontDoorSecretStore(t)
	run := startCertPublish(t, newFrontDoorCertPaths(t, store.url), false, true)
	// The pause begins after the pass, so a SIGTERM sent once it is recorded comes while the loop
	// sleeps, or while it starts the sleep it waits on.
	testwait.Until(t, "the publishing loop's first pass, and the 60 s pause after it", func() ([]int, bool) {
		stdout, _ := run.output(t)
		pauses := run.pauses(t)
		return pauses, len(pauses) > 0 && strings.Contains(stdout, "waiting for tailscaled to cache a certificate")
	})
	require.NoError(t, run.cmd.Process.Signal(syscall.SIGTERM))
	testwait.Receive(t, "cert-publish to exit on the SIGTERM sent while its publishing loop slept", run.exited)
	_, stderr := run.output(t)
	require.NoError(t, run.err, "cert-publish was killed by SIGTERM rather than exiting on it:\n%s", stderr)
}

// frontDoorLedger is Secret <hostname>-tailnet-tls's claim annotation, its node registry and its
// resourceVersion, behind a server that applies a merge patch only when its resourceVersion is the
// current one, as the API server does, and changes only the annotations the patch names. It
// answers a GET only as the metadata-only PartialObjectMetadata the gate asks for
// (partialMetadataAccept), and fails the test on a GET that does not ask for it, which would read
// the Secret's private key.
//
// The server's handler and the test both read and change what it holds, and only under mu: the
// test through state and change. The gate reaches the handler from a child process, so nothing
// else orders the handler's goroutine before or after the test's own reads and writes.
type frontDoorLedger struct {
	url string
	mu  sync.Mutex
	s   ledgerState
}

// ledgerState is what a frontDoorLedger holds and counts.
type ledgerState struct {
	rv                  int
	claims, nodes       string
	requests, writes    int
	claimWrites         int
	conflicts           int
	conflictOnce        bool // moves the resourceVersion between the next read and its write
	annotationsReceived []map[string]string
	extra               map[string]string // further annotations the GET answers, never written
}

// state is what the ledger holds, read under its lock: a copy, which no later request changes.
func (l *frontDoorLedger) state() ledgerState {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.s
	s.annotationsReceived = slices.Clone(l.s.annotationsReceived)
	s.extra = maps.Clone(l.s.extra)
	return s
}

// change has edit change what the ledger holds, under its lock.
func (l *frontDoorLedger) change(edit func(s *ledgerState)) {
	l.mu.Lock()
	defer l.mu.Unlock()
	edit(&l.s)
}

func newFrontDoorLedger(t *testing.T, claims string) *frontDoorLedger {
	t.Helper()
	l := &frontDoorLedger{s: ledgerState{rv: 7, claims: claims}}
	fields := func() map[string]*string {
		return map[string]*string{dispatchCertificateClaimsAnnotation: &l.s.claims, dispatchFrontDoorNodesAnnotation: &l.s.nodes}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+frontDoorTestToken {
			http.Error(w, "unauthenticated", http.StatusUnauthorized)
			return
		}
		l.mu.Lock()
		defer l.mu.Unlock()
		l.s.requests++
		switch r.Method {
		case http.MethodGet:
			if got := r.Header.Get("Accept"); got != partialMetadataAccept {
				t.Errorf("the gate's GET sent Accept %q, want %q: it must read the Secret's metadata alone", got, partialMetadataAccept)
				http.Error(w, "want PartialObjectMetadata", http.StatusNotAcceptable)
				return
			}
			annotations := map[string]string{}
			for key, value := range l.s.extra {
				annotations[key] = value
			}
			for key, field := range fields() {
				if *field != "" {
					annotations[key] = *field
				}
			}
			// A PartialObjectMetadata, its fields in the API server's order, indented as it
			// answers curl, with no data and with the managed fields naming the annotation keys,
			// which the gate must not take for the annotations themselves.
			body, _ := json.MarshalIndent(struct {
				Kind       string `json:"kind"`
				APIVersion string `json:"apiVersion"`
				Metadata   any    `json:"metadata"`
			}{"PartialObjectMetadata", "meta.k8s.io/v1", struct {
				Name              string            `json:"name"`
				Namespace         string            `json:"namespace"`
				UID               string            `json:"uid"`
				ResourceVersion   string            `json:"resourceVersion"`
				CreationTimestamp string            `json:"creationTimestamp"`
				Annotations       map[string]string `json:"annotations,omitempty"`
				ManagedFields     []any             `json:"managedFields"`
			}{
				"example-dispatch-tailnet-tls", "dispatch", "00000000-0000-0000-0000-000000000000", strconv.Itoa(l.s.rv), "2026-01-01T00:00:00Z", annotations,
				[]any{map[string]any{"fieldsV1": map[string]any{"f:metadata": map[string]any{"f:annotations": map[string]any{
					"f:" + dispatchCertificateClaimsAnnotation: map[string]any{}, "f:" + dispatchFrontDoorNodesAnnotation: map[string]any{},
				}}}}},
			}}, "", "  ")
			if l.s.conflictOnce {
				l.s.conflictOnce = false
				l.s.rv++
			}
			_, _ = w.Write(body)
		case http.MethodPatch:
			if r.Header.Get("Content-Type") != "application/merge-patch+json" {
				http.Error(w, "want a merge patch", http.StatusBadRequest)
				return
			}
			body, _ := io.ReadAll(r.Body)
			var patch struct {
				Metadata struct {
					ResourceVersion string            `json:"resourceVersion"`
					Annotations     map[string]string `json:"annotations"`
				} `json:"metadata"`
			}
			if err := json.Unmarshal(body, &patch); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if patch.Metadata.ResourceVersion != strconv.Itoa(l.s.rv) {
				l.s.conflicts++
				http.Error(w, `{"reason":"Conflict"}`, http.StatusConflict)
				return
			}
			l.s.writes++
			l.s.annotationsReceived = append(l.s.annotationsReceived, patch.Metadata.Annotations)
			for key, field := range fields() {
				value, ok := patch.Metadata.Annotations[key]
				if !ok {
					continue
				}
				if key == dispatchCertificateClaimsAnnotation && value != l.s.claims {
					l.s.claimWrites++
				}
				*field = value
			}
			l.s.rv++
			_, _ = w.Write([]byte("{}"))
		default:
			http.Error(w, "unexpected "+r.Method, http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	l.url = server.URL + "/api/v1/namespaces/dispatch/secrets/example-dispatch-tailnet-tls"
	return l
}

// partialMetadataAccept is the Accept header that has the API server answer a GET with the
// object's PartialObjectMetadata, its metadata alone.
const partialMetadataAccept = "application/json;as=PartialObjectMetadata;g=meta.k8s.io;v=v1"

// gatePod is one front-door pod's view for the claim gate: its paths, rooted in the test's own
// directories, and the files the tests read and write, taken from them.
type gatePod struct {
	name, flag, nodeIDFile string
	paths                  dispatchCertPaths
}

func newGatePod(t *testing.T, name string) *gatePod {
	t.Helper()
	requireFrontDoorTools(t)
	paths := newFrontDoorCertPaths(t, "")
	p := &gatePod{name: name, paths: paths, flag: paths.service.advertiseFlag(), nodeIDFile: paths.service.nodeID()}
	require.NoError(t, os.WriteFile(p.nodeIDFile, []byte(gateNodeID(name)+"\n"), 0o644))
	return p
}

// gateNodeID is the node id a test pod's own tailscaled reports.
func gateNodeID(pod string) string { return "n" + strings.TrimPrefix(pod, frontDoorTestPod) + "CNTRL" }

// gate renders dispatchCertPublishScript for p against l with the claim gate's loop and the
// publishing loop (dispatchCertPublishLoop) replaced by one pass of the gate, runs it, and returns
// whether the pass let the pod advertise, and what it printed. The substitution must bite, or the
// test would hang on the loop, so the tail is asserted first.
func (p *gatePod) gate(t *testing.T, l *frontDoorLedger) (bool, string) {
	t.Helper()
	paths := p.paths
	paths.secretURL = l.url
	script := dispatchCertPublishScript(paths, frontDoorTestFQDN)
	require.True(t, strings.HasSuffix(script, dispatchCertPublishLoop), "cert-publish ends with the loops this test replaces:\n%s", script)
	stdout, stderr, err := runFrontDoorScript(t, strings.TrimSuffix(script, dispatchCertPublishLoop)+"gate\n", "HOSTNAME="+p.name)
	_, flagErr := os.Stat(p.flag)
	require.Equal(t, err == nil, flagErr == nil, "the gate exited %v but the flag's presence is %v:\n%s%s", err, flagErr == nil, stdout, stderr)
	return err == nil, stdout + stderr
}

// registeredIn reports whether nodes, a ledger's registry, names p's own current node, and only
// once.
func registeredIn(nodes string, p *gatePod) bool {
	n := 0
	for _, e := range strings.Fields(nodes) {
		parts := strings.Split(e, "/")
		if len(parts) == 3 && parts[1] == p.name && parts[2] == gateNodeID(p.name) {
			n++
		}
	}
	return n == 1
}

func gateClaimsAt(ages ...time.Duration) string {
	var out []string
	for i, age := range ages {
		out = append(out, fmt.Sprintf("%d/%sother%d", time.Now().Add(-age).Unix(), frontDoorTestPod, i))
	}
	return strings.Join(out, " ")
}

// With nothing cached or published, a pod advertises only by taking a claim, and takes it in the
// same write that records its node; with every claim of the week taken it does not advertise and
// writes nothing (the negative control). A restarted container of the pod holding a claim
// advertises again without another.
func TestDispatchCertificateBudgetClaims(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Equal(t, 1, s.writes, out)
	require.Equal(t, 1, s.claimWrites, out)
	require.Contains(t, s.claims, "/"+p.name)
	require.Len(t, strings.Fields(s.claims), dispatchCertificateClaimsPerWeek)
	require.True(t, registeredIn(s.nodes, p), s.nodes)

	q := newGatePod(t, frontDoorTestPod+"b")
	ok, out = q.gate(t, l)
	require.False(t, ok, out)
	s = l.state()
	require.Equal(t, 1, s.writes, "a pod past the budget writes nothing")
	require.Contains(t, out, "no claim left")
	require.False(t, registeredIn(s.nodes, q))

	require.NoError(t, os.Remove(p.flag))
	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	s = l.state()
	require.Equal(t, 1, s.claimWrites, out)
	require.Contains(t, out, "this pod holds claim")
	require.True(t, registeredIn(s.nodes, p))
}

// A claim older than the claim window no longer counts, and is dropped when the ledger is next
// written. The negative control is TestDispatchCertificateBudgetClaims's full week.
func TestDispatchCertificateBudgetForgetsOldClaims(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour, 8*24*time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Len(t, strings.Fields(s.claims), dispatchCertificateClaimsPerWeek, s.claims)
	require.NotContains(t, s.claims, "other2")
}

// The registry is not the claims: another pod's write keeps every entry younger than the keep
// window, so a pod gated before its claim lapsed stays named, and the writer's own entry for an
// older node id stays too. The negative control: an entry older than the keep window is dropped.
func TestDispatchCertificateBudgetRegistryOutlivesTheClaims(t *testing.T) {
	t.Parallel()
	old := time.Now().Add(-8 * 24 * time.Hour).Unix()
	ancient := time.Now().Add(-31 * 24 * time.Hour).Unix()
	l := newFrontDoorLedger(t, fmt.Sprintf("%d/%sb", old, frontDoorTestPod))
	l.change(func(s *ledgerState) {
		s.nodes = fmt.Sprintf("%d/%sb/nbCNTRL %d/%sgone/ngoneCNTRL %d/%sa/nSTALE", old, frontDoorTestPod, ancient, frontDoorTestPod, old, frontDoorTestPod)
	})
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Contains(t, s.nodes, "/"+frontDoorTestPod+"b/nbCNTRL")
	require.NotContains(t, s.nodes, "ngoneCNTRL")
	require.Contains(t, s.nodes, "/"+frontDoorTestPod+"a/nSTALE")
	require.True(t, registeredIn(s.nodes, p), s.nodes)
}

// Two pods cannot take one claim: a write against a resourceVersion another write has moved is
// refused, the pod does not advertise, and its next pass reads the ledger again.
func TestDispatchCertificateBudgetClaimNeedsTheCurrentLedger(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour))
	l.change(func(s *ledgerState) { s.conflictOnce = true })
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.False(t, ok, out)
	s := l.state()
	require.Zero(t, s.writes)
	require.Equal(t, 1, s.conflicts)
	require.Contains(t, out, "the write was refused")
	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	require.Equal(t, 1, l.state().writes)
}

// A pod whose cache holds the certificate with more than 31 days left advertises with no claim: it
// records its node and orders nothing until the certificate falls due. One with less left must
// claim, which, with every claim taken, it cannot: the negative control.
func TestDispatchCertificateBudgetCachedCertificateSpendsNothing(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour, 3*time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	writeFrontDoorCert(t, p.paths.cache(), frontDoorTestFQDN, frontDoorTestFQDN, time.Now().Add(60*24*time.Hour))
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Zero(t, s.claimWrites)
	require.True(t, registeredIn(s.nodes, p), s.nodes)
	require.Contains(t, out, "the cache holds the certificate")

	q := newGatePod(t, frontDoorTestPod+"b")
	writeFrontDoorCert(t, q.paths.cache(), frontDoorTestFQDN, frontDoorTestFQDN, time.Now().Add(20*24*time.Hour))
	ok, out = q.gate(t, l)
	require.False(t, ok, "a certificate due for renewal buys no advertisement without a claim:\n%s", out)
	require.False(t, registeredIn(l.state().nodes, q))
}

// A pod whose cache is empty but whose mounted Secret holds the certificate (a pod started before
// a publisher wrote it) copies it into the cache, owner-only for the key, and advertises with no
// claim. The negative controls: a published certificate for another name, and one for this name
// with 31 days or less left, are not copied and buy nothing, with every claim taken.
func TestDispatchCertificateBudgetCopiesThePublishedCertificate(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour, 3*time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	writeFrontDoorCert(t, p.paths.secret, "tls", frontDoorTestFQDN, time.Now().Add(60*24*time.Hour))
	require.NoError(t, os.WriteFile(filepath.Join(p.paths.secret, "acme-account.key.pem"), []byte("account key"), 0o644))
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Zero(t, s.claimWrites)
	require.True(t, registeredIn(s.nodes, p), s.nodes)
	for file, mode := range map[string]os.FileMode{frontDoorTestFQDN + ".crt": 0o644, frontDoorTestFQDN + ".key": 0o600, "acme-account.key.pem": 0o600} {
		info, err := os.Stat(filepath.Join(p.paths.cache(), file))
		require.NoError(t, err, "%s is copied into the cache", file)
		require.Equal(t, mode, info.Mode().Perm(), file)
	}

	for name, c := range map[string]struct {
		fqdn string
		life time.Duration
	}{
		"another name":       {"old-name.example-tailnet.ts.net", 60 * 24 * time.Hour},
		"this name, 20 days": {frontDoorTestFQDN, 20 * 24 * time.Hour},
		"this name, 31 days": {frontDoorTestFQDN, 31*24*time.Hour - time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			q := newGatePod(t, frontDoorTestPod+"b")
			writeFrontDoorCert(t, q.paths.secret, "tls", c.fqdn, time.Now().Add(c.life))
			ok, out := q.gate(t, l)
			require.False(t, ok, "a published certificate for %s let the pod advertise:\n%s", name, out)
			_, err := os.Stat(filepath.Join(q.paths.cache(), frontDoorTestFQDN+".crt"))
			require.ErrorIs(t, err, os.ErrNotExist, "a published certificate for %s was copied into the cache", name)
		})
	}
}

// The gate asks nothing and sets no flag before the advertiser has read this pod's own node id: a
// pod the registry cannot name never advertises. The negative control: with the id, it does.
func TestDispatchCertificateBudgetNeedsThePodsOwnNodeID(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	require.NoError(t, os.Remove(p.nodeIDFile))
	ok, out := p.gate(t, l)
	require.False(t, ok, out)
	require.Zero(t, l.state().requests)
	require.Contains(t, out, "node id is not read yet")
	require.NoError(t, os.WriteFile(p.nodeIDFile, []byte(gateNodeID(p.name)+"\n"), 0o644))
	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.True(t, registeredIn(s.nodes, p), s.nodes)
}

// The gate keeps the registry naming this pod's current node: a pass with the flag set and its
// entry in place writes nothing (the negative control), one whose entry is gone writes it again,
// and one whose node id file names a new node records the new id and puts it first in the flag,
// all without a claim, keeping the pod's entry for its old node id.
func TestDispatchCertificateBudgetReRegisters(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.True(t, registeredIn(s.nodes, p), s.nodes)
	writes, claims := s.writes, s.claimWrites

	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	require.Equal(t, writes, l.state().writes, "a pass with the entry in place writes nothing")

	l.change(func(s *ledgerState) { s.nodes = "" })
	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	s = l.state()
	require.True(t, registeredIn(s.nodes, p), s.nodes)
	require.Equal(t, claims, s.claimWrites)
	require.Contains(t, out, "recording it again")

	require.NoError(t, os.WriteFile(p.nodeIDFile, []byte("nNewNodeCNTRL\n"), 0o644))
	ok, out = p.gate(t, l)
	require.True(t, ok, out)
	flag, err := os.ReadFile(p.flag)
	require.NoError(t, err)
	s = l.state()
	require.Contains(t, s.nodes, "/"+p.name+"/nNewNodeCNTRL")
	require.Contains(t, s.nodes, "/"+p.name+"/"+gateNodeID(p.name))
	require.True(t, strings.HasPrefix(string(flag), "nNewNodeCNTRL "), "the flag names the new node first: %q", flag)
	require.Equal(t, claims, s.claimWrites)
}

// A node id that is not alphanumeric, as no StableNodeID is, is never written into the gate's
// merge patch: the pass asks nothing, writes nothing and sets no flag. The negative control is
// every other gate test, whose ids are alphanumeric.
func TestDispatchCertificateBudgetRefusesAnInjectedNodeID(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour))
	p := newGatePod(t, frontDoorTestPod+"a")
	injected := `x","x":"y"}},"data":{"tls.key":"QUFBQQ=="},"z":{"a":{"b":"`
	require.NoError(t, os.WriteFile(p.nodeIDFile, []byte(injected+"\n"), 0o644))
	ok, out := p.gate(t, l)
	require.False(t, ok, out)
	s := l.state()
	require.Zero(t, s.requests)
	require.Zero(t, s.writes)
	require.Contains(t, out, "not alphanumeric")
}

// The gate writes the two annotations it keeps and no other, under Dispatch's own keys.
func TestDispatchCertificateBudgetWritesOnlyItsTwoAnnotations(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, "")
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	received := l.state().annotationsReceived
	require.Len(t, received, 1)
	var keys []string
	for key := range received[0] {
		keys = append(keys, key)
	}
	require.ElementsMatch(t, []string{"legion.dev/certificate-claims", "legion.dev/front-door-nodes"}, keys)
}

// An epoch the gate did not write itself, with a leading zero or more digits than the shell's
// integers hold, is skipped as malformed, like a non-numeric one, in both annotations: the pass
// still decides, here taking the third claim beside the two live ones. Shell arithmetic reads a
// leading zero as octal and fails on 8 or 9, and dash fails on an overflow; either error ends the
// gate's background subshell, and with it the container, whose every restart would read the same
// ledger and end again, so no pod reading that ledger would ever advertise again. The negative
// control is TestDispatchCertificateBudgetClaims, whose epochs are well formed.
func TestDispatchCertificateBudgetSkipsAMalformedEpoch(t *testing.T) {
	t.Parallel()
	malformed := fmt.Sprintf("08/%sother8 0177/%sother9 99999999999999999999999/%sother10", frontDoorTestPod, frontDoorTestPod, frontDoorTestPod)
	l := newFrontDoorLedger(t, malformed+" "+gateClaimsAt(time.Hour, 2*time.Hour))
	l.change(func(s *ledgerState) { s.nodes = fmt.Sprintf("09/%sgone/ngoneCNTRL", frontDoorTestPod) })
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	require.NotContains(t, out, "Illegal number")
	require.NotContains(t, out, "arithmetic")
	s := l.state()
	require.Equal(t, 1, s.claimWrites, out)
	require.Contains(t, s.claims, "/"+p.name)
	require.True(t, registeredIn(s.nodes, p), s.nodes)
}

// The gate reads its ledger by the annotation's exact key: a key that differs only where the
// real key has a dot (here sorting after it, where a regex dot would take it in its place) is
// not the ledger, so a week whose three claims are taken stays taken. The negative control is
// TestDispatchCertificateBudgetClaims's open week.
func TestDispatchCertificateBudgetReadsOnlyItsOwnAnnotation(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour, 2*time.Hour, 3*time.Hour))
	l.change(func(s *ledgerState) {
		s.extra = map[string]string{strings.Replace(dispatchCertificateClaimsAnnotation, ".", "x", 1): gateClaimsAt(100 * 24 * time.Hour)}
	})
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.False(t, ok, out)
	require.Contains(t, out, "no claim left")
	require.Zero(t, l.state().claimWrites, out)
}

// A ledger value a hand edit left holding a quote, which the gate's read cuts short at the
// escaping backslash, costs only that entry: the gate still decides, and its write is valid JSON
// the API server takes, rather than a 400 on every pass. The negative control is
// TestDispatchCertificateBudgetClaims, whose entries are all well formed.
func TestDispatchCertificateBudgetDropsAnEntryItCannotWrite(t *testing.T) {
	t.Parallel()
	l := newFrontDoorLedger(t, gateClaimsAt(time.Hour)+` `+fmt.Sprintf(`%d/%s"quoted`, time.Now().Unix(), frontDoorTestPod))
	p := newGatePod(t, frontDoorTestPod+"a")
	ok, out := p.gate(t, l)
	require.True(t, ok, out)
	s := l.state()
	require.Equal(t, 1, s.claimWrites, out)
	require.Contains(t, s.claims, "/"+p.name)
	require.NotContains(t, s.claims, `quoted`)
	require.Len(t, strings.Fields(s.claims), 2, s.claims)
}
