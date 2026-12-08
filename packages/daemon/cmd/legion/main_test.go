package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/envoy/testparallel"

	"github.com/sjawhar/legion/daemon/internal/api"
	configpkg "github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/execfile"
	"github.com/sjawhar/legion/daemon/internal/fixtureenv"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/redact"
	"github.com/sjawhar/legion/daemon/internal/registry"
	"github.com/sjawhar/legion/daemon/internal/testnkeys"
	"github.com/sjawhar/legion/daemon/internal/testpg"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// testMainEnv makes this package's test binary the real `legion`: with it set, TestMain is main()
// — its argv, its signal handling, its exit status — so a test can run a command as its own
// process; workspace-init's tests run several contending for one tree volume, the way two pods'
// init containers do. Only TestMain makes `legion` of a copy a test starts: in a build of these
// tests without it, such a copy runs the tests, each of which starts copies that run them again.
// Every copy is started from legionCopy, which refuses to start one in such a process
// (legionCopyRefusal), and TestACopyStartedAsLegionRunsAsLegion fails in such a build by name.
// Three tests set testMainEnv=1 in their own process:
// TestLeakCheckPrePushTellsAVisibilityRead404AsNotFound and
// TestLeakCheckPrePushPrintsNoCredentialItsRemoteCarries, through pushVisibilityReadEnv, and
// TestLeakCheckPrePushReadsAnUnservedOwnersVisibilityWithNoCredential. The `gh` wrapper they put
// first on PATH must be exactly the script `legion gh` accepts (isGhWrapper), so it cannot set the
// variable for the copy, which inherits it from the test. Each starts its copies before it sets it.
const testMainEnv = "LEGION_CMD_TEST_MAIN"

// testCurlEnv names, to this package's test binary run as `legion` (TestMain), the stand-in curl
// the leak guard's curl reads run (leakguardCurl), and the curl probe of the record of a TLS
// handshake timeout (tlsTimeoutCurl). A run that names none has leakguardtest.NoCurl, a path with
// no file, for both, and so has every guard and record of this binary's own process unless its
// test sets leakguardCurl: no guard here runs the system's /usr/bin/curl (INFRA-3904). The `legion`
// these tests build links the same path (legionBuild).
const testCurlEnv = "LEGION_CMD_TEST_CURL"

// testTLSStampsEnv and testTLSBoundEnv name, to this package's test binary run as `legion`
// (TestMain), the directory the record of a TLS handshake timeout keeps its stamps in
// (tlsTimeoutStampDir) and the bound of its probes, a Go duration (tlsTimeoutBound). A run that
// names no stamps directory has tlsTimeoutStamps, a path with no directory, and so has every
// record of this binary's own process: no record of these tests keeps a stamp of the machine's or
// probes a host a test did not name, api.github.com among them, which the guard's reads of the
// rows that stand in gh's TLS handshake timeout would otherwise probe. Only this test binary reads
// them; the legion binary has none.
const (
	testTLSStampsEnv = "LEGION_CMD_TEST_TLS_STAMPS"
	testTLSBoundEnv  = "LEGION_CMD_TEST_TLS_BOUND"
)

// tlsTimeoutStamps is where no record of these tests keeps a stamp: a path with no directory,
// which the record cannot make, so it records nothing (tlstimeout.Recorder.Record).
const tlsTimeoutStamps = "/nonexistent/legion-test-names-no-tls-timeout-stamps"

// noRoleState is the role state volume base directory (ghRoleStateBase) of every run of `legion`
// these tests make that names none: a path with no directory, which no keep writes under, so no
// run reaches the pod's real /var/run/legion/state (TestMain, legionBuild).
const noRoleState = "/nonexistent/legion-test-names-no-role-state"

// testRoleStateEnv names, to this package's test binary run as `legion` (TestMain), the role
// state volume base directory (ghRoleStateBase) the leak guard keeps private and internal
// visibility answers under and `legion gh` its copies of gh's help. Only this test binary reads
// the variable; the legion binary has none.
const testRoleStateEnv = "LEGION_TEST_ROLE_STATE"

// cmdTestParallelism is how many of this package's tests run at once when the command line names
// no -parallel. Every test calls t.Parallel as its first statement but those that change something
// the whole process shares, hold code to a wall-clock bound that tests beside them could use up,
// or rewrite a fixture parallel tests read (each says which in a `Not parallel:` comment on its
// first line); those run first, one at a time. TestEveryTestCallsParallelOrSaysWhyNot fails a test
// that does neither. The tests wait far more than they compute — on the git, jj and gh they
// start, on this binary run again as `legion`, and on the wall-clock bounds some of them prove —
// so one at a time the package kept about half of one of CI's four CPUs busy, and go test's
// default of GOMAXPROCS would leave most of that idle. A -parallel on the command line still wins
// only because TestMain sets this default before testwait.BinaryDeadline parses the command line
// (flag.Parse): the set must stay above that call, or this default would replace a -parallel the
// command line names.
const cmdTestParallelism = 8

// testJJWordBoundEnv names, to this package's test binary run as `legion` (TestMain), the bound
// in bytes of the jj step's words of ids (jjWordBound), so that a test of `legion jj` in a process
// of its own reaches that bound with a few commits.
const testJJWordBoundEnv = "LEGION_TEST_JJ_WORD_BOUND"

// testJJArgMaxEnv names, to this package's test binary run as `legion` (TestMain), the bound in
// bytes that the jj step keeps the push's command and each of its metaedits under (jjArgMax), so
// that a test of `legion jj` in a process of its own reaches that bound with a few commits.
const testJJArgMaxEnv = "LEGION_TEST_JJ_ARG_MAX"

func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "--test-gh-relay-standin" {
		os.Exit(ghRelayStandIn(os.Args[2:]))
	}
	if len(os.Args) > 1 && os.Args[1] == "--test-gh-relay-curl" {
		os.Exit(ghRelayCurlStandIn(os.Args[2:]))
	}
	// An operator's NATS nkey seed, either seed's _FILE pointer, or the daemon's service token's
	// file (NATS_DAEMON_SERVICE_TOKEN_FILE) reaches no test here and no run of this binary as
	// `legion`: a test that means to hand one over sets it itself. They are cleared before anything
	// else, so the snapshot below records NATS_NKEY_SEED_FILE as absent (environment_test.go).
	for _, name := range []string{"NATS_NKEY_SEED", "NATS_NKEY_SEED_FILE", "NATS_DAEMON_NKEY_SEED", "NATS_DAEMON_NKEY_SEED_FILE", "NATS_DAEMON_SERVICE_TOKEN_FILE"} {
		os.Unsetenv(name)
	}
	// No guard of this binary reads through the system's curl (leakguardtest.NoCurl); a run as
	// `legion` whose test names a stand-in takes it below.
	leakguardCurl = leakguardtest.NoCurl
	// No record of a TLS handshake timeout runs the system's curl or keeps a stamp either
	// (testTLSStampsEnv); a run as `legion` whose test names them takes them below.
	tlsTimeoutCurl, tlsTimeoutStampDir = leakguardtest.NoCurl, tlsTimeoutStamps
	if os.Getenv(testMainEnv) == "1" {
		// A test's stand-in shared check is no copy of the pinned one, so the test names the
		// public_leak_check.py its stand-in carries as the one the read rule was proven against
		// (ghCheckAt). Only this test binary reads the variable; the legion binary has none.
		if proven := os.Getenv(testProvenCheckEnv); proven != "" {
			ghProvenCheckSHA256 = proven
		}
		// A test's stand-in curl for the guard's curl reads and for the curl probe of the record of
		// a TLS handshake timeout, which reach no network. Only this test binary reads the
		// variable; the legion binary has none, and its guards and records run the system's own
		// curl.
		if curl := os.Getenv(testCurlEnv); curl != "" {
			leakguardCurl, tlsTimeoutCurl = curl, curl
		}
		// A test's stamps directory and bound for the record of a TLS handshake timeout. Only
		// this test binary reads the variables; the legion binary has none.
		if stamps := os.Getenv(testTLSStampsEnv); stamps != "" {
			tlsTimeoutStampDir = stamps
		}
		if value := os.Getenv(testTLSBoundEnv); value != "" {
			bound, err := time.ParseDuration(value)
			if err != nil || bound <= 0 {
				fmt.Fprintf(os.Stderr, "TestMain: %s is %q, which is no duration\n", testTLSBoundEnv, value)
				os.Exit(2)
			}
			tlsTimeoutBound = bound
		}
		// A test's role state directory, where the guard keeps private and internal visibility
		// answers and `legion gh` its copies of gh's help. Only this test binary reads the
		// variable; the legion binary has none. Where unset, it is noRoleState, so no child
		// process reaches the pod's real /var/run/legion/state.
		if roleState := os.Getenv(testRoleStateEnv); roleState != "" {
			ghRoleStateBase = roleState
		} else {
			ghRoleStateBase = noRoleState
		}
		// A test's bounds of the jj step, of its words of ids and of the push's command, low
		// enough that a push of a few commits reaches them. Only this test binary reads the
		// variables; the legion binary has no such hook, and its bounds stay 100,000 and
		// 2,097,152 bytes.
		for name, bound := range map[string]*int{testJJWordBoundEnv: &jjWordBound, testJJArgMaxEnv: &jjArgMax} {
			if value := os.Getenv(name); value != "" {
				n, err := strconv.Atoi(value)
				if err != nil || n <= 0 {
					fmt.Fprintf(os.Stderr, "TestMain: %s is %q, which is no number of bytes\n", name, value)
					os.Exit(2)
				}
				*bound = n
			}
		}
		// The bounds legion sets on a program it starts, at what is left of the deadline of the
		// test binary that started this run (boundByTheDeadline). Only this test binary reads the
		// variable; the legion binary has none.
		if err := boundByTheEnvironment(); err != nil {
			fmt.Fprintln(os.Stderr, "TestMain:", err)
			os.Exit(2)
		}
		// The environment these tests hand gh beside ghChildEnviron's allowlist
		// (testGhChildEnviron); the legion binary has no such hook.
		ghChildTestEnviron = testGhChildEnviron(os.Environ())
		// How often a test's `legion gh` call writes its line while it runs, short enough that a
		// test sees one mid-call. Only this test binary reads the variable; the legion binary's
		// is ghCallReportEvery's own.
		if every := os.Getenv(testGhCallReportEveryEnv); every != "" {
			d, err := time.ParseDuration(every)
			if err != nil || d <= 0 {
				fmt.Fprintf(os.Stderr, "TestMain: %s is %q, which is no duration\n", testGhCallReportEveryEnv, every)
				os.Exit(2)
			}
			ghCallReportEvery = d
		}
		// The one shim a test's `legion gh` writes its line on: the stand-in whose pid the test
		// names (ghShimScript), and never a shim above the test itself, such as a role's in the
		// pod a test runs in. The legion binary's is ghRoleShim.
		ghIsShim = func(env map[string]string, pid int) bool { return env[testGhShimPIDEnv] == strconv.Itoa(pid) }
		main()
	}
	// A test server's Close leaves alone the connections of every request this process sends on
	// http.DefaultTransport (sharedTransport). A run as `legion`, above, keeps the default as it is.
	http.DefaultTransport = sharedTransport{http.DefaultTransport}
	// The package's default -parallel (cmdTestParallelism), set before testwait.BinaryDeadline
	// below parses the command line, so a -parallel there still replaces it.
	if err := flag.Set("test.parallel", strconv.Itoa(cmdTestParallelism)); err != nil {
		fmt.Fprintf(os.Stderr, "TestMain: set this package's default -parallel: %v\n", err)
		os.Exit(1)
	}
	// environment_test.go reads these variables again once every serial test has run, so the
	// snapshot is taken here, ahead of MustGuard, the first thing after the clearing above that
	// changes this binary's own environment.
	snapshotStartupEnvironment()
	// The tests run real git and jj, in-process and as children (fixtureenv.MustGuard).
	// LEGION_GH_PATH is kept: it names the real gh a capture test runs, a binary and no credential.
	fixtureenv.MustGuard("LEGION_GH_PATH")
	// The bounds legion sets on a program it starts, at what is left of this binary's deadline
	// (testwait.BinaryDeadline), here and in every run of it as `legion`, and in the `legion` it
	// builds (boundByTheDeadline). After MustGuard, which takes LEGION_* variables out of the
	// environment.
	if deadline, ok := testwait.BinaryDeadline(); ok {
		if err := boundByTheDeadline(deadline); err != nil {
			fmt.Fprintln(os.Stderr, "TestMain:", err)
			os.Exit(1)
		}
	}
	// testpg.Main lets TestPauseCommands clone a migrated database of its own, and drops what it
	// cloned once the run ends; a run that clones nothing, as every other test here, costs nothing,
	// and with no LEGION_TEST_PG_DSN the cloning test is skipped (testpg.Clone).
	os.Exit(testpg.Main("legion_cmd_test", func() int { return runWithoutTheOperatorsJJConfig(m) }))
}

// legionCopy is the path of this test binary, which a test runs as `legion` with testMainEnv=1 in
// the copy's environment. It fails t where legionCopyRefusal refuses.
func legionCopy(t testing.TB) string {
	t.Helper()
	if err := legionCopyRefusal(); err != nil {
		t.Fatal(err)
	}
	return os.Args[0]
}

// legionCopyRefusal is why this process may start no copy of this test binary, nil when it may. A
// process that has testMainEnv=1 was started as `legion`, and TestMain runs such a process as
// `legion`, so one that runs the tests runs in a build without TestMain, and a copy started there
// would run the tests again. The one other way a test process holds it is a test that set it and
// then started a copy, which the message names too.
func legionCopyRefusal() error {
	if os.Getenv(testMainEnv) == "1" {
		return fmt.Errorf("this process has %s=1: a test started it as legion, but it runs the tests, so this build of the tests has no TestMain that runs legion and a copy started here would run the tests again; or a test set %s=1 in its own process and then started a copy, which it must start before", testMainEnv, testMainEnv)
	}
	return nil
}

// A copy started with testMainEnv=1 runs as legion: on -h it prints legion's help. In a build
// without TestMain, the testing package reads -h before any test runs, prints its own flag usage
// and exits, so this test fails there by name and its copy starts no copy of its own.
func TestACopyStartedAsLegionRunsAsLegion(t *testing.T) {
	t.Parallel()
	cmd := exec.Command(legionCopy(t), "-h")
	cmd.Env = append(os.Environ(), testMainEnv+"=1")
	out, err := cmd.CombinedOutput()
	if want := newRoot(io.Discard, io.Discard, processWorkspace()).Short + "\n"; err != nil || !strings.HasPrefix(string(out), want) {
		t.Fatalf("a copy started as legion with -h: %v, want exit 0 and legion's help, which starts %q\n%s", err, want, out)
	}
}

// legionCopyRefusal, which legionCopy asks before any copy starts, refuses a process that has
// testMainEnv=1 and no other. While TestMain is in the build no copy reaches it, so this test is
// what holds the refusal.
func TestAProcessStartedAsLegionStartsNoCopy(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (fixtureenv.Unset, t.Setenv).
	fixtureenv.Unset(t, testMainEnv)
	if err := legionCopyRefusal(); err != nil {
		t.Fatalf("with %s unset: %v, want no refusal", testMainEnv, err)
	}
	t.Setenv(testMainEnv, "1")
	if err := legionCopyRefusal(); err == nil || !strings.Contains(err.Error(), testMainEnv+"=1") {
		t.Fatalf("with %s=1: %v, want a refusal that names it", testMainEnv, err)
	}
}

// Every test of this package calls t.Parallel() as its first statement or says why not
// (cmdTestParallelism, testparallel.Require).
func TestEveryTestCallsParallelOrSaysWhyNot(t *testing.T) {
	t.Parallel()
	testparallel.Require(t, ".")
}

// A request on http.DefaultTransport keeps its connection when another server of this process
// closes. These tests run legion's commands in this process, in parallel beside many test servers,
// and some commands send on http.DefaultTransport: Dispatch clients made with no base transport
// (dispatch.BearerTransport), githubrest's process-wide client and the broker trade of `legion
// controller start` (cipherclient.HTTPClient). httptest.Server.Close also closes the idle
// connections of http.DefaultTransport (net/http/httptest's Server.Close), and a request that is
// about to reuse one of them then fails with "http: CloseIdleConnections called". That instant is
// too short for a test to meet at will, so this test holds what the failure needs: after another
// server's Close, the next request goes out on the connection the first one left open, not on a
// new one. Each answer is a 204, which has no body, so the connection is idle again before the
// request returns. TestMain's sharedTransport is what keeps the connection open.
func TestAnotherServersCloseLeavesTheDefaultTransportsConnectionOpen(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var from []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		from = append(from, r.RemoteAddr)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	get := func() {
		t.Helper()
		response, err := http.DefaultClient.Get(server.URL)
		if err != nil {
			t.Fatalf("GET %s: %v", server.URL, err)
		}
		_ = response.Body.Close()
	}

	get()
	// Another test's server, as that test ends.
	httptest.NewServer(http.NotFoundHandler()).Close()
	get()

	mu.Lock()
	defer mu.Unlock()
	if len(from) != 2 || from[0] != from[1] {
		t.Fatalf("the two requests came from %v, want both from one connection: another server's Close closed the connection", from)
	}
}

// sharedTransport is http.DefaultTransport in this package's tests (TestMain): the default
// transport under a type whose one method is RoundTrip. httptest.Server.Close closes the idle
// connections of http.DefaultTransport only when it has a CloseIdleConnections method
// (net/http/httptest's Server.Close), so no test server's Close reaches a request on the default
// transport (TestAnotherServersCloseLeavesTheDefaultTransportsConnectionOpen). It is no
// *http.Transport: code that reads http.DefaultTransport as one after TestMain sets it panics.
// internal/workspace's bucketClient and k8s.io/apimachinery's util/net read it so in a package
// variable's initializer, which Go runs before TestMain. cloud.google.com/go/auth reads it so
// when it loads a GDCH or an X.509 workload credential, which no test here does.
type sharedTransport struct{ http.RoundTripper }

// runWithoutTheOperatorsJJConfig runs the package's tests with a jj configuration directory of
// their own, and a directory for the one `legion` the command-line tests build (legionBuild), and
// removes both afterwards. The removal is deferred, so it also runs when the setup below panics.
// A run killed by a signal still keeps the directories, which nothing here can help.
func runWithoutTheOperatorsJJConfig(m *testing.M) int {
	// Every test below starts isolated from the operator's own jj configuration — in particular
	// fsmonitor.backend = "watchman" on this devbox: JJ_CONFIG names a file that does not exist,
	// so jj falls back to its built-in defaults instead of reading ~/.jjconfig.toml, and no
	// test-created repository ever registers a root with the operator's long-running watchman.
	// watchman drops a root once its directory is deleted, so without this, the roots that pile
	// up are the ones from a run this devbox's load killed before t.TempDir's cleanup ran. A test
	// that sets its own JJ_CONFIG afterward (issueVolume's isolated one) still wins: os.Environ() is
	// read fresh by every exec.Command.
	configDir, err := os.MkdirTemp("", "legion-test-jj-config")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	defer os.RemoveAll(configDir)
	if err := os.Setenv("JJ_CONFIG", filepath.Join(configDir, "no-user-config.toml")); err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	buildDir, err := os.MkdirTemp("", "legion-test-build")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	defer os.RemoveAll(buildDir)
	legionBuildDir = buildDir
	roleStateDir, err := os.MkdirTemp("", "legion-test-role-state")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		return 1
	}
	defer os.RemoveAll(roleStateDir)
	ghRoleStateBase = roleStateDir
	return m.Run()
}

// legionState points the registry at a directory of this test's own, so nothing here reads or
// writes the box's real record of running legions.
func legionState(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("XDG_STATE_HOME", home)
	return registry.Path(nil, home)
}

// legionConfig writes a configuration whose Postgres is deliberately unreachable: every test
// here is about the claim on the team, which `start` settles before it opens a store.
func legionConfig(t *testing.T, project string, port int) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "legion.yaml")
	body := fmt.Sprintf("project: %s\nport: %d\npostgres_dsn: postgres://legion:legion@127.0.0.1:1/legion\nstate_dir: %s\n",
		project, port, filepath.Join(dir, "state"))
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write the config: %v", err)
	}
	return path
}

// runningLegion is a live process named `legion`, which is what the registry's pids point at and
// what registry.Alive answers true for. A copy of sleep: Alive reads argv[0], and a shell
// script's argv[0] is the shell. It sleeps without end, and the test's cleanup kills it: a probe
// that ended on its own, once a loaded machine made the test outlast its sleep, would read as a
// legion that had stopped.
func runningLegion(t *testing.T) int {
	t.Helper()
	sleep, err := exec.LookPath("sleep")
	if err != nil {
		t.Fatalf("find sleep to copy as the probe: %v", err)
	}
	body, err := os.ReadFile(sleep)
	if err != nil {
		t.Fatalf("read %s: %v", sleep, err)
	}
	path := filepath.Join(t.TempDir(), "legion")
	if err := execfile.Write(path, body, 0o700); err != nil {
		t.Fatalf("write the probe: %v", err)
	}

	probe := exec.Command(path, "infinity")
	if err := probe.Start(); err != nil {
		t.Fatalf("start the probe: %v", err)
	}
	t.Cleanup(func() {
		_ = probe.Process.Kill()
		_, _ = probe.Process.Wait()
	})
	// The exec is waited for with no span of its own, only what is left of the test binary's
	// deadline less 30 s (testwait.Bounded): a loaded machine's slow exec passes.
	if !testwait.Holds(testwait.Bounded(t, 1<<60, 30*time.Second), testwait.Poll, func() bool { return registry.Alive(probe.Process.Pid) }) {
		t.Fatalf("the probe at %s never exec'd", path)
	}
	return probe.Process.Pid
}

// claim seeds the registry the way `legion start` takes a team.
func claim(t *testing.T, legions string, e registry.Entry) {
	t.Helper()
	held, ok, err := registry.Claim(legions, e)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if !ok {
		t.Fatalf("Claim refused %s: pid %d holds the team", e.Team, held.PID)
	}
}

func reapedPID(t *testing.T) int {
	t.Helper()
	done := exec.Command("/bin/true")
	if err := done.Run(); err != nil {
		t.Fatalf("run /bin/true: %v", err)
	}
	return done.Process.Pid
}

// healthzOn serves /healthz on one address and returns the port, so a status can be told to dial
// somewhere other than 127.0.0.1 and be wrong about it. A client's headers have what is left of
// the test binary's deadline less 30 s to arrive: a status a loaded machine makes slow to write
// them is still answered.
func healthzOn(t *testing.T, host string) int {
	t.Helper()
	listener, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Skipf("this box does not serve on %s: %v", host, err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: testwait.Bounded(t, 1<<60, 30*time.Second)}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
	return listener.Addr().(*net.TCPAddr).Port
}

// The registry entry is the team's one claim, and a second start must not take it: the first
// daemon is still serving, and a start that overwrote the entry and then failed to bind would
// delete it on the way out — leaving the running daemon invisible to stop, status and legions.
func TestStartRefusesWhileTheTeamsLegionIsRunning(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState); it runs `legion start` in this process, which replaces the process's default logger.
	legions := legionState(t)
	pid := runningLegion(t)
	claim(t, legions, registry.Entry{
		Team: "LEGION", ConfigPath: "/srv/legion.yaml", PID: pid, Port: 13370,
		Bind: "127.0.0.1", StartedAt: time.Now().UTC(),
	})

	var errb bytes.Buffer
	code := start(context.Background(), legionConfig(t, "LEGION", 13370), &errb)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr = %q", code, errb.String())
	}
	if !strings.Contains(errb.String(), "already running") || !strings.Contains(errb.String(), strconv.Itoa(pid)) {
		t.Fatalf("stderr = %q, want it to name the running legion and its pid", errb.String())
	}

	entry, ok, err := registry.Find(legions, "LEGION")
	if err != nil || !ok {
		t.Fatalf("Find = %v, %v, want the running legion's entry still there", ok, err)
	}
	if entry.PID != pid {
		t.Fatalf("entry pid = %d, want the running daemon's %d", entry.PID, pid)
	}
}

// Two teams on one state directory would share the worker stream socket and the panes' secret
// files, so `legion start` refuses the second while the first is live — naming both teams and the
// directory, the three things the operator changes one of — and records nothing for it.
func TestStartRefusesTheStateDirectoryAnotherTeamIsRunningOn(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState); it runs `legion start` in this process, which replaces the process's default logger.
	legions := legionState(t)
	config := legionConfig(t, "LEGION", 13370)
	stateDir := filepath.Join(filepath.Dir(config), "state")
	claim(t, legions, registry.Entry{
		Team: "WIDGETS", ConfigPath: "/srv/widgets.yaml", PID: runningLegion(t), Port: 14370,
		Bind: "127.0.0.1", StateDir: stateDir, StartedAt: time.Now().UTC(),
	})

	var errb bytes.Buffer
	code := start(context.Background(), config, &errb)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stderr = %q", code, errb.String())
	}
	for _, name := range []string{"LEGION", "WIDGETS", stateDir} {
		if !strings.Contains(errb.String(), name) {
			t.Errorf("stderr = %q, want it to name %s", errb.String(), name)
		}
	}
	if _, ok, err := registry.Find(legions, "LEGION"); err != nil || ok {
		t.Fatalf("Find(LEGION) = %v, %v; want the refused start unrecorded", ok, err)
	}
}

// A harness hands `legion start` the socket it holds as LEGION_LISTEN_FD, and legion.yaml's bind
// and port must name that socket: the registry entry, the default daemon_url and `legion state`
// dial them. A socket they do not name, or a descriptor that is no listening socket, is refused
// naming the variable and the setting, before the team is claimed and so before the daemon opens
// its store or binds anything.
func TestStartRefusesAnInheritedSocketLegionYAMLDoesNotName(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	for _, probe := range []struct {
		name string
		// bind is legion.yaml's bind; empty leaves its 127.0.0.1 default.
		bind string
		// otherPort gives legion.yaml a port next to the held socket's.
		otherPort bool
		// notSocket hands a regular file in place of the held socket.
		notSocket bool
		want      func(held, configured int) []string
	}{
		{
			name: "another port", otherPort: true,
			want: func(held, configured int) []string {
				return []string{fmt.Sprintf("port=%d does not match", configured), "LEGION_LISTEN_FD=3", "127.0.0.1:" + strconv.Itoa(held)}
			},
		},
		{
			name: "another bind", bind: "0.0.0.0",
			want: func(held, _ int) []string {
				return []string{"bind=0.0.0.0 does not match", "LEGION_LISTEN_FD=3", "127.0.0.1:" + strconv.Itoa(held)}
			},
		},
		{
			name: "no socket", notSocket: true,
			want: func(int, int) []string { return []string{"LEGION_LISTEN_FD=3 is not a socket"} },
		},
	} {
		t.Run(probe.name, func(t *testing.T) {
			legions := legionState(t)
			descriptor, port := heldSocket(t)
			if probe.notSocket {
				var err error
				if descriptor, err = os.CreateTemp(t.TempDir(), "not-a-socket"); err != nil {
					t.Fatal(err)
				}
			}
			configured := port
			if probe.otherPort {
				if configured++; configured > 65535 {
					configured = port - 1
				}
			}
			config := legionConfig(t, "LEGION", configured)
			if probe.bind != "" {
				appendTo(t, config, "bind: "+probe.bind+"\n")
			}

			code, stderr := startOnDescriptor(t, config, descriptor)

			if code != 1 {
				t.Fatalf("exit code = %d, want 1; stderr = %q", code, stderr)
			}
			for _, want := range probe.want(port, configured) {
				if !strings.Contains(stderr, want) {
					t.Errorf("stderr = %q, want it to name %q", stderr, want)
				}
			}
			if _, ok, err := registry.Find(legions, "LEGION"); err != nil || ok {
				t.Fatalf("Find(LEGION) = %v, %v; want the refused start to have claimed nothing", ok, err)
			}
		})
	}
}

// heldSocket listens on a loopback port the kernel chooses and returns a descriptor of its own for
// the socket, which stays listening once the listener is closed, and the port. The descriptor is
// closed when t ends, if its caller has not closed it first.
func heldSocket(t *testing.T) (*os.File, int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hold a loopback port: %v", err)
	}
	file, err := listener.(*net.TCPListener).File()
	_ = listener.Close()
	if err != nil {
		t.Fatalf("take the held socket's descriptor: %v", err)
	}
	t.Cleanup(func() { _ = file.Close() })
	return file, listener.Addr().(*net.TCPAddr).Port
}

// startOnDescriptor runs `legion start --config <config>` as its own process, handed descriptor
// as its descriptor 3 and LEGION_LISTEN_FD=3, as a harness starts it, and returns its exit code
// and stderr once it exits. The test's copy of descriptor is closed once the process has started.
func startOnDescriptor(t *testing.T, config string, descriptor *os.File) (int, string) {
	t.Helper()
	command := exec.Command(legionCopy(t), "start", "--config", config)
	command.Env = append(os.Environ(), testMainEnv+"=1", "LEGION_LISTEN_FD=3")
	command.ExtraFiles = []*os.File{descriptor}
	var stderr bytes.Buffer
	command.Stderr = &stderr
	err := command.Start()
	_ = descriptor.Close()
	if err != nil {
		t.Fatalf("start legion: %v", err)
	}
	exited := make(chan struct{})
	go func() {
		_ = command.Wait()
		close(exited)
	}()
	// The exit is waited for with no span of its own, only what is left of the test binary's
	// deadline less 30 s (testwait.Bounded): a loaded machine's slow start passes, and one that
	// never exits is killed and fails by name.
	select {
	case <-exited:
	case <-time.After(testwait.Bounded(t, 1<<60, 30*time.Second)):
		_ = command.Process.Kill()
		<-exited
		t.Fatalf("legion start did not exit 30s before the test binary's deadline; stderr = %q", stderr.String())
	}
	return command.ProcessState.ExitCode(), stderr.String()
}

// appendTo appends text to the file at path.
func appendTo(t *testing.T, path, text string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	if _, err := file.WriteString(text); err != nil {
		_ = file.Close()
		t.Fatalf("write %s: %v", path, err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close %s: %v", path, err)
	}
}

// A daemon that died without cleaning up leaves an entry naming a pid nothing holds. A stop is
// then the record's own repair, not an error.
func TestStopRemovesTheEntryOfADaemonThatIsGone(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legions := legionState(t)
	claim(t, legions, registry.Entry{
		Team: "LEGION", ConfigPath: "/srv/legion.yaml", PID: reapedPID(t), Port: 13370,
		Bind: "127.0.0.1", StartedAt: time.Now().UTC(),
	})

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "stop", "--config", legionConfig(t, "LEGION", 13370)}, &out, &errb)
	if code != 0 {
		t.Fatalf("exit code = %d, want 0; stderr = %q", code, errb.String())
	}
	if !strings.Contains(out.String(), "not running") {
		t.Fatalf("stdout = %q, want it to say the legion is not running", out.String())
	}
	if _, ok, err := registry.Find(legions, "LEGION"); err != nil || ok {
		t.Fatalf("Find after the stop = %v, %v, want the stale entry gone", ok, err)
	}
}

// `bind` is a shipped key the overlays set, so the address a legion answers on is the one it
// recorded — not loopback by assumption.
func TestStatusDialsTheAddressTheLegionRecorded(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	for _, probe := range []struct {
		name   string
		serve  string
		record string
	}{
		{name: "a bind that is not 127.0.0.1", serve: "127.0.0.2", record: "127.0.0.2"},
		{name: "every interface", serve: "127.0.0.1", record: "0.0.0.0"},
	} {
		t.Run(probe.name, func(t *testing.T) {
			legions := legionState(t)
			port := healthzOn(t, probe.serve)
			claim(t, legions, registry.Entry{
				Team: "LEGION", ConfigPath: "/srv/legion.yaml", PID: runningLegion(t), Port: port,
				Bind: probe.record, StartedAt: time.Now().UTC(),
			})

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "status", "LEGION"}, &out, &errb)
			if code != 0 {
				t.Fatalf("exit code = %d, want 0; stderr = %q", code, errb.String())
			}
			if !strings.Contains(out.String(), "running") || !strings.Contains(out.String(), "healthy") {
				t.Fatalf("stdout = %q, want the legion reported running and healthy", out.String())
			}
		})
	}
}

func TestUnknownSubcommandIsUsageError(t *testing.T) {
	t.Parallel()
	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "frobnicate"}, &out, &errb)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(errb.String(), `unknown command "frobnicate"`) {
		t.Fatalf("stderr = %q", errb.String())
	}
}

// `legion --help` lists every command a person runs, each on a line of its own, on stdout with
// exit 0, and none a program runs; a bare `legion` prints the same list as a usage error. Every
// other rule of help on each command is clitest's (TestLegionConformance).
func TestHelpListsEveryCommand(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		argv   []string
		code   int
		stdout bool
	}{
		{[]string{"legion", "--help"}, 0, true},
		{[]string{"legion", "-h"}, 0, true},
		{[]string{"legion", "help"}, 0, true},
		{[]string{"legion"}, 2, false},
	} {
		var out, errb bytes.Buffer
		code := run(context.Background(), tc.argv, &out, &errb)
		listed := errb.String()
		if tc.stdout {
			listed = out.String()
		}
		if code != tc.code {
			t.Fatalf("%v = %d, want %d; stderr %q", tc.argv, code, tc.code, errb.String())
		}
		for _, command := range newRoot(io.Discard, io.Discard, processWorkspace()).Commands() {
			if listedHere := strings.Contains(listed, "\n  "+command.Name()+" "); listedHere == command.Hidden {
				t.Errorf("%v lists %s: %t, want %t: %q", tc.argv, command.Name(), listedHere, !command.Hidden, listed)
			}
		}
	}
}

// usageOf says whether help begins with the usage line of `legion <words…>`, as a pass-through
// command's own help does.
func usageOf(help string, words ...string) bool {
	line, _, _ := strings.Cut(help, "\n")
	fields := strings.Fields(line)
	return len(fields) >= 2+len(words) && slices.Equal(fields[:2+len(words)], append([]string{"usage:", "legion"}, words...))
}

func TestVersionPrintsBuildInfo(t *testing.T) {
	t.Parallel()
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "version"}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if !strings.HasPrefix(out.String(), "legion ") {
		t.Fatalf("stdout = %q", out.String())
	}
}

// The worker image links the commit it builds (`-ldflags "-X main.revision=<commit>"`), and
// `legion version` names it after the module version.
func TestVersionNamesTheLinkedRevision(t *testing.T) {
	// Not parallel: it sets the package variable revision.
	linked := revision
	t.Cleanup(func() { revision = linked })
	revision = "0123456789abcdef0123456789abcdef01234567"

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "version"}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	got := out.String()
	if !strings.HasPrefix(got, "legion ") || !strings.HasSuffix(got, " commit "+revision+"\n") {
		t.Fatalf("stdout = %q, want \"legion <version> commit %s\\n\"", got, revision)
	}
}

// The legion release links its version and commit as release.yaml does
// (`-ldflags "-X main.revision=<commit> -X main.release=v<version>"`), and the built binary's
// `legion version` prints both: a variable renamed without the workflow would leave every
// release binary printing the module version instead.
func TestVersionPrintsTheReleaseTheLinkerSets(t *testing.T) {
	t.Parallel()
	const commit = "0123456789abcdef0123456789abcdef01234567"
	binary := filepath.Join(t.TempDir(), "legion")
	build := exec.Command("go", "build", "-ldflags", "-X main.revision="+commit+" -X main.release=v9.9.9", "-o", binary, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	out, err := exec.Command(binary, "version").Output()
	if err != nil {
		t.Fatalf("%s version: %v", binary, err)
	}
	if got, want := string(out), "legion v9.9.9 commit "+commit+"\n"; got != want {
		t.Fatalf("legion version = %q, want %q", got, want)
	}
}

// `legion version` prints a second line naming the linked plugin pair (the release workflow links
// both beside revision and release) only when both are linked: a build with neither stays one
// line, and one of the two linked alone counts as neither, so a half-linked build is never read as
// a release that shipped a pair.
func TestVersionNamesTheLinkedPluginsOnlyWhenBothAreLinked(t *testing.T) {
	// Not parallel: it sets the package variables piEnvoyVersion and piLegionVersion.
	linkedLegion, linkedEnvoy := piLegionVersion, piEnvoyVersion
	t.Cleanup(func() { piLegionVersion, piEnvoyVersion = linkedLegion, linkedEnvoy })

	for _, tc := range []struct {
		name            string
		legion, envoy   string
		wantPluginsLine bool
	}{
		{"neither linked", "", "", false},
		{"pi-legion alone", "9.7.0", "", false},
		{"pi-envoy alone", "", "9.6.1", false},
		{"both linked", "9.7.0", "9.6.1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			piLegionVersion, piEnvoyVersion = tc.legion, tc.envoy
			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "version"}, &out, &errb); code != 0 {
				t.Fatalf("exit %d: %s", code, errb.String())
			}
			lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
			hasPlugins := len(lines) == 2 && lines[1] == "plugins @sjawhar/pi-legion "+tc.legion+" @sjawhar/pi-envoy "+tc.envoy
			if hasPlugins != tc.wantPluginsLine || (!tc.wantPluginsLine && len(lines) != 1) {
				t.Fatalf("stdout = %q, want a plugins line: %t", out.String(), tc.wantPluginsLine)
			}
		})
	}
}

// `legion version --contracts` prints this build's own contract, whether its entries are numbered
// in the merge order a stamp gives or by id, and each entry's id, number and slug, in the build's
// order. This test binary carries no stamp, so it prints `order id`. A build linked with the
// stamp of its own entries, as the release and the worker image link theirs (`-ldflags "-X
// github.com/sjawhar/legion/daemon/internal/api.contractOrder=v1:<ids>"`), prints `order stamped`
// and the same lines — the stamp `v1:` of a build of no entries among them. A build linked with a
// stamp that names an entry it does not register runs no command, `legion version` included: it
// exits non-zero and names the id.
func TestVersionContractsPrintsTheBuildsEntriesAndItsOrder(t *testing.T) {
	t.Parallel()
	entries := api.NumberedEntries()
	ids := make([]string, 0, len(entries))
	lines := []string{fmt.Sprintf("contract %d", api.DaemonAPIVersion()), ""}
	for _, entry := range entries {
		ids = append(ids, strconv.Itoa(entry.ID))
		lines = append(lines, fmt.Sprintf("%d %d %s", entry.ID, entry.Number, entry.Slug))
	}
	want := func(order string) string {
		lines[1] = "order " + order
		return strings.Join(lines, "\n") + "\n"
	}

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "version", "--contracts"}, &out, &errb); code != 0 {
		t.Fatalf("legion version --contracts exited %d: %s", code, errb.String())
	}
	if got := out.String(); got != want("id") {
		t.Errorf("legion version --contracts of a build with no stamp = %q, want %q", got, want("id"))
	}

	stamp := "v1:" + strings.Join(ids, ",")
	const stray = "20990101000000"
	strayStamp := "v1:" + strings.Join(append(slices.Clone(ids), stray), ",")
	stamped, refused := filepath.Join(t.TempDir(), "legion"), filepath.Join(t.TempDir(), "legion")
	for binary, linked := range map[string]string{stamped: stamp, refused: strayStamp} {
		build := exec.Command("go", "build", "-ldflags", "-X github.com/sjawhar/legion/daemon/internal/api.contractOrder="+linked, "-o", binary, ".")
		if built, err := build.CombinedOutput(); err != nil {
			t.Fatalf("go build stamped %q: %v\n%s", linked, err, built)
		}
	}
	printed, err := exec.Command(stamped, "version", "--contracts").Output()
	if err != nil {
		t.Fatalf("legion version --contracts of a build stamped %q: %v", stamp, err)
	}
	if got := string(printed); got != want("stamped") {
		t.Errorf("legion version --contracts of a build stamped %q = %q, want %q", stamp, got, want("stamped"))
	}

	var refusal bytes.Buffer
	version := exec.Command(refused, "version")
	version.Stderr = &refusal
	if err := version.Run(); err == nil {
		t.Fatalf("legion version of a build stamped %q exited 0, want it refused before it runs", strayStamp)
	}
	if !strings.Contains(refusal.String(), stray) {
		t.Errorf("the refusal of a build stamped %q = %q, want it to name %s", strayStamp, refusal.String(), stray)
	}
}

// Both commands that read a configured bind dial it the same way: `legion state --config` on a
// daemon bound to every interface reads loopback, as `legion status` does.
func TestStateAddressDialsLoopbackForAWildcardBind(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "legion.yaml")
	body := "project: DEMO\nbind: 0.0.0.0\nport: 13370\npostgres_dsn: postgres://legion@127.0.0.1:5432/legion\nstate_dir: " + dir + "\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write the config: %v", err)
	}

	address, err := stateAddress(path, 0)
	if err != nil {
		t.Fatalf("stateAddress: %v", err)
	}
	if address != "127.0.0.1:13370" {
		t.Fatalf("address = %q, want 127.0.0.1:13370", address)
	}
}

// Every Go role prompt tells a worker to re-read its issue record with `legion state` on relaunch.
// A pane has no legion.yaml; it has the daemon's URL (LEGION_DAEMON_URL) and its issue
// (LEGION_ISSUE), which the daemon names on every pane. From there `legion state` reads the state
// the daemon serves and prints the pane's issue record. The state carries no admission block: the
// record is all this reads, and an issue at testing holds a slot (record.PhaseKeepsSlot), which an
// empty `active` would deny.
func TestStateInAPaneReadsTheDaemonItNamesAndPrintsTheIssueRecord(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	served := `{"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":{"LEGION-208":{"key":"LEGION-208","generation":2,"phase":"testing","status":"testing","workers":{}}},"pendingStatusWrites":[]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/legion/v1/state" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "LEGION-208")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state in a pane = %d, stderr %q", code, errb.String())
	}
	for _, want := range []string{"LEGION-208", `"phase": "testing"`, `"generation": 2`} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("legion state printed %q, want the pane's issue record naming %s", out.String(), want)
		}
	}
}

// workflowConfig writes a Stage 3 configuration whose two GitHub Apps read their keys through a
// private_key_command that leaves marker behind and fails: a command that ran it is seen twice
// over, in the marker and in the refusal. The operator and Dispatch bearer files it names exist, and
// LEGION_OMP_PATH and LEGION_GH_PATH name an executable, so the OMP invocation resolves without
// mise and the real gh whatever heads the machine's PATH.
func workflowConfig(t *testing.T, port int, extra string) (path, marker string) {
	t.Helper()
	omp, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LEGION_OMP_PATH", omp)
	t.Setenv("LEGION_GH_PATH", omp)
	dir := t.TempDir()
	marker = filepath.Join(dir, "private-key-command-ran")
	command := "touch " + marker + "; exit 1"
	body := fmt.Sprintf(`project: DEMO
port: %d
postgres_dsn: postgres://legion:legion@127.0.0.1:1/legion
state_dir: %s
operator_token_file: ./operator-token
dispatch_url: https://dispatch.test
dispatch_token_file: ./dispatch-token
nats_urls: [nats://127.0.0.1:4222]
projects:
  DEMO: {}
github_apps:
  implement: { app_id: "1", private_key_command: %q }
  review: { app_id: "2", private_key_command: %q }
%s`, port, filepath.Join(dir, "state"), command, command, extra)
	path = filepath.Join(dir, "legion.yaml")
	for name, contents := range map[string]string{path: body, filepath.Join(dir, "operator-token"): "operator-token\n", filepath.Join(dir, "dispatch-token"): "dispatch-token\n"} {
		if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return path, marker
}

// tmuxCapabilityGaps are the two lines `legion config check` prints after Config OK for a
// tmux configuration that decides neither: the tmux runtime enrolls nothing with the secrets broker
// and sets no requests or limits, so both deployment capabilities are open until the file records
// a decision (TestConfigCheckReportsTheConfigurationsCapabilityGaps).
const tmuxCapabilityGaps = "capability secrets is open: the tmux runtime enrolls no process with the secrets broker; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n" +
	"capability resource-limits is open: the tmux runtime sets no requests or limits on a pane; to record a decision, add to legion.yaml: capabilities.decided.resource-limits: \"<reason>\"\n"

// tmuxPauseUnavailable is the line `legion config check` prints after the capability gaps for
// every tmux configuration: a pause stops and wakes roles through the idle release, which runs
// only under kubernetes (pause.Unavailable, TestPauseCommands).
const tmuxPauseUnavailable = "pause unavailable: runtime: tmux\n"

// productionCheckTesterLine is the production-check line `legion config check` prints
// for a project that names no `production_check` and so gets the tester, defaultStepsTodayLine
// the default-steps line it prints for a project that names no `default_steps` and so runs
// today's line, projectLines the two together, and deploysIgnoredLine the warning it prints, and
// boot logs, for one that still sets `deploys`.
func productionCheckTesterLine(key string) string {
	return "projects." + key + ".production_check: tester — a merge that closes one of its issues opens a production check the tester works\n"
}

func defaultStepsTodayLine(key string) string {
	return "projects." + key + ".default_steps: [planner, implementer, tester, reviewer, acceptance:owner] — a task whose plan block names neither steps nor a sub-owner, and the one task of an issue whose owner gives no plan or whose experiment's group takes none, runs these steps, then Legion's merge, with its retro beside it\n"
}

func projectLines(key string) string {
	return productionCheckTesterLine(key) + defaultStepsTodayLine(key)
}

func deploysIgnoredLine(key string) string {
	return "projects." + key + ".deploys is set and ignored: the daemon no longer wakes a production check from a deploy run, so the workflows this key names configure nothing; remove it from the deployment's legion.yaml\n"
}

// watchedWorkflowsCheckLine is the line `legion config check` prints for a project whose
// `watched_workflows` names entries, each entry quoted with the events it resolved to, and no
// line for a project that names none.
func watchedWorkflowsCheckLine(key string, entries ...string) string {
	quoted := make([]string, len(entries))
	for i, entry := range entries {
		quoted[i] = fmt.Sprintf("%q", entry)
	}
	return "projects." + key + ".watched_workflows: [" + strings.Join(quoted, ", ") + "] — the project's controller hears each workflow's completed runs on its repository's default branch, of the events after its @, and no run a pull request names\n"
}

// demoProjectLines are the two lines of the one DEMO project workflowConfig and
// kubernetesCheckConfig declare, which names neither `production_check` nor `default_steps`
// (TestConfigCheckPrintsEachProjectsProductionCheck,
// TestConfigCheckPrintsEachProjectsDefaultSteps); demoCheckConfigOK is them after the OK
// line, which is what every check here prints before its first capability line.
var demoProjectLines = projectLines("DEMO")

var demoCheckConfigOK = "Config OK: project=DEMO design-gate-steps=spec\n" + demoProjectLines

// tmuxCheckKeys are the top-level keys of a tmux legion.yaml `legion config check`
// passes: the Stage 1 keys, the operator bearer and the github_apps a file with projects must
// carry (with the keys written out, so no command runs at boot), and a deliberately unreachable
// Postgres, as legionConfig's is — every test of it stops before a store is opened. `state_dir`
// and `projects` are no part of it: each caller writes its own temporary directory and its own
// projects block. The refusal-table fixtures read it too (troubleshooting_refusals_test.go), so
// a key a passing file needs is added once.
const tmuxCheckKeys = `project: DEMO
port: 13370
postgres_dsn: postgres://legion:legion@127.0.0.1:1/legion
operator_token_file: ./operator-token
github_apps:
  implement: { app_id: "1", private_key: implement-test-key }
  review: { app_id: "2", private_key: review-test-key }
`

// kubernetesCheckKeys are the same for a kubernetes legion.yaml: the keys every pod needs,
// without `state_dir`, without `projects` and without the `runtime` block, which is
// kubernetesCheckRuntime and is written last so a caller's own four-space line extends it.
const kubernetesCheckKeys = `project: DEMO
postgres_dsn: postgres://legion:legion@127.0.0.1:1/legion
bind: 10.0.0.5
daemon_url: http://10.0.0.5:13370
envoy_url: http://envoy-listener.internal.example:9020
envoy_token_file: ./envoy-token
operator_token_file: ./operator-token
dispatch_url: https://dispatch.internal.example
dispatch_token_file: ./dispatch-token
nats_urls: [nats://nats.internal.example:4222]
github_apps:
  implement: { app_id: "1", private_key_command: "exit 1" }
  review: { app_id: "2", private_key_command: "exit 1" }
`

// kubernetesCheckRuntime is the `runtime.kubernetes` block those keys go with.
const kubernetesCheckRuntime = `runtime:
  kubernetes:
    namespace: legion
    image: ghcr.io/cybermonklabs/legion-worker@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    storage_class: gp2
    session_store: postgres
    session_dsn_secret: SESSION_DSN
    kubeconfig: ./kubeconfig
    context: legion-daemon
`

// checkConfigKubeconfig is the kubeconfig that block names: the context it names, and a server
// no check dials.
const checkConfigKubeconfig = `apiVersion: v1
kind: Config
clusters: [{name: example, cluster: {server: "https://192.0.2.20:6443"}}]
users: [{name: legion-daemon, user: {token: placeholder}}]
contexts: [{name: legion-daemon, context: {cluster: example, user: legion-daemon, namespace: legion}}]
current-context: legion-daemon
`

// projectsConfig is a tmux legion.yaml (tmuxCheckKeys) whose `projects` block is the given text.
func projectsConfig(t *testing.T, projects string) string {
	t.Helper()
	omp, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("LEGION_OMP_PATH", omp)
	t.Setenv("LEGION_GH_PATH", omp)
	dir := t.TempDir()
	path := filepath.Join(dir, "legion.yaml")
	body := fmt.Sprintf("state_dir: %s\n%s%s", filepath.Join(dir, "state"), tmuxCheckKeys, projects)
	for name, contents := range map[string]string{path: body, filepath.Join(dir, "operator-token"): "operator-token\n"} {
		if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	return path
}

// twoProjectsWithDeploys is a projects block whose two projects each still set
// `projects.<KEY>.deploys`: one with an entry the deleted reader would have parsed, one with the
// empty list it took for none. Nothing reads either.
const twoProjectsWithDeploys = "projects:\n" +
	"  DEMO:\n    deploys:\n      - {repo: acme/infra, workflow: .github/workflows/envoy.yaml, step: Apply}\n" +
	"  OTHER:\n    deploys: []\n"

// A file another deployment still writes `deploys` into is accepted and warned about, never
// refused: `legion config check` prints one warning per project that names the key, immediately after
// Config OK and before every other line, and exits 0, so the deprecation is the first thing an
// operator reads.
func TestConfigCheckWarnsForEveryProjectThatStillSetsDeploys(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config := projectsConfig(t, twoProjectsWithDeploys)

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

	want := "Config OK: project=DEMO design-gate-steps=spec\n" + deploysIgnoredLine("DEMO") + deploysIgnoredLine("OTHER") +
		demoProjectLines + projectLines("OTHER") + tmuxCapabilityGaps + tmuxPauseUnavailable
	if code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
}

// `legion start` logs each of the configuration's warnings once as it boots, before any other
// work it does with the file: the start below is refused for a team another legion holds, which
// is read after the lines are logged, so both are in its log.
func TestStartLogsEachConfigurationWarningOnceAsItBoots(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState); it runs `legion start` in this process, which replaces the process's default logger.
	legions := legionState(t)
	config := projectsConfig(t, twoProjectsWithDeploys)
	claim(t, legions, registry.Entry{
		Team: "DEMO", ConfigPath: "/srv/legion.yaml", PID: runningLegion(t), Port: 13370,
		Bind: "127.0.0.1", StartedAt: time.Now().UTC(),
	})

	var errb bytes.Buffer
	if code := start(context.Background(), config, &errb); code != 1 {
		t.Fatalf("exit code = %d, want 1 (the team is held); stderr %q", code, errb.String())
	}
	for _, key := range []string{"DEMO", "OTHER"} {
		line := strings.TrimSuffix(deploysIgnoredLine(key), "\n")
		if count := strings.Count(errb.String(), line); count != 1 {
			t.Errorf("the boot log carries %s's warning %d times, want once: %s", key, count, errb.String())
		}
	}
}

// `legion config check` prints one `production_check` line per project, in key order: the word the file
// writes for the project that turns the check off, and the tester for the one that names no key.
func TestConfigCheckPrintsEachProjectsProductionCheck(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config := projectsConfig(t, "projects:\n  DEMO: {}\n  OTHER:\n    production_check: off\n")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

	want := "Config OK: project=DEMO design-gate-steps=spec\n" + demoProjectLines +
		"projects.OTHER.production_check: off — a merge that closes one of its issues opens no production check\n" + defaultStepsTodayLine("OTHER") +
		tmuxCapabilityGaps + tmuxPauseUnavailable
	if code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
}

// `legion config check` prints each project's `default_steps` beside its `production_check`, in
// key order: the steps the file names, and today's line up to the owner's acceptance for the
// project that names none, each list as the file would write it.
func TestConfigCheckPrintsEachProjectsDefaultSteps(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config := projectsConfig(t, "projects:\n  DEMO: {}\n  OTHER:\n    default_steps: [implementer, \"reviewer\"]\n")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

	const runs = " — a task whose plan block names neither steps nor a sub-owner, and the one task of an issue whose owner gives no plan or whose experiment's group takes none, runs these steps, then Legion's merge, with its retro beside it\n"
	want := "Config OK: project=DEMO design-gate-steps=spec\n" +
		productionCheckTesterLine("DEMO") + "projects.DEMO.default_steps: [planner, implementer, tester, reviewer, acceptance:owner]" + runs +
		productionCheckTesterLine("OTHER") + "projects.OTHER.default_steps: [implementer, reviewer]" + runs +
		tmuxCapabilityGaps + tmuxPauseUnavailable
	if code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
}

// `legion config check` prints a project's `watched_workflows` after its other two lines, each
// entry with the events it resolved to, `schedule` for the one that names none, and prints no
// such line for a project that names none, so a file without the key prints what it printed
// before.
func TestConfigCheckPrintsEachProjectsWatchedWorkflows(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config := projectsConfig(t, "projects:\n  DEMO:\n    watched_workflows:\n"+
		"      - acme/widgets/x.yaml@schedule,push\n      - acme/widgets/y.yml\n  OTHER: {}\n")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

	want := "Config OK: project=DEMO design-gate-steps=spec\n" + demoProjectLines +
		watchedWorkflowsCheckLine("DEMO", "acme/widgets/x.yaml@schedule,push", "acme/widgets/y.yml@schedule") +
		projectLines("OTHER") + tmuxCapabilityGaps + tmuxPauseUnavailable
	if code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
}

// `legion config check` names the owners' plan guidance after the project lines, as the path boot
// reads, and refuses a guidance file boot would refuse; a file that sets no `plan_guidance` prints
// no such line, which every other expectation here holds.
func TestConfigCheckPrintsThePlanGuidance(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	t.Run("a guidance file beside the configuration", func(t *testing.T) {
		legionState(t)
		config := projectsConfig(t, "projects:\n  DEMO: {}\nplan_guidance: guidance.md\n")
		guidance := filepath.Join(filepath.Dir(config), "guidance.md")
		if err := os.WriteFile(guidance, []byte("Review on another model family.\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

		want := demoCheckConfigOK +
			"plan_guidance: " + guidance + " — each owner's system prompt carries this guidance after its addressing; Legion requires none of it\n" +
			tmuxCapabilityGaps + tmuxPauseUnavailable
		if code != 0 || out.String() != want || errb.Len() != 0 {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
		}
	})

	t.Run("a guidance file that does not exist", func(t *testing.T) {
		legionState(t)
		config := projectsConfig(t, "projects:\n  DEMO: {}\nplan_guidance: guidance.md\n")
		guidance := filepath.Join(filepath.Dir(config), "guidance.md")

		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

		want := "legion config check: plan guidance file " + guidance + " could not be read"
		if code != 1 || !strings.HasPrefix(errb.String(), want) {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
		}
	})

	// Boot's read refuses a file over the bound, naming the key, before it writes anything, and
	// `legion config check` makes the same refusal.
	t.Run("a guidance file over the bound", func(t *testing.T) {
		legionState(t)
		config := projectsConfig(t, "projects:\n  DEMO: {}\nplan_guidance: guidance.md\n")
		guidance := filepath.Join(filepath.Dir(config), "guidance.md")
		if err := os.WriteFile(guidance, []byte(strings.Repeat("g", configpkg.PlanGuidanceMaxBytes+1)), 0o600); err != nil {
			t.Fatal(err)
		}

		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

		want := "legion config check: plan_guidance names " + guidance + ", which holds more than"
		if code != 1 || !strings.HasPrefix(errb.String(), want) {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
		}
	})
}

// `legion config check` validates the file the way boot does, says so, and exits: no App
// key command runs, no store is opened (the configured Postgres is unreachable), and no team is
// taken.
func TestConfigCheckValidatesAndStartsNothing(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legions := legionState(t)
	config, marker := workflowConfig(t, 13370, "")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
	if code != 0 {
		t.Fatalf("legion config check = %d, stderr %q", code, errb.String())
	}
	if want := demoCheckConfigOK + tmuxCapabilityGaps + tmuxPauseUnavailable; out.String() != want {
		t.Fatalf("stdout = %q, want %q", out.String(), want)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
	if _, found, err := registry.Find(legions, "DEMO"); err != nil || found {
		t.Fatalf("registry.Find = %v, %v, want no entry: a check takes no team", found, err)
	}
}

// A file given as an argument is refused rather than ignored, by every command that reads only
// --config: `legion config check broken.yaml` would otherwise check ./legion.yaml and answer
// Config OK for a file it never read, and start, stop, state and probe-boot would act on the team
// ./legion.yaml names.
func TestStartRefusesAConfigurationGivenAsAnArgument(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState); it changes the whole process's working directory.
	for _, command := range []string{"config check", "start", "stop", "state", "probe-boot"} {
		t.Run(command, func(t *testing.T) {
			legionState(t)
			config, _ := workflowConfig(t, 13370, "")
			dir := filepath.Dir(config)
			if err := os.Rename(config, filepath.Join(dir, "legion.yaml")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "broken.yaml"), []byte("worker_cap: [\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Chdir(dir)

			var out, errb bytes.Buffer
			argv := append(append([]string{"legion"}, strings.Fields(command)...), "broken.yaml")
			code := run(context.Background(), argv, &out, &errb)
			if code != 2 {
				t.Fatalf("exit code = %d, want 2; stdout %q stderr %q", code, out.String(), errb.String())
			}
			if out.Len() != 0 {
				t.Fatalf("stdout = %q, want nothing: ./legion.yaml was not the file named", out.String())
			}
			want := "legion " + command + `: unexpected argument "broken.yaml"; name the configuration with --config <file>` + "\n" +
				"Run 'legion " + command + " --help' for usage.\n"
			if errb.String() != want {
				t.Fatalf("stderr = %q, want %q", errb.String(), want)
			}
		})
	}
}

// `legion start --check-config`, the check's old form, is refused naming the command it moved to,
// rather than read as a start: it exits 2, prints nothing on stdout, runs no App key command and
// takes no team.
func TestStartRefusesItsMovedCheckConfigFlag(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legions := legionState(t)
	config, marker := workflowConfig(t, 13370, "")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "start", "--check-config", "--config", config}, &out, &errb)
	want := "legion start: --check-config is now \"legion config check\"\n"
	if code != 2 || out.Len() != 0 || errb.String() != want {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 2, nothing, and %q", code, out.String(), errb.String(), want)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
	if _, found, err := registry.Find(legions, "DEMO"); err != nil || found {
		t.Fatalf("registry.Find = %v, %v, want no entry: the refused call takes no team", found, err)
	}
}

// Every broken variant is refused naming its key, and the command exits non-zero — including a
// key only boot read before (the Dispatch bearer's file, internal/daemon/workflow.go bind).
func TestConfigCheckNamesTheBrokenKey(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	for _, variant := range []struct{ extra, drop, says string }{
		{extra: "worker_cap: 3\n", says: "worker_cap"},
		{extra: "resync_interval_seconds: 600\n", says: "resync_interval_seconds"},
		{extra: "admission_cap: 0\n", says: "admission_cap"},
		{extra: "worker_wakes_per_minute: -1\n", says: "worker_wakes_per_minute"},
		{extra: "worker_wakes_per_minute: 2.5\n", says: "worker_wakes_per_minute"},
		{extra: "worker_wake_burst: 0\n", says: "worker_wake_burst"},
		{extra: "worker_wake_burst: -1\n", says: "worker_wake_burst"},
		{extra: "worker_wake_burst: 2.5\n", says: "worker_wake_burst"},
		{extra: "gates: { design: sometimes }\n", says: "gates.design"},
		{extra: "envoy_url: not a url\n", says: "envoy_url"},
		{drop: "dispatch_token_file: ./dispatch-token\n", says: "dispatch_token_file is required when dispatch_url is configured"},
		{extra: "nats_nkey_seed_file: ./nats-seed\nprovider_keys: {NATS_NKEY_SEED: NATS_NKEY_SEED_TESTS}\n", says: "provider_keys names NATS_NKEY_SEED, the launch secret every launch carries"},
		{extra: "provider_keys: {GH_TOKEN: GH_TOKEN_TESTS}\n", says: "provider_keys names GH_TOKEN, which the daemon sets on every pane and pod"},
	} {
		config, marker := workflowConfig(t, 13370, variant.extra)
		if variant.drop != "" {
			body, err := os.ReadFile(config)
			if err != nil || !strings.Contains(string(body), variant.drop) {
				t.Fatalf("the fixture does not hold %q (%v)", variant.drop, err)
			}
			if err := os.WriteFile(config, []byte(strings.Replace(string(body), variant.drop, "", 1)), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
		if code != 1 {
			t.Fatalf("%+v: exit code = %d, want 1; stdout %q stderr %q", variant, code, out.String(), errb.String())
		}
		if !strings.Contains(errb.String(), variant.says) {
			t.Fatalf("%+v: stderr = %q, want it to name %s", variant, errb.String(), variant.says)
		}
		if _, err := os.Stat(marker); !os.IsNotExist(err) {
			t.Fatalf("%+v: the private_key_command ran (marker stat: %v)", variant, err)
		}
	}
}

// max_fix_attempts is the other kind: a setting that no longer exists and that the daemon accepts
// all the same, since nothing reads it and a refusal here would stop a deployment over a word in
// a file. `legion config check` exits 0, prints the warning after Config OK and before the project's
// production-check line and the capability gaps, and the warning says what the refusal would
// have said: the key, that nothing counts fix attempts, that no CI verdict sends work back on its
// own — what a settlement names is told to the roles that work the issue
// (dispatch://INFRA-714/spec R1) — that the architect decides when to stop, and that
// review_round_cap, the one cap left on an issue's review rounds, moves nothing. The refused keys
// of TestConfigCheckNamesTheBrokenKey (worker_cap, resync_interval_seconds) are the control that
// the two kinds stay apart.
func TestConfigCheckWarnsOnAnAcceptedKeyAndExitsZero(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config, marker := workflowConfig(t, 13370, "max_fix_attempts: 3\n")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

	warning := "setting max_fix_attempts changes nothing: nothing counts fix attempts any more, no CI verdict sends work back on its own (what a settlement names is told to the roles that work the issue), and the architect decides when to stop; remove max_fix_attempts from legion.yaml. review_round_cap is the one cap left on an issue's review rounds, and it moves nothing: after that many counted review rounds (recordRound in internal/workflow/review.go counts them, less the conflict rounds) the daemon posts a message on the issue, sends the architect a pr-blocked notice and prompts each agent of the task's implementation, testing and review steps to agree on one list of the open findings, once for each value the cap holds, and the work goes on (dispatch://INFRA-956 R4)\n"
	if want := "Config OK: project=DEMO design-gate-steps=spec\n" + warning + demoProjectLines + tmuxCapabilityGaps + tmuxPauseUnavailable; code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
}

// `legion config check` makes every refusal boot makes from the configuration, the environment and the
// files they name before boot writes anything (daemon.CheckStart, which boot's prepare shares): the
// operator bearer's file, the Dispatch bearer's file, the instructions file, the OMP invocation, the
// real gh every pane's `legion gh` runs, which a script heading PATH (a gh wrapper) is not, and a
// postgres_dsn pgx cannot parse. Each is refused in boot's words, written through the URL rule boot
// writes its own refusals through (printRefusal), so the refusal of such a DSN names neither the
// DSN's user name nor its query. No App key command runs, and no state directory is made.
func TestConfigCheckRefusesWhatBootRefuses(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process.
	legionState(t)
	for _, tc := range []struct {
		name   string
		extra  string
		change func(t *testing.T, dir string)
		says   func(dir string) string
	}{
		{"a missing operator token file", "", func(t *testing.T, dir string) { remove(t, filepath.Join(dir, "operator-token")) },
			func(dir string) string {
				return "legion config check: operator_token_file names a file that could not be read: it does not exist\n"
			}},
		{"no operator token file", "", func(t *testing.T, dir string) {
			rewrite(t, filepath.Join(dir, "legion.yaml"), "operator_token_file: ./operator-token\n", "")
		},
			func(string) string {
				return "legion config check: operator_token_file is required: the operator routes that spawn and drive claims authenticate against the bearer it names\n"
			}},
		{"a missing Dispatch token file", "", func(t *testing.T, dir string) { remove(t, filepath.Join(dir, "dispatch-token")) },
			func(dir string) string {
				return "legion config check: dispatch_token_file names a file that could not be read: it does not exist\n"
			}},
		{"a missing instructions file", "instructions: ./instructions.md\n", func(*testing.T, string) {},
			func(dir string) string {
				return "legion config check: instructions file " + filepath.Join(dir, "instructions.md") + " could not be read: "
			}},
		{"no OMP invocation", "", func(t *testing.T, _ string) { t.Setenv("LEGION_OMP_PATH", "") },
			func(string) string {
				return "legion config check: omp_invocation is not set: set it to 'mise x <tool> -- omp', or set LEGION_OMP_PATH to an absolute executable path\n"
			}},
		{"a script as the first gh on PATH", "", func(t *testing.T, dir string) {
			shims := filepath.Join(dir, "shims")
			if err := os.MkdirAll(shims, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := execfile.Write(filepath.Join(shims, "gh"), []byte("#!/bin/bash\nexec knives gh -- \"$@\"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			fixtureenv.Unset(t, "LEGION_GH_PATH")
			t.Setenv("PATH", shims+string(os.PathListSeparator)+os.Getenv("PATH"))
		},
			func(dir string) string {
				return "legion config check: the first gh on PATH, " + filepath.Join(dir, "shims", "gh") + ", is a script, not the real gh"
			}},
		{"a postgres_dsn pgx cannot parse", "", func(t *testing.T, dir string) {
			replaceLine(t, filepath.Join(dir, "legion.yaml"), "postgres_dsn: ",
				"postgres_dsn: postgres://legion-reader@127.0.0.1:1/legion?token=planted-query-token-4193&pool_max_conns=not-a-number")
		},
			func(string) string {
				return "legion config check: connect to Postgres: postgres_dsn (or LEGION_POSTGRES_DSN) cannot be parsed as a Postgres DSN; the driver's error is not printed, since it quotes the DSN\n"
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, marker := workflowConfig(t, 13370, tc.extra)
			dir := filepath.Dir(config)
			tc.change(t, dir)

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			// Only the postgres_dsn row writes the DSN's user name and its query into the
			// configuration; no other row's files hold them. Every row checks for both all the
			// same, so each shows that its stderr prints neither.
			for _, never := range []string{"legion-reader", "planted-query-token-4193"} {
				if strings.Contains(errb.String(), never) {
					t.Fatalf("stderr %q holds %q, which the URL rule removes", errb.String(), never)
				}
			}
			if want := tc.says(dir); code != 1 || out.Len() != 0 || !strings.HasPrefix(errb.String(), want) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
			if _, err := os.Stat(filepath.Join(dir, "state")); !os.IsNotExist(err) {
				t.Fatalf("the check created the state directory (stat: %v)", err)
			}
		})
	}
}

func remove(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
}

func rewrite(t *testing.T, path, old, replacement string) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil || !strings.Contains(string(body), old) {
		t.Fatalf("%s does not hold %q (%v)", path, old, err)
	}
	if err := os.WriteFile(path, []byte(strings.Replace(string(body), old, replacement, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
}

// replaceLine replaces the whole line of path that starts with prefix by line.
func replaceLine(t *testing.T, path, prefix, line string) {
	t.Helper()
	body, err := os.ReadFile(path)
	start := strings.Index(string(body), "\n"+prefix)
	if err != nil || start < 0 {
		t.Fatalf("%s holds no line starting %q (%v)", path, prefix, err)
	}
	end := strings.IndexByte(string(body[start+1:]), '\n')
	if end < 0 {
		end = len(body) - start - 1
	}
	replaced := string(body[:start+1]) + line + string(body[start+1+end:])
	if err := os.WriteFile(path, []byte(replaced), 0o600); err != nil {
		t.Fatal(err)
	}
}

// `legion config check` reads every launch secret the way boot does (daemon.CheckStart): the Envoy
// bearer's file, and the NATS nkey seed (natsauth.Seed: the key's file over both variables, a file
// the daemon owns held to 0600, a user's nkey seed or nothing). A file boot
// would refuse fails the check with boot's refusal, and one it would take passes, the OK line
// naming the seed's public key and never the seed.
func TestConfigCheckReadsTheLaunchSecretsAsBootDoes(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process.
	legionState(t)
	seed, public := testnkeys.User(t)
	const seedKey, envoyKey = "nats_nkey_seed_file", "envoy_token_file"
	for _, tc := range []struct {
		name     string
		key      string
		contents string
		mode     os.FileMode
		refusal  func(path string) string
	}{
		{"a missing Envoy token file", envoyKey, "", 0, func(string) string {
			return "envoy_token_file names a file that could not be read: it does not exist\n"
		}},
		{"a blank Envoy token file", envoyKey, " \n", 0o600, func(path string) string { return "envoy_token_file names " + path + ", which is empty\n" }},
		{"an Envoy token file", envoyKey, "envoy-token\n", 0o600, nil},
		{"a missing seed file", seedKey, "", 0, func(string) string {
			return "nats_nkey_seed_file names a file that could not be read: it does not exist\n"
		}},
		{"a seed file others can read", seedKey, seed + "\n", 0o644, func(path string) string {
			return "nats_nkey_seed_file " + path + " is readable by its group or others (mode 0644); chmod 0600 it\n"
		}},
		{"a group-readable seed file the daemon owns", seedKey, seed + "\n", 0o640, func(path string) string {
			return "nats_nkey_seed_file " + path + " is readable by its group or others (mode 0640); chmod 0600 it\n"
		}},
		{"a seed file holding no seed", seedKey, "SUNOTASEED\n", 0o600, func(path string) string {
			return "nats_nkey_seed_file (" + path + ") does not hold a valid nkey seed"
		}},
		{"a user seed", seedKey, seed + "\n", 0o600, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, marker := workflowConfig(t, 13370, tc.key+": ./secret\n")
			path := filepath.Join(filepath.Dir(config), "secret")
			if tc.mode != 0 {
				if err := execfile.Write(path, []byte(tc.contents), tc.mode); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, tc.mode); err != nil {
					t.Fatal(err)
				}
			}
			if tc.key == seedKey {
				t.Setenv("NATS_NKEY_SEED", "hunter2")
			}

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if strings.Contains(out.String()+errb.String(), seed) {
				t.Fatalf("the check printed the seed: stdout %q stderr %q", out.String(), errb.String())
			}
			want := demoCheckConfigOK
			if tc.key == seedKey {
				want = "Config OK: project=DEMO design-gate-steps=spec nats-nkey-user=" + public + "\n" + demoProjectLines
			}
			want += tmuxCapabilityGaps + tmuxPauseUnavailable
			if tc.refusal == nil {
				if code != 0 || out.String() != want || errb.Len() != 0 {
					t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
				}
			} else if want := "legion config check: " + tc.refusal(path); code != 1 || out.Len() != 0 || !strings.HasPrefix(errb.String(), want) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
		})
	}
}

// `legion config check` reads the daemon's own seed as boot does, beside the pane seed: a refusal in boot's
// words, or an OK line naming both users by public key, never either seed.
func TestConfigCheckReadsTheDaemonNATSSeedAsBootDoes(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process.
	legionState(t)
	paneSeed, paneUser := testnkeys.User(t)
	daemonSeed, daemonUser := testnkeys.User(t)
	for _, tc := range []struct {
		name     string
		contents string
		mode     os.FileMode
		refusal  func(path string) string
	}{
		{"a missing file", "", 0, func(string) string {
			return "nats_daemon_nkey_seed_file names a file that could not be read: it does not exist\n"
		}},
		{"a file others can read", daemonSeed + "\n", 0o644, func(path string) string {
			return "nats_daemon_nkey_seed_file " + path + " is readable by its group or others (mode 0644); chmod 0600 it\n"
		}},
		{"a file holding no seed", "SUNOTASEED\n", 0o600, func(path string) string {
			return "nats_daemon_nkey_seed_file (" + path + ") does not hold a valid nkey seed"
		}},
		{"a user seed only its owner can read", daemonSeed + "\n", 0o600, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, marker := workflowConfig(t, 13370, "nats_daemon_nkey_seed_file: ./nats-daemon-seed\n")
			path := filepath.Join(filepath.Dir(config), "nats-daemon-seed")
			if tc.mode != 0 {
				if err := execfile.Write(path, []byte(tc.contents), tc.mode); err != nil {
					t.Fatal(err)
				}
				if err := os.Chmod(path, tc.mode); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("NATS_NKEY_SEED", paneSeed)
			t.Setenv("NATS_DAEMON_NKEY_SEED", "hunter2") // the key's file outranks it, as at boot

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if printed := out.String() + errb.String(); strings.Contains(printed, daemonSeed) || strings.Contains(printed, paneSeed) {
				t.Fatalf("the check printed a seed: stdout %q stderr %q", out.String(), errb.String())
			}
			if tc.refusal == nil {
				if want := "Config OK: project=DEMO design-gate-steps=spec nats-nkey-user=" + paneUser + " nats-daemon-nkey-user=" + daemonUser + "\n" + demoProjectLines + tmuxCapabilityGaps + tmuxPauseUnavailable; code != 0 || out.String() != want || errb.Len() != 0 {
					t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
				}
			} else if want := "legion config check: " + tc.refusal(path); code != 1 || out.Len() != 0 || !strings.HasPrefix(errb.String(), want) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
		})
	}
}

// `legion config check` reads the daemon's own service token as boot does: with
// nats_daemon_service_token_file, or NATS_DAEMON_SERVICE_TOKEN_FILE in its place, its OK line names
// the account the token names (`nats-daemon-service-account=`), beside the pane seed's user, which
// the pane seed's settings still give beside the token; with nats_daemon_nkey_seed_file beside the
// key, it refuses naming both settings, in boot's words, whatever either file holds. The token,
// written as the kubelet writes a projected token (whole, by a rename), is never printed, nor any
// seed.
func TestConfigCheckNamesTheAccountOfTheDaemonsServiceToken(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState, workflowConfig, t.Setenv).
	legionState(t)
	paneSeed, paneUser := testnkeys.User(t)
	daemonSeed := testnkeys.UserSeed(t)
	const account = "system:serviceaccount:legion-example:legion-daemon"
	token := testnkeys.ServiceToken(account, time.Now().Add(time.Hour))
	for _, tc := range []struct {
		name string
		// extra is the legion.yaml lines beside workflowConfig's; variable, whether
		// NATS_DAEMON_SERVICE_TOKEN_FILE names the token's file; refusal, what the check writes to
		// stderr after its name, "" for the OK line.
		extra    string
		variable bool
		refusal  string
	}{
		{name: "the key", extra: "nats_daemon_service_token_file: ./nats-token\n"},
		{name: "the variable", variable: true},
		{name: "the key beside nats_daemon_nkey_seed_file",
			extra:   "nats_daemon_service_token_file: ./nats-token\nnats_daemon_nkey_seed_file: ./nats-daemon-seed\n",
			refusal: "nats_daemon_service_token_file and nats_daemon_nkey_seed_file are both set; the daemon's own NATS connection presents one credential, so set one\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, marker := workflowConfig(t, 13370, tc.extra)
			dir := filepath.Dir(config)
			tokenPath := filepath.Join(dir, "nats-token")
			if err := os.WriteFile(tokenPath+".next", []byte(token+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(tokenPath+".next", tokenPath); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "nats-daemon-seed"), []byte(daemonSeed+"\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("NATS_NKEY_SEED", paneSeed)
			if tc.variable {
				t.Setenv("NATS_DAEMON_SERVICE_TOKEN_FILE", tokenPath)
			}

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			printed := out.String() + errb.String()
			for name, credential := range map[string]string{"the service token": token, "the pane seed": paneSeed, "the daemon seed": daemonSeed} {
				if strings.Contains(printed, credential) {
					t.Fatalf("the check printed %s: stdout %q stderr %q", name, out.String(), errb.String())
				}
			}
			if tc.refusal == "" {
				if want := "Config OK: project=DEMO design-gate-steps=spec nats-nkey-user=" + paneUser + " nats-daemon-service-account=" + account + "\n" + demoProjectLines + tmuxCapabilityGaps + tmuxPauseUnavailable; code != 0 || out.String() != want || errb.Len() != 0 {
					t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
				}
			} else if want := "legion config check: " + tc.refusal; code != 1 || out.Len() != 0 || !strings.HasPrefix(errb.String(), want) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
		})
	}
}

// Under runtime: kubernetes, `legion config check` also makes boot's refusals of the runtime: an operator
// pod that collides with Legion's own (a mount at Legion's launcher token projection, refused naming both
// paths), and a kubeconfig that cannot be read — with no App key command run.
func TestConfigCheckRefusesWhatTheSandboxRuntimeRefuses(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	for _, tc := range []struct {
		name, runtime string
		says          func(dir string) string
	}{
		{"an operator pod colliding with Legion's", `    pod:
      volumes: [{name: creds, secret: {name: legion-creds}}]
      volume_mounts: [{volume: creds, mount_path: /var/run/legion/launcher}]
`, func(string) string {
			return "legion config check: runtime.kubernetes.pod.volume_mounts[0].mount_path /var/run/legion/launcher overlaps /var/run/legion/launcher, which Legion mounts in every pod: a mount may be neither at, under, nor above one of Legion's\n"
		}},
		{"an operator mount reaching Legion's roles directory through the image's /var/run link", `    pod:
      volumes: [{name: creds, secret: {name: legion-creds}}]
      volume_mounts: [{volume: creds, mount_path: /run/legion/roles/implementer/private}]
`, func(string) string {
			return "legion config check: runtime.kubernetes.pod.volume_mounts[0].mount_path /run/legion/roles/implementer/private overlaps /var/run/legion/roles (spelled /run/legion/roles/implementer/private against /run/legion/roles, through the worker image's directory links), which Legion mounts in every pod: a mount may be neither at, under, nor above one of Legion's\n"
		}},
		{"a kubeconfig that cannot be read", "    kubeconfig: ./kubeconfig\n", func(dir string) string {
			return "legion config check: read runtime.kubernetes.kubeconfig " + filepath.Join(dir, "kubeconfig") + ": "
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			marker := filepath.Join(dir, "private-key-command-ran")
			command := "touch " + marker + "; exit 1"
			body := fmt.Sprintf(`project: DEMO
postgres_dsn: postgres://legion:legion@127.0.0.1:1/legion
state_dir: %s
bind: 10.0.0.5
daemon_url: http://10.0.0.5:13370
envoy_url: http://envoy-listener.internal.example:9020
envoy_token_file: ./envoy-token
operator_token_file: ./operator-token
dispatch_url: https://dispatch.internal.example
dispatch_token_file: ./dispatch-token
nats_urls: [nats://nats.internal.example:4222]
projects:
  DEMO: {}
github_apps:
  implement: { app_id: "1", private_key_command: %q }
  review: { app_id: "2", private_key_command: %q }
runtime:
  kubernetes:
    namespace: legion
    image: ghcr.io/cybermonklabs/legion-worker@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
    storage_class: gp2
    session_store: postgres
    session_dsn_secret: SESSION_DSN
%s`, filepath.Join(dir, "state"), command, command, tc.runtime)
			config := filepath.Join(dir, "legion.yaml")
			for name, contents := range map[string]string{config: body, "envoy-token": "envoy\n", "operator-token": "operator\n", "dispatch-token": "dispatch\n"} {
				if !filepath.IsAbs(name) {
					name = filepath.Join(dir, name)
				}
				if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if want := tc.says(dir); code != 1 || out.Len() != 0 || !strings.HasPrefix(errb.String(), want) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr starting %q", code, out.String(), errb.String(), want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
		})
	}
}

// kubernetesCheckConfig is a kubernetes configuration `legion config check` passes: the
// keys every pod needs (kubernetesCheckKeys, kubernetesCheckRuntime), a kubeconfig naming a
// context the check never dials, and extra appended at the top level (a four-space-indented
// line extends the runtime.kubernetes block, which comes last before it).
func kubernetesCheckConfig(t *testing.T, extra string) string {
	t.Helper()
	dir := t.TempDir()
	body := fmt.Sprintf("state_dir: %s\n%sprojects:\n  DEMO: {}\n%s%s",
		filepath.Join(dir, "state"), kubernetesCheckKeys, kubernetesCheckRuntime, extra)
	config := filepath.Join(dir, "legion.yaml")
	for name, contents := range map[string]string{
		config: body, "envoy-token": "envoy\n", "operator-token": "operator\n", "dispatch-token": "dispatch\n",
		"kubeconfig": checkConfigKubeconfig,
	} {
		if !filepath.IsAbs(name) {
			name = filepath.Join(dir, name)
		}
		if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return config
}

// After Config OK, `legion config check` prints one line per deployment capability the file alone leaves
// open (daemon.Deployment: secrets with no broker configured), each in the words boot logs it with
// and naming the legion.yaml line that records a decision — and exits 0, because a gap is reported,
// never refused. A decision quiets its row, and a configured broker's secrets row is boot's to
// measure, so the check says nothing of it. The resource-limits row is never open on a Kubernetes
// file: the loader fills both pods' reservations from the daemon's defaults, with or without a
// `resources` block and whatever fields it sets (config.Reservation.Reserved); the tmux cases
// (tmuxCapabilityGaps) are where it is open. Model fallback is the probe's, and pool capacity the
// probe's run's, and neither is printed here.
func TestConfigCheckReportsTheConfigurationsCapabilityGaps(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	const issueSet = "    resources:\n      issue: {cpu: \"4\", memory: 24Gi}\n"
	const secretsGap = "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
	const pluginsGap = "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	for _, tc := range []struct{ name, extra, want string }{
		{"no resources block, no broker: both pods at the defaults", "", secretsGap},
		{"the issue pod with one field set, the other the default", "    resources: {issue: {memory: 12Gi}}\n", secretsGap},
		{"the issue pod's disk bound set, its request the default", "    resources: {issue: {ephemeral_storage: 40Gi}}\n", secretsGap},
		{"the issue pod set", issueSet, secretsGap},
		{"the controller at its default under controller: daemon", issueSet + "controller: daemon\n", secretsGap},
		{"a broker configured, whose login is boot's", issueSet + "    agent_secrets: {url: https://secrets.internal.example, token_file: /var/run/legion/agent-secrets-token/token}\n", ""},
		{"secrets decided", "capabilities:\n  decided:\n    secrets: \"dispatch://LEGION-205 enrolls pods later\"\n", ""},
		{"the issue pod requesting less memory than its limit", "    resources: {issue: {memory: 32Gi, memory_request: 8Gi}}\n",
			secretsGap + "resources: Burstable (a request below the limit): the issue pod; every other pod is Guaranteed." +
				" A Burstable issue pod also asks GKE Autopilot for no extended run time: it carries no cluster-autoscaler.kubernetes.io/safe-to-evict annotation," +
				" so it shares a node instead of holding one of its own\n"},
		{"the controller requesting less cpu than its limit", "    resources: {controller: {cpu: 2, cpu_request: 500m}}\ncontroller: daemon\n",
			secretsGap + "resources: Burstable (a request below the limit): the controller's pod; every other pod is Guaranteed\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := kubernetesCheckConfig(t, tc.extra)

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if want := demoCheckConfigOK + tc.want + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
			}
		})
	}
}

// `legion config check` names the ServiceAccount the controller's pod runs as when the file names
// runtime.kubernetes.pod.controller_service_account, beside the one every other pod runs as — the
// namespace's default where service_account is unset — and, while the repository cache's bucket is
// set, the one a repository cache's pod runs as, just before the repository cache's line, and exits
// 0. A file that names no controller account prints no such line
// (TestConfigCheckReportsTheConfigurationsCapabilityGaps): its controller runs as
// runtime.kubernetes.pod.service_account.
func TestConfigCheckNamesTheControllersOwnServiceAccount(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	const secretsGap = "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
	const pluginsGap = "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	for _, tc := range []struct{ name, extra, want string }{
		{"beside the pods' own account", "    pod: {service_account: legion-worker, controller_service_account: legion-controller}\ncontroller: daemon\n",
			"controller service account: the controller's pod runs as legion-controller (runtime.kubernetes.pod.controller_service_account); every other pod runs as legion-worker (runtime.kubernetes.pod.service_account)\n"},
		{"beside no pods' account", "    pod: {controller_service_account: legion-controller}\ncontroller: daemon\n",
			"controller service account: the controller's pod runs as legion-controller (runtime.kubernetes.pod.controller_service_account); every other pod runs as the namespace's default (runtime.kubernetes.pod.service_account is unset)\n"},
		{"beside the pods' own account and the cache's", "    pod: {service_account: legion-worker, controller_service_account: legion-controller}\n    repository_cache: {bucket: example-legion-packs, service_account: legion-cache}\ncontroller: daemon\n",
			"controller service account: the controller's pod runs as legion-controller (runtime.kubernetes.pod.controller_service_account); every other pod but a repository cache's runs as legion-worker (runtime.kubernetes.pod.service_account); a repository cache's pod runs as legion-cache (runtime.kubernetes.repository_cache.service_account)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := kubernetesCheckConfig(t, tc.extra)

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if want := demoCheckConfigOK + secretsGap + tc.want + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
			}
		})
	}
}

// `legion config check` (`legion start --check-config` before the CLI moved onto cobra, which this
// test's name, cited by dispatch://INFRA-4425's check K1, keeps) takes dispatch_token_broker from
// the file alone (dispatch://INFRA-4425 R1): with none of the identity variables the daemon's own
// trade reads set (AGENT_SECRETS_URL, AGENT_SECRETS_MACHINE_IDENTITY,
// AGENT_SECRETS_MACHINE_TOKEN_FILE), a file with the setting and no dispatch_token_file prints
// Config OK and exits 0. The check reads a dispatch_token_transition_file as it reads
// dispatch_token_file: one it can read passes, and one it cannot is refused naming the key and
// why, never the file's path. The control is the same file with dispatch_token_file added,
// refused naming both keys.
func TestStartCheckConfigTakesTheBrokerSettingWithNoIdentity(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState, fixtureenv.Unset).
	legionState(t)
	fixtureenv.Unset(t, "AGENT_SECRETS_URL", "AGENT_SECRETS_MACHINE_IDENTITY", "AGENT_SECRETS_MACHINE_TOKEN_FILE")
	const exchange = "    agent_secrets: {url: https://secrets.internal.example, token_file: /var/run/legion/agent-secrets-token/token, exchange_audience: legion-broker-exchange}\n"
	const pluginsGap = "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	const broker = "dispatch_token_broker: true\n"
	const transition = broker + "dispatch_token_transition_file: ./transition-token\n"
	passes := func(string) (int, string, string) { return 0, demoCheckConfigOK + defaultCacheLine + pluginsGap, "" }
	for _, tc := range []struct {
		name, credential string
		token            bool
		want             func(dir string) (code int, stdout, stderr string)
	}{
		{"the setting alone", broker, false, passes},
		{"the setting with a transition file the check reads", transition, true, passes},
		{"the setting with a transition file the check cannot read", transition, false, func(string) (int, string, string) {
			return 1, "", "legion config check: dispatch_token_transition_file names a file that could not be read: it does not exist\n"
		}},
		{"the setting beside dispatch_token_file", "dispatch_token_file: ./dispatch-token\n" + broker, false, func(string) (int, string, string) {
			return 1, "", "legion config check: dispatch_token_file and dispatch_token_broker are both set: the daemon's Dispatch credential is the bearer a file holds or its own pod identity traded at the secrets broker, never both\n"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := kubernetesCheckConfig(t, exchange)
			dir := filepath.Dir(config)
			rewrite(t, config, "dispatch_token_file: ./dispatch-token\n", tc.credential)
			if tc.token {
				if err := os.WriteFile(filepath.Join(dir, "transition-token"), []byte("dispatch-shared\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			wantCode, wantOut, wantErr := tc.want(dir)
			if code != wantCode || out.String() != wantOut || !strings.HasPrefix(errb.String(), wantErr) || (wantErr == "") != (errb.Len() == 0) {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want %d, stdout %q and stderr starting %q", code, out.String(), errb.String(), wantCode, wantOut, wantErr)
			}
		})
	}
}

// `legion config check` refuses a cpu or memory request above its limit and a request that is no
// quantity, naming the key, with exit 1 and no Config OK.
func TestConfigCheckRefusesARequestItCannotRender(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	for _, tc := range []struct{ name, extra, want string }{
		{"a memory request past its limit", "    resources: {issue: {memory: 32Gi, memory_request: 40Gi}}\n",
			"legion config check: runtime.kubernetes.resources.issue.memory_request 40Gi exceeds memory 32Gi\n"},
		{"a cpu request past the default limit", "    resources: {issue: {cpu_request: 4}}\n",
			"legion config check: runtime.kubernetes.resources.issue.cpu_request 4 exceeds cpu 2\n"},
		{"a request that is no quantity", "    resources: {issue: {memory_request: lots}}\n",
			"legion config check: runtime.kubernetes.resources.issue.memory_request must be a positive Kubernetes quantity (e.g. 20Gi or 500m)\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := kubernetesCheckConfig(t, tc.extra)
			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
			if code != 1 || out.Len() != 0 || errb.String() != tc.want {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1, nothing, and %q", code, out.String(), errb.String(), tc.want)
			}
		})
	}
}

// `legion config check`'s plugins line names the pair runtime.kubernetes.plugins sets, "from
// legion.yaml", or, absent that, this binary's linked pair, "from the binary"; absent both, the
// gap (TestConfigCheckReportsTheConfigurationsCapabilityGaps's pluginsGap). A source in URL form is
// printed as the state shows it (api.PluginSourceOf, read from the rule, never written out here),
// and a made-up user name, password and signature in a private tarball URL's userinfo and query
// are not printed. When worker_backends runs any role on Claude Code, the line gains one sentence
// naming those roles, whose plugin is the worker image's and never an install: Legion's phase
// workers in the order the workflow reaches them, then each role of the deployment in the file's
// order.
func TestConfigCheckNamesTheResolvedPluginPair(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState); it sets the package variables piEnvoyVersion and piLegionVersion.
	legionState(t)
	const claudeSentence = ". Claude Code runs implementer, tester, whose plugin is the worker image's: " +
		"a plugin-contract change for such a role is answered by a new image, not by an install."
	const claudeRoles = "worker_backends: {implementer: claude, tester: claude}\n"
	const checkerRole = "roles: {checker: {type: testing, prompt_file: checker.md, model: checker-model}}\n"
	// Built from its parts, so that no source line holds a URL with a password.
	const pluginCredential = "madeUpPluginUser0123:madeUpPluginPassword0123"
	const pluginSignature = "madeUpSignature0123"
	const privateURL = "https://" + pluginCredential + "@cache.example/pi-legion.tgz?X-Amz-Signature=" + pluginSignature
	for _, tc := range []struct{ name, extra, legion, envoy, roles, want string }{
		{"the file's own pair", "    plugins: {pi_legion: 9.7.0, pi_envoy: 9.6.1}\n", "", "", "",
			"plugins: @sjawhar/pi-legion 9.7.0 @sjawhar/pi-envoy 9.6.1 (from legion.yaml)\n"},
		{"a private tarball URL, printed without its credential", "    plugins: {pi_legion: \"" + privateURL + "\", pi_envoy: 9.6.1}\n", "", "", "",
			"plugins: @sjawhar/pi-legion " + api.PluginSourceOf(privateURL) + " @sjawhar/pi-envoy 9.6.1 (from legion.yaml)\n"},
		{"the binary's linked pair, the file setting none", "", "9.7.0", "9.6.1", "",
			"plugins: @sjawhar/pi-legion 9.7.0 @sjawhar/pi-envoy 9.6.1 (from the binary)\n"},
		{"the file's pair wins over the binary's", "    plugins: {pi_legion: 9.7.1, pi_envoy: 9.6.2}\n", "9.7.0", "9.6.1", "",
			"plugins: @sjawhar/pi-legion 9.7.1 @sjawhar/pi-envoy 9.6.2 (from legion.yaml)\n"},
		{"the Claude Code roles' plugin is the image's", "    plugins: {pi_legion: 9.7.0, pi_envoy: 9.6.1}\n" + claudeRoles, "", "", "",
			"plugins: @sjawhar/pi-legion 9.7.0 @sjawhar/pi-envoy 9.6.1 (from legion.yaml)" + claudeSentence + "\n"},
		{"the Claude Code roles are named beside the gap too", claudeRoles, "", "", "",
			"plugins: none — set runtime.kubernetes.plugins or run a release build; " +
				"a daemon that knows none relaunches no process on another plugin contract" + claudeSentence + "\n"},
		{"a role of the deployment on Claude Code is named", checkerRole + "worker_backends: {implementer: claude, checker: claude}\n", "", "",
			"roles.checker: type testing, model checker-model, App review, prompt <dir>/checker.md\n",
			"plugins: none — set runtime.kubernetes.plugins or run a release build; " +
				"a daemon that knows none relaunches no process on another plugin contract" +
				". Claude Code runs implementer, checker, whose plugin is the worker image's: " +
				"a plugin-contract change for such a role is answered by a new image, not by an install.\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			linkedLegion, linkedEnvoy := piLegionVersion, piEnvoyVersion
			t.Cleanup(func() { piLegionVersion, piEnvoyVersion = linkedLegion, linkedEnvoy })
			piLegionVersion, piEnvoyVersion = tc.legion, tc.envoy

			config := kubernetesCheckConfig(t, tc.extra)
			dir := filepath.Dir(config)
			if err := os.WriteFile(filepath.Join(dir, "checker.md"), []byte("You check the change.\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			secretsGap := "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
			want := demoCheckConfigOK + strings.ReplaceAll(tc.roles, "<dir>", dir) + secretsGap + defaultCacheLine + tc.want
			if code != 0 || out.String() != want || errb.Len() != 0 {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
			}
			pluginUser, pluginPassword, _ := strings.Cut(pluginCredential, ":")
			for _, credential := range []string{pluginUser, pluginPassword, pluginSignature} {
				if strings.Contains(out.String(), credential) {
					t.Errorf("legion config check printed %q, which holds %q", out.String(), credential)
				}
			}
		})
	}
}

// `legion config check` prints one more plain line, after Config OK and the capability gaps and before
// the plugins line, only when worker_boot_timeout_seconds pushes the image probe's attempt budget
// above slow_command_timeout_seconds (daemon.ProbeBudget): a deployment whose
// worker_boot_timeout_seconds reaches or exceeds slow_command_timeout_seconds prints it naming the
// derived bound; the defaults, and a tmux configuration (which runs no probe), print nothing.
func TestConfigCheckNamesTheDerivedProbeBudget(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	secretsGap := "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
	pluginsGap := "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	budgetLine := "image probe: each attempt waits 660s: worker_boot_timeout_seconds (600) + 60s is above slow_command_timeout_seconds (300)\n"

	t.Run("worker_boot_timeout_seconds derives a bound above slow_command_timeout_seconds", func(t *testing.T) {
		config := kubernetesCheckConfig(t, "")
		body, err := os.ReadFile(config)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(config, append(body, []byte("worker_boot_timeout_seconds: 600\n")...), 0o600); err != nil {
			t.Fatal(err)
		}
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
		if want := demoCheckConfigOK + secretsGap + budgetLine + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
		}
	})

	t.Run("the defaults derive nothing", func(t *testing.T) {
		config := kubernetesCheckConfig(t, "")
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
		if want := demoCheckConfigOK + secretsGap + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
		}
	})

	t.Run("tmux runs no probe, and prints nothing", func(t *testing.T) {
		config, _ := workflowConfig(t, 13370, "")
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
		if want := demoCheckConfigOK + tmuxCapabilityGaps + tmuxPauseUnavailable; code != 0 || out.String() != want || errb.Len() != 0 {
			t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
		}
	})
}

// defaultCacheLine is the line `legion config check` prints under kubernetes for the repository cache at
// its defaults, before the plugins line.
const defaultCacheLine = "repository cache: a 20Gi volume for each repository a live record names, fetched from GitHub every 10 minutes, kept 168 hours after no live record names it; its container reserves cpu 1, memory 4Gi, ephemeral storage 1Gi under 2Gi\n"

// `legion config check` names the repository cache each repository a live record names gets, as
// the file settles it: the defaults, or the file's own members over them, a raised limit alone
// requested in full and a lower request named under its limit, as a role's.
func TestConfigCheckNamesTheRepositoryCache(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	secretsGap := "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
	pluginsGap := "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	config := kubernetesCheckConfig(t, "    repository_cache: {volume: 50Gi, refresh_minutes: 5, retain_hours: 24, resources: {cpu: \"2\", memory: 8Gi, memory_request: 4Gi}}\n")
	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)
	cache := "repository cache: a 50Gi volume for each repository a live record names, fetched from GitHub every 5 minutes, kept 24 hours after no live record names it; its container reserves cpu 2, memory 4Gi under 8Gi, ephemeral storage 1Gi under 2Gi\n"
	if want := demoCheckConfigOK + secretsGap + cache + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
}

// `legion config check` prints, right after its OK line, the warning boot logs of an operator pod
// volume named as the slot volume of an agent an issue's plan can name beside its role's own, and
// exits 0, since this release takes the volume; a volume no agent of a plan can collide with is
// taken with no warning, and a volume named as the slot volume of a role is refused, exit 1.
func TestConfigCheckWarnsOfAnOperatorVolumeOfASlotsForm(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	secretsGap := "capability secrets is open: runtime.kubernetes.agent_secrets is not configured; to record a decision, add to legion.yaml: capabilities.decided.secrets: \"<reason>\"\n"
	pluginsGap := "plugins: none — set runtime.kubernetes.plugins or run a release build; a daemon that knows none relaunches no process on another plugin contract\n"
	pod := func(name string) string {
		return "    pod:\n      volumes:\n        - {name: " + name + ", config_map: {name: legion-operator-cache}}\n"
	}
	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "config", "check", "--config", kubernetesCheckConfig(t, pod("state-implementer-2"))}, &out, &errb)
	warning := "runtime.kubernetes.pod.volumes[0].name state-implementer-2 has the form state-<slot> of a volume Legion gives each slot of a pod, and collides with the state volume of the slot of an agent named implementer-2 wherever an issue's plan names one, and Kubernetes refuses a pod with two volumes of one name: rename the volume\n"
	if want := "Config OK: project=DEMO design-gate-steps=spec\n" + warning + demoProjectLines + secretsGap + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("a volume of an agent's slot: exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
	out.Reset()
	errb.Reset()
	code = run(context.Background(), []string{"legion", "config", "check", "--config", kubernetesCheckConfig(t, pod("gh-cache"))}, &out, &errb)
	if want := demoCheckConfigOK + secretsGap + defaultCacheLine + pluginsGap; code != 0 || out.String() != want || errb.Len() != 0 {
		t.Fatalf("a volume no agent can collide with: exit code = %d, stdout %q, stderr %q; want 0 and %q", code, out.String(), errb.String(), want)
	}
	out.Reset()
	errb.Reset()
	code = run(context.Background(), []string{"legion", "config", "check", "--config", kubernetesCheckConfig(t, pod("gh-implementer"))}, &out, &errb)
	if want := "legion config check: runtime.kubernetes.pod.volumes[0].name gh-implementer is a volume Legion puts in every pod\n"; code != 1 || out.Len() != 0 || errb.String() != want {
		t.Fatalf("a volume of a role's slot: exit code = %d, stdout %q, stderr %q; want 1, nothing, and %q", code, out.String(), errb.String(), want)
	}
}

// A decision may name only a capability the daemon measures from the deployment: anything else is
// refused as an unknown key naming the four, and a blank reason records nothing, so it is refused
// too — each with exit 1 and no Config OK.
func TestConfigCheckRefusesAnUnknownCapabilityDecision(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	for _, tc := range []struct{ name, extra, want string }{
		{"a name that is no deployment capability", "capabilities: {decided: {nonsense: \"because\"}}\n", "legion config check: unknown key capabilities.decided.nonsense: a decision may name secrets, model-fallback, resource-limits, pool-capacity or repository-cache-room\n"},
		{"a blank reason", "capabilities: {decided: {secrets: \"\"}}\n", "legion config check: capabilities.decided.secrets must not be empty\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config, marker := workflowConfig(t, 13370, tc.extra)

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "config", "check", "--config", config}, &out, &errb)

			if code != 1 || out.Len() != 0 || errb.String() != tc.want {
				t.Fatalf("exit code = %d, stdout %q, stderr %q; want 1 and stderr %q", code, out.String(), errb.String(), tc.want)
			}
			if _, err := os.Stat(marker); !os.IsNotExist(err) {
				t.Fatalf("the private_key_command ran (marker stat: %v)", err)
			}
		})
	}
}

// `legion state --config` reads where the file says the daemon answers, and nothing else of it:
// both GitHub Apps' private_key_command would fail, and the state is read all the same, with
// neither command run.
func TestStateConfigRunsNoPrivateKeyCommand(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (workflowConfig).
	served := `{"daemon":{"project":"DEMO","schemaVersion":7,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"admission":{"cap":2,"active":[],"waiting":[]},"issues":{},"pendingStatusWrites":[]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	port, err := strconv.Atoi(server.URL[strings.LastIndex(server.URL, ":")+1:])
	if err != nil {
		t.Fatalf("read the test server's port: %v", err)
	}
	config, marker := workflowConfig(t, port, "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state", "--config", config, "--json"}, &out, &errb); code != 0 {
		t.Fatalf("legion state --config = %d, stderr %q", code, errb.String())
	}
	if out.String() != served {
		t.Fatalf("stdout = %q, want the state served", out.String())
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
}

// `legion stop` needs the file only for the team it names, so it runs neither App's key command
// either: the answer is about the registry, never the key command's failure.
func TestStopRunsNoPrivateKeyCommand(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	config, marker := workflowConfig(t, 13370, "")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "stop", "--config", config}, &out, &errb)
	if code != 1 || !strings.Contains(errb.String(), "no legion is registered for DEMO") {
		t.Fatalf("legion stop = %d, stderr %q, want 1 naming the unregistered team", code, errb.String())
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
}

func TestMissingRolePromptFileDoesNotDisableOperatorCommands(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState and workflowConfig).
	legions := legionState(t)
	const served = `{"daemon":{"project":"DEMO"},"issues":{}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/legion/v1/state" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, served)
	}))
	defer server.Close()
	host, portText, err := net.SplitHostPort(strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil {
		t.Fatal(err)
	}
	path, marker := workflowConfig(t, port, "bind: "+host+"\nrole_prompt_files: {planner: planner.md}\n")
	source := filepath.Join(filepath.Dir(path), "planner.md")
	if err := os.WriteFile(source, []byte("Plan the next step.\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, stderr := legionRun(t, "config", "check", "--config", path); code != 0 {
		t.Fatalf("config check with the source: exit %d, stderr %q", code, stderr)
	}
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	if code, stdout, stderr := legionRun(t, "state", "--config", path, "--json"); code != 0 || stdout != served {
		t.Fatalf("state without the source: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	claim(t, legions, registry.Entry{Team: "DEMO", ConfigPath: path, PID: reapedPID(t), Port: port, Bind: host, StartedAt: time.Now().UTC()})
	if code, stdout, stderr := legionRun(t, "stop", "--config", path); code != 0 || !strings.Contains(stdout, "not running") {
		t.Fatalf("stop without the source: exit %d, stdout %q, stderr %q", code, stdout, stderr)
	}
	if _, found, err := registry.Find(legions, "DEMO"); err != nil || found {
		t.Fatalf("registry after stop without the source: found %t, error %v, want the stale entry removed", found, err)
	}
	for _, args := range [][]string{{"config", "check"}, {"probe-boot"}} {
		code, stdout, stderr := legionRun(t, append(args, "--config", path)...)
		if code != 1 || stdout != "" || !strings.Contains(stderr, "role_prompt_files.planner") || !strings.Contains(stderr, "could not be read") {
			t.Errorf("%v without the source: exit %d, stdout %q, stderr %q", args, code, stdout, stderr)
		}
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the private_key_command ran (marker stat: %v)", err)
	}
}

// `legion stop` prints the loader's refusal as `legion start` does (printRefusal): a URL pasted
// where a key goes, made-up user name and password in its userinfo, is refused as an unknown key
// by its line alone, since a name of no key's shape is no typo of a key. A password holding a "'",
// which ends a URL for the URL rule, is the case no rule on the text could cut.
func TestStopPrintsTheLoadersRefusalWithoutURLUserinfo(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	for name, credential := range map[string]string{
		"a password and a user name":        "madeUpStopUser0123:madeUpStopPassword0123",
		"a password holding a single quote": "madeUpStopUser0123:madeUpStop'Password0123",
	} {
		t.Run(name, func(t *testing.T) {
			legionState(t)
			config, _ := workflowConfig(t, 13370, "\"https://"+credential+"@cache.example\": 1\n")

			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "stop", "--config", config}, &out, &errb)
			if want := "legion stop: unknown key at line "; code != 1 || !strings.HasPrefix(errb.String(), want) ||
				!strings.HasSuffix(errb.String(), ", whose name has no key's shape (lower-case letters, digits and _, from a letter, 40 at most, with no run of 8 hex digits, no run of 10 letters and digits that holds a digit and no run of 16 letters and digits)\n") {
				t.Fatalf("legion stop = %d, stderr %q, want 1 and the unknown key named by its line", code, errb.String())
			}
			for i := 0; i+10 <= len(credential); i++ {
				if strings.Contains(errb.String(), credential[i:i+10]) {
					t.Fatalf("stderr %q holds %q of the URL's userinfo", errb.String(), credential[i:i+10])
				}
			}
		})
	}
}

// The operator's commands print the loader's refusal of `--config` as `legion start` does
// (printRefusal), and a URL pasted where a key goes, a made-up user name and password in its
// userinfo, is named by its line alone: `legion state --config` here.
func TestOperatorCommandsPrintTheLoadersRefusalWithoutURLUserinfo(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	const credential = "madeUpStateUser0123:madeUpStatePassword0123"
	legionState(t)
	config, _ := workflowConfig(t, 13370, "\"https://"+credential+"@cache.example\": 1\n")

	var out, errb bytes.Buffer
	code := run(context.Background(), []string{"legion", "state", "--config", config}, &out, &errb)
	if want := "legion state: unknown key at line "; code != 1 || !strings.HasPrefix(errb.String(), want) {
		t.Fatalf("legion state = %d, stderr %q, want 1 and the unknown key named by its line", code, errb.String())
	}
	for i := 0; i+10 <= len(credential); i++ {
		if strings.Contains(errb.String(), credential[i:i+10]) {
			t.Fatalf("stderr %q holds %q of the URL's userinfo", errb.String(), credential[i:i+10])
		}
	}
}

// An operator reading plain `legion state` during a Dispatch outage is told how many status writes
// wait and why the oldest has not landed: the count, the oldest's issue, its attempts, its next
// attempt and its last error, on one line. With none waiting the line says so.
//
// The daemon serves a pending write only beside its issue's record (projection's Project), so the
// state carries both records, each in the phase whose status its write carries
// (workflow.PhaseStatus). It carries no admission block: the line reads none, and LEGION-208, at
// testing, holds a slot (record.PhaseKeepsSlot), which an empty `active` would deny.
func TestPlainStateSummarizesThePendingStatusWrites(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":{"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"testing","status":"testing"},` +
		`"LEGION-209":{"key":"LEGION-209","generation":1,"phase":"retro","status":"retro"}}`
	for _, tc := range []struct {
		name, pending, want string
	}{
		{
			name: "two waiting",
			pending: `[{"issue":"LEGION-208","payload":{"status":"testing"},"attempts":3,"nextAt":"2026-09-23T00:01:04Z","lastError":"Dispatch unavailable"},` +
				`{"issue":"LEGION-209","payload":{"status":"retro"},"attempts":0,"nextAt":"2026-09-23T00:00:30Z"}]`,
			want: "pending Dispatch status writes: 2; the oldest, for LEGION-208, has failed 3 attempts, next at 2026-09-23T00:01:04Z: Dispatch unavailable\n",
		},
		{
			name:    "oldest not yet attempted",
			pending: `[{"issue":"LEGION-209","payload":{"status":"retro"},"attempts":0,"nextAt":"2026-09-23T00:00:30Z"}]`,
			want:    "pending Dispatch status writes: 1; the oldest, for LEGION-209, has not run yet, next at 2026-09-23T00:00:30Z\n",
		},
		{name: "none", pending: `[]`, want: "pending Dispatch status writes: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"pendingStatusWrites":` + tc.pending + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told how many lifecycle rows wait behind their
// issues' running ones and which has waited longest: its kind, id, issue, wait and the row it waits
// on, on one line. With none held the line says so.
//
// The daemon lists held rows by next_at and then id (record.Store.HeldRows) and measures each
// one's wait from its next_at (projection's Project), so no row has waited longer than the one
// before it. LEGION-208's start waits behind a lifecycle row of its own that is running.
// LEGION-209's rows are its tree's close (workflow's lingerExpired), which writes each role's
// tree_close before the issue's workspace_remove, at one moment. The state carries both records
// and no admission block: the line reads none, and LEGION-208, at implementing, holds a slot.
func TestPlainStateSummarizesTheHeldLifecycleRows(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":{"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"implementing","status":"in_progress"},` +
		`"LEGION-209":{"key":"LEGION-209","generation":1,"phase":"done","status":"done"}},"pendingStatusWrites":[]`
	for _, tc := range []struct {
		name, held, want string
	}{
		{
			name: "one",
			held: `[{"id":802,"kind":"supervise","issue":"LEGION-208","waitedSeconds":150,"waitsOn":801}]`,
			want: "held lifecycle rows: 1; the longest waiting, supervise row 802 of LEGION-208, has waited 2m30s behind row 801\n",
		},
		{
			// The store's order puts the longest waiting first, and of two that waited as long,
			// the one with the lower id.
			name: "several, the longest waiting first",
			held: `[{"id":811,"kind":"supervise","issue":"LEGION-209","waitedSeconds":3725,"waitsOn":810},` +
				`{"id":812,"kind":"workspace_remove","issue":"LEGION-209","waitedSeconds":3725,"waitsOn":810},` +
				`{"id":802,"kind":"supervise","issue":"LEGION-208","waitedSeconds":150,"waitsOn":801}]`,
			want: "held lifecycle rows: 3; the longest waiting, supervise row 811 of LEGION-209, has waited 1h2m5s behind row 810\n",
		},
		{name: "none", held: `[]`, want: "held lifecycle rows: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"heldOutboxRows":` + tc.held + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told which agents are in a tool call right now:
// each by issue and role with the call its stream named and when that call started, read from
// each claim view's `step`. A call whose end the daemon received is over, so the claim that made
// it is in none; with no agent in a call the line says so. Only a working claim's agent is in a
// turn: a retired or suspended claim keeps the step it was last in on its record, on purpose, so
// a call open there is no agent in a call, and the line names only the working claims.
func TestPlainStateSummarizesTheAgentsInAToolCall(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads the claims alone, and an issue at implementing holds a
	// slot (record.PhaseKeepsSlot), which an empty `active` would deny.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// The architect's call ended; the implementer's has a start and no end, which is the shape a
	// turn that stopped moving leaves behind.
	open := `"step":{"at":"2026-09-23T01:14:00Z","turnStartedAt":"2026-09-23T01:10:00Z","tool":"bash",` +
		`"callId":"toolu_impl_3","argsBytes":128,"argsHash":"9b2e45c0d1f8a673","startedAt":"2026-09-23T01:14:00Z"}`
	ended := `"step":{"at":"2026-09-23T01:12:00Z","turnStartedAt":"2026-09-23T01:10:00Z","tool":"read",` +
		`"callId":"toolu_arch_2","argsBytes":74,"argsHash":"3f7c1a9d62b40e58","startedAt":"2026-09-23T01:11:00Z","endedAt":"2026-09-23T01:12:00Z"}`
	// claim is one claim view in a state with a step; issue is LEGION-208 with its architect's
	// claim and, unless implementer is empty, an implementer's claim on its first round. Each row
	// below names only its claims' states and steps.
	claim := func(session, state, step string) string {
		return `{"session":"` + session + `","state":"` + state + `","pluginContract":0,` + step + `}`
	}
	issue := func(architect, implementer string) string {
		workers := `{}`
		if implementer != "" {
			workers = `{"implementer":{"claim":` + implementer + `,"rounds":1}}`
		}
		return `{"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"implementing","status":"in_progress",` +
			`"architect":` + architect + `,"workers":` + workers + `}}`
	}
	stepping := issue(claim("ses_a", "working", ended), claim("ses_i", "working", open))
	idle := issue(claim("ses_a", "working", ended), "")
	// The architect's claim is retired and the implementer's working, each with a call that has a
	// start and no end: the retired claim's call is the one its record kept, not an agent in one.
	openArchitect := `"step":{"at":"2026-09-22T18:40:00Z","turnStartedAt":"2026-09-22T18:30:00Z","tool":"edit",` +
		`"callId":"toolu_arch_7","argsBytes":96,"argsHash":"5d0e8a1c7b3f2946","startedAt":"2026-09-22T18:40:00Z"}`
	retiredBeside := issue(claim("ses_a", "retired", openArchitect), claim("ses_i", "working", open))
	noneWorking := issue(claim("ses_a", "retired", openArchitect), claim("ses_i", "suspended", open))
	for _, tc := range []struct {
		name, issues, want string
	}{
		{
			name:   "one agent in a call, one whose call ended",
			issues: stepping,
			want:   "agents in a tool call: 1 — LEGION-208 implementer \"bash toolu_impl_3 since 2026-09-23T01:14:00Z\"\n",
		},
		{
			name:   "a working claim in a call beside a retired claim whose record keeps one",
			issues: retiredBeside,
			want:   "agents in a tool call: 1 — LEGION-208 implementer \"bash toolu_impl_3 since 2026-09-23T01:14:00Z\"\n",
		},
		{
			name:   "open calls only on retired and suspended claims",
			issues: noneWorking,
			want:   "agents in a tool call: none\n",
		},
		{name: "every call ended", issues: idle, want: "agents in a tool call: none\n"},
		{name: "no issues", issues: `{}`, want: "agents in a tool call: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told how many production checks are open and the
// oldest: its issue, pull request and merge commit, the role working it, the look it is on with
// what woke it and when, and when its next look is due — read from each issue record's `check`,
// which the daemon serves for an open check and leaves out once it closes. The role tells a check
// opened before this release, which carries the implementer and a wake the daemon no longer reads
// (LEGION-208's), from one the project's `production_check` opened for the tester (LEGION-209's).
// `nextWakeAt` is whichever names that look, the time the checking agent asked for (LEGION-209's,
// inside its bound) or the check's bound where no agent's time stands (LEGION-208's). An agent's
// time stands only between looks, since a look's start clears it (workflow's startLook), so
// LEGION-209's look 1 is closed. With none open the line says so.
func TestPlainStateSummarizesTheOpenProductionChecks(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"admission":{"cap":2,"active":[],"waiting":[]},"pendingStatusWrites":[]`
	closed := `"LEGION-207":{"key":"LEGION-207","generation":1,"phase":"done","status":"done"}`
	oldest := `"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"done","status":"done","check":{"repo":"sjawhar/legion","pullRequest":1301,` +
		`"mergeCommit":"a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0","openedAt":"2026-10-19T09:00:00Z","role":"implementer","looks":2,"lookOpen":false,` +
		`"lastWake":{"kind":"issue.deployed","detail":"run 77 completed 2026-10-19T10:00:00Z","at":"2026-10-19T10:00:05Z"},"nextWakeAt":"2026-11-02T09:00:00Z","last":false}}`
	newer := `"LEGION-209":{"key":"LEGION-209","generation":1,"phase":"done","status":"done","check":{"repo":"sjawhar/legion","pullRequest":1302,` +
		`"mergeCommit":"b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1","openedAt":"2026-10-19T11:00:00Z","role":"tester","looks":1,"lookOpen":false,` +
		`"lastWake":{"kind":"merge","detail":"b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1","at":"2026-10-19T11:00:00Z"},"nextWakeAt":"2026-10-20T11:00:00Z","last":false}}`
	for _, tc := range []struct {
		name, issues, want string
	}{
		{
			name:   "two open, the oldest not the first listed",
			issues: `{` + newer + `,` + closed + `,` + oldest + `}`,
			want:   "open production checks: 2; the oldest, LEGION-208 #1301 at a1b2c3d, worked by the implementer, look 2 woken by issue.deployed at 2026-10-19T10:00:05Z, next look 2026-11-02T09:00:00Z\n",
		},
		{
			name:   "one open",
			issues: `{` + closed + `,` + newer + `}`,
			want:   "open production checks: 1; the oldest, LEGION-209 #1302 at b2c3d4e, worked by the tester, look 1 woken by merge at 2026-10-19T11:00:00Z, next look 2026-10-20T11:00:00Z\n",
		},
		{name: "none open", issues: `{` + closed + `}`, want: "open production checks: none\n"},
		{name: "no issues", issues: `{}`, want: "open production checks: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

func TestTheStateLineCountsEachOpenCheckOfAnIssue(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (legionState).
	legionState(t)
	first := `{"pullRequest":1301,"mergeCommit":"a1b2c3d4","openedAt":"2026-10-19T09:00:00Z","role":"tester","looks":1}`
	second := `{"pullRequest":1302,"mergeCommit":"b2c3d4e5","openedAt":"2026-10-19T12:00:00Z","role":"tester","looks":1}`
	for _, tc := range []struct{ name, list, want string }{
		{"current daemon", `,"productionChecks":[` + first + `,` + second + `]`, "open production checks: 2; the oldest, LEGION-208 #1301 at a1b2c3d"},
		{"legacy daemon", "", "open production checks: 1; the oldest, LEGION-208 #1302 at b2c3d4e"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, `{"daemon":{"project":"LEGION"},"issues":{"LEGION-208":{"key":"LEGION-208","phase":"verifying","status":"testing","check":`+second+tc.list+`}}}`)
			}))
			defer server.Close()
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")
			var out, errb bytes.Buffer
			if code := run(t.Context(), []string{"legion", "state"}, &out, &errb); code != 0 || !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state = %d, %q, %q; want line starting with %q", code, out.String(), errb.String(), tc.want)
			}
		})
	}
}

// Plain `legion state` names the oldest head's merge wait by what its record holds:
//   - a merge state and a read time -> `GitHub said <state>, read <time>`
//   - a merge state and no read time -> `GitHub said <state>, read time not recorded`
//   - a read time and no merge state -> `read <time> with no merge state`
//   - no merge state and no read time -> `no read recorded for this head`
func TestPlainStateSummarizesTheMergeWaits(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads the issues alone, and an issue at reviewing or
	// implementing holds a slot (record.PhaseKeepsSlot), which an empty `active` would deny.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// Two waits holding a merge state and a read time: LEGION-208's `headUpdatedAt` is the day
	// before and its read an hour ago, LEGION-209's head time this morning and its read a minute
	// ago, so the older head is the one named although its read is the older too. Each pull
	// request view names the merge state its wait names, since the daemon reads both from one
	// column of the record (projection's Project and mergeWaitView).
	oldest := `"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"acme/widgets","number":1301,"head":"a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0","state":"open","mergeState":"behind","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0","mergeState":"behind","stateReadAt":"2026-10-19T09:00:00Z",` +
		`"headUpdatedAt":"2026-10-18T14:00:00Z","checkRuns":2,"toldHead":"a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0","toldState":"behind"}}`
	newer := `"LEGION-209":{"key":"LEGION-209","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"acme/widgets","number":1302,"head":"b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1","state":"open","mergeState":"behind","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1","mergeState":"behind","stateReadAt":"2026-10-19T09:59:00Z",` +
		`"headUpdatedAt":"2026-10-19T08:00:00Z","checkRuns":4}}`
	// A wait holding no merge state, no read time and no `headUpdatedAt`, which sorts it behind
	// every wait that holds one.
	noStateNoStamp := `"LEGION-210":{"key":"LEGION-210","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"zeta/tools","number":642,"head":"c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2","state":"open","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"c3d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2","checkRuns":0}}`
	// The same, on a second issue: with neither wait holding a head time the issue key decides,
	// so LEGION-210 is named over LEGION-211.
	alsoNoStateNoStamp := `"LEGION-211":{"key":"LEGION-211","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"zeta/tools","number":643,"head":"d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3","state":"open","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"d4e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3","checkRuns":0}}`
	// A wait holding `draft` and no read time, whose `headUpdatedAt` stands before LEGION-208's,
	// so it is the oldest head. A `blocked`, MERGEABLE head whose own runs have all concluded and
	// on which no review request is open would carry no wait: that answer ends the round
	// (classify.RoundWaitsOnMergeState).
	stateNoStamp := `"LEGION-212":{"key":"LEGION-212","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"zeta/tools","number":644,"head":"e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3d4","state":"open","mergeState":"draft","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"e5f6a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3d4","mergeState":"draft",` +
		`"headUpdatedAt":"2026-10-17T10:00:00Z","checkRuns":1}}`
	// A wait holding a read time and no merge state, whose `headUpdatedAt` stands before
	// LEGION-208's, so it is the oldest head.
	stampNoState := `"LEGION-214":{"key":"LEGION-214","generation":1,"phase":"reviewing","status":"needs_review",` +
		`"pullRequest":{"repo":"zeta/tools","number":646,"head":"a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6","state":"open","reviewDecision":"approved"},` +
		`"mergeWait":{"waitsOn":"a7b8c9d0a1b2c3d4e5f6a7b8c9d0a1b2c3d4e5f6","stateReadAt":"2026-10-19T09:30:00Z",` +
		`"headUpdatedAt":"2026-10-18T12:00:00Z","checkRuns":1}}`
	// An issue whose record holds no `mergeWait`.
	working := `"LEGION-207":{"key":"LEGION-207","generation":1,"phase":"implementing","status":"in_progress"}`
	for _, tc := range []struct {
		name, issues, want string
	}{
		{
			name:   "two waiting, the oldest head not the first listed",
			issues: `{` + newer + `,` + working + `,` + oldest + `}`,
			want:   "merge waits: 2; the oldest head, LEGION-208 #1301, head a1b2c3d, GitHub said behind, read 2026-10-19T09:00:00Z\n",
		},
		{
			name:   "one waiting with a merge state and a read time names the state and the read",
			issues: `{` + working + `,` + newer + `}`,
			want:   "merge waits: 1; the oldest head, LEGION-209 #1302, head b2c3d4e, GitHub said behind, read 2026-10-19T09:59:00Z\n",
		},
		{
			name:   "a wait with no head time sorts behind one that has one",
			issues: `{` + noStateNoStamp + `,` + oldest + `}`,
			want:   "merge waits: 2; the oldest head, LEGION-208 #1301, head a1b2c3d, GitHub said behind, read 2026-10-19T09:00:00Z\n",
		},
		{
			name:   "one waiting with no merge state and no read time says no read is recorded for its head",
			issues: `{` + noStateNoStamp + `}`,
			want:   "merge waits: 1; the oldest head, LEGION-210 #642, head c3d4e5f, no read recorded for this head\n",
		},
		{
			name:   "no wait holds a head time, so the issue key decides",
			issues: `{` + alsoNoStateNoStamp + `,` + noStateNoStamp + `}`,
			want:   "merge waits: 2; the oldest head, LEGION-210 #642, head c3d4e5f, no read recorded for this head\n",
		},
		{
			name:   "a merge state with no read time says the read time is not recorded",
			issues: `{` + oldest + `,` + stateNoStamp + `,` + noStateNoStamp + `}`,
			want:   "merge waits: 3; the oldest head, LEGION-212 #644, head e5f6a7b, GitHub said draft, read time not recorded\n",
		},
		{
			name:   "a read time with no merge state names the read and says it carried no merge state",
			issues: `{` + oldest + `,` + stampNoState + `}`,
			want:   "merge waits: 2; the oldest head, LEGION-214 #646, head a7b8c9d, read 2026-10-19T09:30:00Z with no merge state\n",
		},
		{name: "none waiting", issues: `{` + working + `}`, want: "merge waits: none\n"},
		{name: "no issues", issues: `{}`, want: "merge waits: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told which roots wait on a person, how many of them
// a person answered and the daemon's own published waiting line still names, and each by key with
// what it waits on: such a root keeps its slot while it waits (record.PhaseKeepsSlot), so `active`
// alone does not say what it waits for. The state carries no admission block, since the line
// reads the issues alone and each root here would stand in `active`.
func TestPlainStateNamesTheRootsWaitingOnAPerson(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	gate := `"LEGION-210":{"key":"LEGION-210","generation":1,"phase":"awaiting_person","status":"in_progress",` +
		`"waitingOn":{"kind":"gate","gateVersion":3,"artifactId":"spec-210","since":"2026-10-25T10:00:00Z"}}`
	asked := `"LEGION-211":{"key":"LEGION-211","generation":1,"phase":"awaiting_person","status":"in_progress",` +
		`"waitingLine":{"place":1,"length":1},` +
		`"waitingOn":{"kind":"ask","ask":"ask-7","since":"2026-10-25T11:00:00Z","answeredAt":"2026-10-25T12:00:00Z","answeredBy":"reply"}}`
	for _, tc := range []struct {
		name, issues, want string
	}{
		{
			name:   "two waiting, one answered",
			issues: `{` + asked + `,` + gate + `}`,
			want: "roots waiting on a person: 2, 1 answered and standing in the admission line — LEGION-210 waits on spec version 3 of spec-210, unanswered; " +
				"LEGION-211 waits on ask ask-7, answered at 2026-10-25T12:00:00Z (reply)\n",
		},
		{
			name:   "one unanswered",
			issues: `{` + gate + `}`,
			want:   "roots waiting on a person: 1, 0 answered and standing in the admission line — LEGION-210 waits on spec version 3 of spec-210, unanswered\n",
		},
		{name: "none", issues: `{}`, want: "roots waiting on a person: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// The `roots waiting on a person` line counts the answered roots the daemon's own published
// waiting line still names (api.WaitingLineView), not every answered one: record.Waiting puts
// every answered root in that line whatever its design gate says, until the pass that resumes
// it, so what the count leaves out is a root of another Dispatch project, whose line this
// daemon does not build, and every root at all against a daemon below contract 58, which
// serves no place. 0 is the true answer for a caller that cannot see the line.
//
// The operator's guide prints this line as its sample, with the `P0:` line under `admission:`, and
// says what the count is, so the sample is built here from the state the guide describes and read
// back out of awaiting_summary_extract.txt, the copy of those lines committed beside this package.
// It is read there and never in the guide itself: a test that reads the guide puts the guide in
// this job's filter — a declared read applies to every compiled source file of a run — and a
// documentation edit would then start the whole daemon Go lane. What holds the copy to the guide
// is internal/textcheck's TestTheAwaitingSummaryExtractIsTheGuidesWaitingLineSample, in the job
// whose subject is a file's words (INFRA-1413). That the guide also names the words of the wait
// itself is one rule held in one place, workflow's TestTheShippedWordsNameTheWaitingLineBand,
// which reads each out of the source that declares it. (INFRA-1100.)
func TestTheShippedWordsNameTheWaitingLineCount(t *testing.T) {
	t.Parallel()
	answered := time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	const (
		gateWait   = "LEGION-210 waits on spec version 3 of spec-210, unanswered"
		askWait    = "LEGION-211 waits on ask ask-7, answered at 2026-10-25T12:00:00Z (reply)"
		unanswered = "roots waiting on a person: 2, 0 answered and standing in the admission line — "
	)
	waiting := api.Issue{WaitingOn: &api.WaitingOnView{Kind: "gate", GateVersion: 3, ArtifactID: "spec-210"}}
	resumed := api.Issue{WaitingOn: &api.WaitingOnView{Kind: "ask", Ask: "ask-7", AnsweredAt: &answered, AnsweredBy: "reply"}}
	standing := resumed
	standing.WaitingLine = &api.WaitingLineView{Place: 2, Length: 3}
	for _, tc := range []struct {
		name   string
		issues map[string]api.Issue
		want   string
	}{
		{
			name:   "an answered root standing in the line",
			issues: map[string]api.Issue{"LEGION-210": waiting, "LEGION-211": standing},
			want:   "roots waiting on a person: 2, 1 answered and standing in the admission line — " + gateWait + "; " + askWait,
		},
		{
			name:   "an answered root the line does not name",
			issues: map[string]api.Issue{"LEGION-210": waiting, "LEGION-211": resumed},
			want:   unanswered + gateWait + "; " + askWait,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := awaitingSummary(tc.issues); got != tc.want {
				t.Fatalf("awaitingSummary = %q, want %q", got, tc.want)
			}
		})
	}

	const extract = "awaiting_summary_extract.txt"
	body, err := os.ReadFile(extract)
	if err != nil {
		t.Fatalf("read %s: %v", extract, err)
	}
	// The header is the run of `#` lines the copy opens with; what stands under it is the guide's
	// own bytes, indentation included.
	quoted := string(body)
	for strings.HasPrefix(quoted, "#") {
		_, quoted, _ = strings.Cut(quoted, "\n")
	}
	quoted = strings.TrimLeft(quoted, "\n")
	sample := awaitingSummary(map[string]api.Issue{"WIDGETS-9": {WaitingOn: &api.WaitingOnView{Kind: "ask", Ask: "7f3c2a10"}}})
	if !strings.Contains(quoted, sample) {
		t.Errorf("%s does not carry %q, the line the guide's `legion state` sample prints for a "+
			"state with one unanswered root", extract, sample)
	}
	// The `P0:` line the sample prints under `admission:` for the same state: three issues hold a
	// slot under a cap of 4, none of them P0, and no P0 bound stands in legion.yaml or was set
	// while the daemon runs.
	p0Line := p0AdmissionLine(api.Admission{Cap: 4, Active: []string{"WIDGETS-11", "WIDGETS-12", "WIDGETS-13"},
		P0Holders: new(0), P0Bound: &api.P0BoundView{}})
	if !strings.Contains(quoted, p0Line) {
		t.Errorf("%s does not carry %q, the line the guide's `legion state` sample prints for three "+
			"holders of a slot, none of them P0, and no P0 bound", extract, p0Line)
	}
}

// The operator's guide prints the waiting-line block as its sample, so the block is built here
// from the state the guide describes and read back out of waiting_line_block_extract.txt, the
// copy of the guide's two passages committed beside this package: the header with the count,
// one member of each part with its key, its place, its part and the daemon's sentence, and the
// two lines the block takes instead — nothing waiting, and a daemon that served this caller no
// sentence at all. A reader of the guide meets all four.
//
// They are read there and never in the guide itself: a test that reads the guide puts the guide
// in this job's filter — a declared read applies to every compiled source file of a run — and a
// documentation edit would then start the whole daemon Go lane. What holds the copy to the
// guide is internal/textcheck's TestTheWaitingLineBlockExtractIsTheGuidesWaitingLineBlock, in
// the job whose subject is a file's words (INFRA-1413). That copy is its own file rather than
// more lines of awaiting_summary_extract.txt, which quotes the same sample, because the guide
// keeps these two passages thirty lines apart and one quotation of one contiguous passage
// cannot hold both; its header says the rest.
//
// The sentences are written here rather than read from the render, which is another package's
// and unexported (projection's waitingLineReason, held to R5's words by that package's own
// WaitingLineReason test), so a change to either side is read here as the change it is. What
// this test holds is the shape the command prints around them: a guide that says the block
// names the key, the place and the part, while the command prints something else, is the defect
// it exists to catch. (INFRA-2554.)
func TestTheShippedWordsNameTheWaitingLineBlock(t *testing.T) {
	t.Parallel()
	const (
		returned = "Its work came back at 2026-10-03T09:58:11Z. It waits at P1, its own priority. It is 1st of 1 issue at P1 whose work came back," +
			" and it takes the free slots before the issues at P1 that have not started."
		starting = "It has not started. It waits at P1, its own priority. It is 1st of 1 issue at P1 that has not started, in Dispatch's delivery rank," +
			" and 1 issue at P1 whose work came back stands ahead of all of them."
	)
	waiting := []string{"WIDGETS-14", "WIDGETS-15"}
	issues := map[string]api.Issue{
		"WIDGETS-14": waitingMember("WIDGETS-14", 1, len(waiting), "returned", returned),
		"WIDGETS-15": waitingMember("WIDGETS-15", 2, len(waiting), "starting", starting),
	}
	const extract = "waiting_line_block_extract.txt"
	body, err := os.ReadFile(extract)
	if err != nil {
		t.Fatalf("read %s: %v", extract, err)
	}
	// The header is the run of `#` lines the copy opens with; what stands under it is the
	// guide's own bytes, each passage under the `# <path>` line that names it.
	quoted := string(body)
	for strings.HasPrefix(quoted, "#") {
		_, quoted, _ = strings.Cut(quoted, "\n")
	}
	// A member of `waiting` whose issue carries no view at all, which is the body a daemon below
	// the contract that added the sentence serves: the block says so on one line.
	noReasons := waitingLineLines(waiting[:1], map[string]api.Issue{})
	printed := append(waitingLineLines(waiting, issues), append(waitingLineLines(nil, nil), noReasons...)...)
	for _, line := range printed {
		if !strings.Contains(quoted, line) {
			t.Errorf("%s does not carry %q, a line the guide's waiting-line block prints", extract, line)
		}
	}
}

// An operator reading plain `legion state` is told, for each experiment the deployment declares,
// how many issues hold each of its arms: one line per experiment, in the order the settings name
// them, which is the project's file's order, and `none` after the name of an experiment no issue
// holds. It counts issues rather than trees because the state shows every draw on the issues it
// applies to: each issue's `assignments` holds its tree's tree-unit rows and its own issue-unit
// rows (internal/projection's assignmentViews), so one count serves an experiment of either unit.
// A count of trees would fit a tree experiment alone, and even there it would not count draws: a
// child handed over as a tree of its own becomes the root of its own tree and carries its old
// tree's tree-unit rows verbatim (record.Postgres.CarryAssignments), so two trees hold one draw.
// The lines name no issue: the keys stay in `--json`, where a line per issue would print hundreds
// on a live deployment.
func TestPlainStateCountsTheIssuesInEachDeclaredExperimentsArms(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the lines read none, and an issue at implementing holds a slot
	// (record.PhaseKeepsSlot), which an empty `active` would deny.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// The settings as the daemon serves them: the project's own experiments, in the file's
	// order, which is the order the lines take — `plan-length` is declared first and printed
	// first, though `memory` sorts before it.
	settings := func(declared string) string {
		return `,"settings":{"projects":{"LEGION":{"experiments":[` + declared + `]}}}`
	}
	const planLength = `{"name":"plan-length","mode":"random","unit":"issue","variants":[{"name":"short","weight":1,"config_files":[]},{"name":"long","weight":1,"config_files":[]}]}`
	const memory = `{"name":"memory","mode":"random","unit":"tree","variants":[{"name":"memory","weight":1,"config_files":[]},{"name":"none","weight":1,"config_files":[]}]}`
	// Each issue shows the status its phase writes (workflow.PhaseStatus): done for a done one,
	// and in_progress for the rest, which planning and implementing write and admitted keeps.
	issue := func(key, phase string, assignments ...string) string {
		status := "in_progress"
		if phase == "done" {
			status = "done"
		}
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"` + phase + `","status":"` + status + `"` +
			`,"assignments":[` + strings.Join(assignments, ",") + `]}`
	}
	drawn := func(experiment, variant string) string {
		return `{"experiment":"` + experiment + `","variant":"` + variant + `","mode":"random","drawnAt":"2026-10-25T10:00:00Z"}`
	}
	// A drawn root and a child of its tree, which carries the tree's memory arm and an arm of
	// the issue experiment drawn for itself.
	root := issue("LEGION-208", "implementing", drawn("memory", "memory"), drawn("plan-length", "short"))
	child := issue("LEGION-209", "admitted", drawn("memory", "memory"), drawn("plan-length", "long"))
	// A tree of its own, handed over from that one: its memory draw is the old tree's verbatim,
	// so it counts as one more issue under the same arm, and its hand-over settled it at no arm
	// of the issue experiment, a row that records no draw and is counted in nothing.
	handedOver := issue("LEGION-210", "planning", drawn("memory", "memory"),
		`{"experiment":"plan-length","variant":"","mode":""}`)
	// A second tree the same mode drew the other way, and a tree first opened before any
	// experiment existed, which carries no answer and is counted in nothing.
	second := issue("LEGION-300", "done", drawn("memory", "none"))
	undrawn := `"LEGION-500":{"key":"LEGION-500","generation":1,"phase":"implementing","status":"in_progress"}`
	for _, tc := range []struct {
		name, declared, issues, want string
	}{
		{
			name:     "two experiments, each drawn for, in the settings' order",
			declared: planLength + "," + memory,
			issues:   `{` + root + `,` + child + `,` + handedOver + `,` + second + `,` + undrawn + `}`,
			want: "plan-length: 2 issues — 1 long (random), 1 short (random)\n" +
				"memory: 4 issues — 3 memory (random), 1 none (random)\n",
		},
		{
			// Two experiments declared and an answer held for one: two lines, not one.
			name:     "an experiment no issue holds",
			declared: planLength + "," + memory,
			issues:   `{` + issue("LEGION-208", "implementing", drawn("memory", "memory")) + `}`,
			want:     "plan-length: none\nmemory: 1 issue — 1 memory (random)\n",
		},
		{
			name:     "one experiment, a root and a child of its tree",
			declared: memory,
			issues:   `{` + root + `,` + child + `}`,
			want:     "memory: 2 issues — 2 memory (random)\n",
		},
		{name: "nothing drawn", declared: memory, issues: `{` + undrawn + `}`, want: "memory: none\n"},
		{name: "no issues", declared: memory, issues: `{}`, want: "memory: none\n"},
		// A deployment whose settings name no experiment of its own still declares the memory
		// experiment, at mode off, and reads its line.
		{name: "no experiment declared", declared: "", issues: `{` + undrawn + `}`, want: "memory: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + settings(tc.declared) + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the lines %q", out.String(), tc.want)
			}
		})
	}
}

// The deployment that writes the `memory` block and declares no `experiments` key counts that
// block's arms like any other experiment: the block is the experiment named `memory`
// (config.Project.ExperimentsDeclared), and the settings carry it under `memory` rather than in
// `experiments`, which stays `[]`. Reading the `experiments` key alone would print
// `experiments: none` over a deployment every issue of which holds a memory assignment. The line
// is the one this deployment read before any experiment was declared: each arm with the mode it
// was drawn under, and a tree drawn at mode off, which holds the empty arm, as `none (off)`.
func TestPlainStateCountsTheMemoryBlocksArmsWithNoExperimentsKey(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads none, and an issue at implementing holds a slot.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	drawn := func(variant, mode string) string {
		return `{"experiment":"memory","variant":"` + variant + `","mode":"` + mode + `","drawnAt":"2026-10-25T10:00:00Z"}`
	}
	issue := func(key, variant, mode string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"implementing","status":"in_progress"` +
			`,"assignments":[` + drawn(variant, mode) + `]}`
	}
	issues := `{` + issue("LEGION-208", "memory", "random") + `,` + issue("LEGION-209", "memory", "random") + `,` +
		issue("LEGION-210", "memory", "random") + `,` + issue("LEGION-300", "none", "random") + `,` +
		issue("LEGION-400", "", "off") + `}`
	// The settings as the daemon serves them for such a project: the block as the file writes it,
	// and an empty `experiments`.
	settings := `,"settings":{"projects":{"LEGION":{"memory":{"mode":"random",` +
		`"config_files":["/etc/legion-operator/memory.yml"]},"experiments":[]}}}`
	served := "{" + daemon + `,"issues":` + issues + settings + "}"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state = %d, stderr %q", code, errb.String())
	}
	const want = "memory: 5 issues — 3 memory (random), 1 none (off), 1 none (random)\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("legion state printed %q, want the line %q", out.String(), want)
	}
	if strings.Contains(out.String(), "experiments: none") {
		t.Fatalf("legion state printed %q, want no `experiments: none`: the block declares an experiment", out.String())
	}
}

// `legion state` in a pane names the daemon LEGION_DAEMON_URL names without its userinfo, a made-up
// password holding a "'" included, as the URL rule writes it (redact.URL and redact.RequestError,
// read from the rule, never written out here), in its first line when the daemon answers and in
// its refusal when the daemon cannot be reached.
func TestStateNamesTheDaemonWithoutLEGIONDAEMONURLsUserinfo(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	const credential = "madeUpStateUser0123:madeUpState'Password0123"
	served := `{"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"admission":{"cap":2,"active":[],"waiting":[]},"issues":{}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	holdsNone := func(t *testing.T, text string) {
		t.Helper()
		for i := 0; i+10 <= len(credential); i++ {
			if strings.Contains(text, credential[i:i+10]) {
				t.Fatalf("legion state printed %q, which holds %q of LEGION_DAEMON_URL's userinfo", text, credential[i:i+10])
			}
		}
	}
	answering := strings.Replace(server.URL, "http://", "http://"+credential+"@", 1)
	const unreachable = "http://" + credential + "@127.0.0.1:1"
	for name, tc := range map[string]struct {
		url, want string
		code      int
	}{
		"a daemon that answers":         {answering, "legion LEGION on " + redact.URL(answering) + " — ", 0},
		"a daemon that does not answer": {unreachable, "legion state: read " + redact.URL(unreachable+"/legion/v1/state") + ": ", 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", tc.url)
			t.Setenv("LEGION_ISSUE", "")
			var out, errb bytes.Buffer
			code := run(context.Background(), []string{"legion", "state"}, &out, &errb)
			if code != tc.code || !strings.Contains(out.String()+errb.String(), tc.want) {
				t.Fatalf("legion state = %d, stdout %q, stderr %q; want %d and %q", code, out.String(), errb.String(), tc.code, tc.want)
			}
			holdsNone(t, out.String()+errb.String())
		})
	}
}

// A LEGION_DAEMON_URL whose password holds a "/" parses as a host with a port that is the
// password's head, which url.Parse's error quotes (`invalid port ":<head>"`): `legion state` refuses
// it in plain words, and `legion claims list`, an operator command, names an unreachable daemon
// through redact.URL (read from the rule, never written out here), holding no part of a made-up
// token written as the user.
func TestTheOperatorCommandsNameLEGIONDAEMONURLWithoutItsCredential(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	t.Run("an address that does not parse", func(t *testing.T) {
		const head = "madeUpStateHead0123"
		t.Chdir(t.TempDir())
		t.Setenv("LEGION_DAEMON_URL", "http://legion:"+head+"/tail@127.0.0.1:1")
		t.Setenv("LEGION_ISSUE", "")
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "state"}, &out, &errb)
		if want := "legion state: read the daemon: its address does not parse as a URL\n"; code != 1 || errb.String() != want {
			t.Fatalf("legion state = %d, stderr %q; want 1 and %q", code, errb.String(), want)
		}
	})
	t.Run("an operator command", func(t *testing.T) {
		const token = "madeUpClaimsToken0123"
		t.Chdir(t.TempDir())
		dir := t.TempDir()
		bearer := filepath.Join(dir, "operator-token")
		if err := os.WriteFile(bearer, []byte("operator-bearer\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		daemonURL := "http://" + token + "@127.0.0.1:1"
		t.Setenv("LEGION_DAEMON_URL", daemonURL)
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "claims", "list", "--operator-token-file", bearer}, &out, &errb)
		if code != 1 || !strings.Contains(errb.String(), redact.URL(daemonURL+claimsRoute)) || strings.Contains(errb.String(), token[:10]) {
			t.Fatalf("legion claims list = %d, stderr %q; want 1, the daemon named by the mark, and no part of the token", code, errb.String())
		}
	})
	t.Run("a password holding an @", func(t *testing.T) {
		// The password's tail after its unencoded "@" is read as the host, which the resolver's
		// error names: the host is written as the mark. The password is made up.
		const head, tail = "madeUpHead0123", "madeUpTail0123.invalid"
		t.Chdir(t.TempDir())
		bearer := filepath.Join(t.TempDir(), "operator-token")
		if err := os.WriteFile(bearer, []byte("operator-bearer\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		userinfo := "legion:" + head + "@"
		daemonURL := "http://" + userinfo + tail
		t.Setenv("LEGION_DAEMON_URL", daemonURL)
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "claims", "list", "--operator-token-file", bearer}, &out, &errb)
		if code != 1 || !strings.Contains(errb.String(), redact.URL(daemonURL+claimsRoute)) ||
			strings.Contains(errb.String(), head[:10]) || strings.Contains(errb.String(), tail[:10]) {
			t.Fatalf("legion claims list = %d, stderr %q; want 1, the daemon named by the mark, and no part of the password", code, errb.String())
		}
	})
	t.Run("a password holding an @ and a tail that is not ASCII", func(t *testing.T) {
		// The client dials the tail's ASCII form (`xn--…`, its ASCII letters kept, lower-cased),
		// which the resolver's error names: the error is not printed. The password is made up.
		const tail = "sswmadeuptail0123\u00f6rd.invalid"
		t.Chdir(t.TempDir())
		bearer := filepath.Join(t.TempDir(), "operator-token")
		if err := os.WriteFile(bearer, []byte("operator-bearer\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		userinfo := "legion:p" + "@"
		t.Setenv("LEGION_DAEMON_URL", "http://"+userinfo+tail)
		var out, errb bytes.Buffer
		code := run(context.Background(), []string{"legion", "claims", "list", "--operator-token-file", bearer}, &out, &errb)
		if lower := strings.ToLower(errb.String()); code != 1 || !strings.Contains(errb.String(), "(the request failed; its error is not printed") ||
			strings.Contains(lower, "madeuptail") || strings.Contains(lower, "xn--") {
			t.Fatalf("legion claims list = %d, stderr %q; want 1, the error not printed, and no part of the password", code, errb.String())
		}
	})
	// A daemon that answers its claims with a body that does not decode (a proxy's page, a daemon of
	// another release): `legion claims retry --failed` and `legion claims suspend` read the list as
	// `legion claims list` does, and name it through redact.URL, holding no part of a made-up
	// password in LEGION_DAEMON_URL.
	served := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, "{}")
			return
		}
		fmt.Fprint(w, "<html>not the claims</html>")
	}))
	t.Cleanup(served.Close)
	for name, args := range map[string][]string{
		"claims list":           {"list"},
		"claims retry --failed": {"retry", "--failed"},
		"claims suspend":        {"suspend", "--claim", "legion-demo-1-architect"},
	} {
		t.Run("an answer that does not decode/"+name, func(t *testing.T) {
			const secret = "madeUpClaimsPassword0123"
			t.Chdir(t.TempDir())
			bearer := filepath.Join(t.TempDir(), "operator-token")
			if err := os.WriteFile(bearer, []byte("operator-bearer\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			userinfo := "legion:" + secret + "@"
			daemonURL := strings.Replace(served.URL, "://", "://"+userinfo, 1)
			t.Setenv("LEGION_DAEMON_URL", daemonURL)
			var out, errb bytes.Buffer
			code := run(context.Background(), append(append([]string{"legion", "claims"}, args...), "--operator-token-file", bearer), &out, &errb)
			if code != 1 || !strings.Contains(errb.String(), "read the answer "+redact.URL(daemonURL+claimsRoute)+" served") ||
				strings.Contains(errb.String(), secret[:10]) {
				t.Fatalf("legion %s = %d, stderr %q; want 1, the list named by the mark, and no part of the password", name, code, errb.String())
			}
		})
	}
}

// The deployment that writes no `memory` block and declares no `experiments` key — the
// deployment this fleet runs — counts the memory arms its issues hold all the same: such a
// project declares the memory experiment at mode off (config.Project.ExperimentsDeclared), under
// which every tree it opens is drawn and recorded at no arm, so the settings carry neither key
// and the line is still the memory one, printing that empty arm as `none (off)` as it did before
// any experiment was declared. Printing `experiments: none` over it would drop a line every such
// deployment has read since before any experiment was declared.
func TestPlainStateCountsTheMemoryArmsOfAProjectThatWritesNoBlock(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads none, and an issue at implementing holds a slot.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// What such a project's trees hold: the empty arm an experiment at mode off draws, recorded
	// with the word `off` and the instant of the draw.
	issue := func(key string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"implementing","status":"in_progress"` +
			`,"assignments":[{"experiment":"memory","variant":"","mode":"off","drawnAt":"2026-10-25T10:00:00Z"}]}`
	}
	issues := `{` + issue("LEGION-208") + `,` + issue("LEGION-209") + `}`
	// The settings as the daemon serves them for such a project: no `memory` block at all, and an
	// empty `experiments`.
	settings := `,"settings":{"projects":{"LEGION":{"memory":{"config_files":[]},"experiments":[]}}}`
	served := "{" + daemon + `,"issues":` + issues + settings + "}"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state = %d, stderr %q", code, errb.String())
	}
	const want = "memory: 2 issues — 2 none (off)\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("legion state printed %q, want the line %q", out.String(), want)
	}
	if strings.Contains(out.String(), "experiments: none") {
		t.Fatalf("legion state printed %q, want no `experiments: none`: every project declares the memory experiment", out.String())
	}
}

// R5 holds the memory experiment's line to the count the memory line made before any experiment
// was declared, and that line counted only issues whose tree a draw had reached. A unit a
// hand-over settled at no arm (a carried child whose old tree held no draw) was in no count:
// a daemon without this change served it none of the three memory fields, and legion state left
// it out.
// The back-fill turns every such carried child into a settled row (variant, mode and instant all
// empty), so on a deployment that ran a release without this change those rows exist from the
// upgrade on, and the memory line must not start counting them. The want is the line a binary of
// legion-v20.8.1 (045ee0762538), a release without this change, printed for the same issues,
// measured by INFRA-2566's tester on 2026-11-13.
func TestPlainStateLeavesAMemoryUnitSettledAtNoArmOutOfTheMemoryLine(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads none, and an issue at implementing holds a slot.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	drawn := func(key, variant, mode string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"implementing","status":"in_progress"` +
			`,"assignments":[{"experiment":"memory","variant":"` + variant + `","mode":"` + mode + `","drawnAt":"2026-10-25T10:00:00Z"}]}`
	}
	// The settled row as the daemon serves it: no arm, no mode, no instant.
	settled := `"LEGION-500":{"key":"LEGION-500","generation":1,"phase":"implementing","status":"in_progress"` +
		`,"assignments":[{"experiment":"memory","variant":"","mode":""}]}`
	issues := `{` + drawn("LEGION-208", "memory", "on") + `,` + drawn("LEGION-209", "memory", "random") + `,` +
		drawn("LEGION-210", "memory", "random") + `,` + drawn("LEGION-300", "", "off") + `,` +
		drawn("LEGION-301", "none", "random") + `,` + settled + `}`
	settings := `,"settings":{"projects":{"LEGION":{"memory":{"mode":"random",` +
		`"config_files":["/etc/legion-operator/memory.yml"]},"experiments":[]}}}`
	served := "{" + daemon + `,"issues":` + issues + settings + "}"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state = %d, stderr %q", code, errb.String())
	}
	const want = "memory: 5 issues — 1 memory (on), 2 memory (random), 1 none (off), 1 none (random)\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("legion state printed %q, want the line %q, which the memory line printed before any experiment was declared", out.String(), want)
	}
}

// R6 holds the documented rollback, to a release without this change, to a deployment that keeps
// this `legion`: the daemon it then reads serves no `assignments` and no
// `settings.projects.<KEY>.experiments`, and every issue's draw is in its three memory fields,
// which every daemon from contract 49 serves.
// The memory line counts those fields where an issue carries no `assignments`, as `memorySummary`
// in legion-v20.13.0 (809208573a01), a release without this change, counted them, so the line is
// the one a `legion` without this change prints.
// Where an issue carries `assignments` the fields are not counted a second time.
func TestPlainStateCountsTheMemoryLineFromTheMemoryFieldsOfADaemonThatServesNoAssignments(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// No admission block: the line reads none, and an issue at implementing holds a slot.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// An issue as a daemon at contract 94 serves it: the three memory fields, and no
	// `assignments`.
	fields := func(key, group, mode string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"implementing","status":"in_progress"` +
			`,"memoryGroup":"` + group + `","memoryDrawMode":"` + mode + `","memoryDrawnAt":"2026-10-25T10:00:00Z"}`
	}
	// An issue no draw reached, which that daemon serves none of the three for.
	undrawn := `"LEGION-500":{"key":"LEGION-500","generation":1,"phase":"implementing","status":"in_progress"}`
	rolledBack := `{` + fields("LEGION-208", "memory", "on") + `,` + fields("LEGION-209", "memory", "random") + `,` +
		fields("LEGION-210", "memory", "random") + `,` + fields("LEGION-300", "none", "off") + `,` +
		fields("LEGION-301", "none", "random") + `,` + undrawn + `}`
	// The same draw as this release serves it, the row and the three fields it fills.
	both := `{"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"implementing","status":"in_progress"` +
		`,"memoryGroup":"memory","memoryDrawMode":"random","memoryDrawnAt":"2026-10-25T10:00:00Z"` +
		`,"assignments":[{"experiment":"memory","variant":"memory","mode":"random","drawnAt":"2026-10-25T10:00:00Z"}]}}`
	for _, tc := range []struct {
		name, issues, settings, want string
	}{
		{
			// The settings as the daemon at contract 94 serves them: the block, no `experiments`.
			name:     "a daemon at contract 94",
			issues:   rolledBack,
			settings: `,"settings":{"projects":{"LEGION":{"memory":{"mode":"random","config_files":[]},"deploys":[]}}}`,
			want:     "memory: 5 issues — 1 memory (on), 2 memory (random), 1 none (off), 1 none (random)\n",
		},
		{
			name:   "a daemon that serves no settings",
			issues: rolledBack,
			want:   "memory: 5 issues — 1 memory (on), 2 memory (random), 1 none (off), 1 none (random)\n",
		},
		{
			name:     "an issue that carries both",
			issues:   both,
			settings: `,"settings":{"projects":{"LEGION":{"memory":{"mode":"random","config_files":[]},"experiments":[]}}}`,
			want:     "memory: 1 issue — 1 memory (random)\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + tc.settings + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told which claims nothing will wake, each by issue
// and role under the move that brings it back (api.StrandedClaim.Move), on one line however many
// there are; with none the line says so.
//
// The state body names no claim's suspender — every plugin parses it with the schema of its own
// contract, and one whose answer side predates INFRA-1048 refuses a key it does not know — so the
// command reads that from the operator claim list, with the bearer
// --operator-token-file names (strandedSuspenders). Read without that flag, as a pane reads,
// there is no bearer and a released claim reads as the suspended worker it is.
//
// Each case serves the record its stranded claims stand in: the daemon names a stranded claim
// only on an issue it records, and every claim of an issue is on that issue's view (projection's
// Project). It carries no admission block: the line reads none, and every issue here holds a slot
// (record.PhaseKeepsSlot), which an empty `active` would deny.
func TestPlainStateNamesTheClaimsNothingWillWake(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	// recorded is one claim of the record a case serves: its issue, the phase that issue stands
	// in, its role and state, and who suspended it, which the operator claim routes serve and the
	// state does not. Each issue is its own tree's root, so its architect is its tree's.
	type recorded struct{ issue, at, role, state, by string }
	status := map[string]string{"implementing": "in_progress", "testing": "testing", "reviewing": "needs_review"}
	// issuesOf is the issues block over claims: each claim on its issue's view where the
	// projection puts it, a tree's architect under `architect` and a phase worker under
	// `workers`, and each issue at the status its phase writes (workflow.PhaseStatus).
	issuesOf := func(claims []recorded) string {
		var keys []string
		phases, architects, workers := map[string]string{}, map[string]string{}, map[string][]string{}
		for _, c := range claims {
			if _, seen := phases[c.issue]; !seen {
				keys = append(keys, c.issue)
			}
			phases[c.issue] = c.at
			view := `{"session":"ses_` + strings.ToLower(c.issue) + `_` + c.role + `","state":"` + c.state + `","pluginContract":48}`
			if c.role == "architect" {
				architects[c.issue] = view
				continue
			}
			workers[c.issue] = append(workers[c.issue], `"`+c.role+`":{"claim":`+view+`}`)
		}
		records := make([]string, len(keys))
		for i, key := range keys {
			records[i] = `"` + key + `":{"key":"` + key + `","generation":1,"phase":"` + phases[key] + `","status":"` + status[phases[key]] +
				`","tree":"` + key + `","architect":` + architects[key] + `,"workers":{` + strings.Join(workers[key], ",") + `}}`
		}
		return `{` + strings.Join(records, ",") + `}`
	}
	// listOf is the operator claim list over the same claims, the one surface that names a
	// suspender. A claim released and then retired keeps `suspendedBy: released`
	// (api.StrandedClaim.Move).
	listOf := func(claims []recorded) string {
		entries := make([]string, len(claims))
		for i, c := range claims {
			by := ""
			if c.by != "" {
				by = `,"suspendedBy":"` + c.by + `"`
			}
			entries[i] = `{"token":"legion-legion-` + strings.ToLower(c.issue) + `-` + c.role + `","issue":"` + c.issue +
				`","role":"` + c.role + `","state":"` + c.state + `"` + by + `,"pluginContract":48}`
		}
		return `{"claims":[` + strings.Join(entries, ",") + `]}`
	}
	// The record two cases read, one with the bearer and one without: LEGION-208's implementer
	// is one whose idle pod the daemon released, LEGION-209's tester one an operator suspended,
	// and LEGION-210's reviewer failed.
	releasedClaims := []recorded{
		{"LEGION-208", "implementing", "architect", "ready", ""},
		{"LEGION-208", "implementing", "implementer", "suspended", "released"},
		{"LEGION-209", "testing", "architect", "ready", ""},
		{"LEGION-209", "testing", "tester", "suspended", "operator"},
		{"LEGION-210", "reviewing", "architect", "ready", ""},
		{"LEGION-210", "reviewing", "reviewer", "failed", ""},
	}
	released := `[{"issue":"LEGION-208","role":"implementer","state":"suspended"},` +
		`{"issue":"LEGION-209","role":"tester","state":"suspended"},` +
		`{"issue":"LEGION-210","role":"reviewer","state":"failed"}]`
	// The phrase `legion state` puts before the claims a workflow start brings back
	// (main.go's strandedPhrases), which names a retired claim beside a failed one and the acts
	// that queue such a start (INFRA-1480).
	const workflowStart = "failed or retired, needs a workflow start: the architect's retry_or_escalate of a held phase, a transition into the phase, or a tree close and re-admission"
	for _, tc := range []struct {
		name, stranded, want string
		// claims is the record the case serves, which the operator claim list names too.
		claims []recorded
		// bearer reads the daemon with --operator-token-file, as an operator does; otherwise the
		// command reads it as a pane does, with no bearer to name a suspender with.
		bearer bool
	}{
		{
			name: "every move",
			claims: []recorded{
				{"LEGION-208", "implementing", "architect", "suspended", "operator"},
				{"LEGION-208", "implementing", "implementer", "suspended", "operator"},
				{"LEGION-210", "implementing", "architect", "failed", ""},
				{"LEGION-210", "implementing", "implementer", "working", ""},
				{"LEGION-211", "reviewing", "architect", "ready", ""},
				{"LEGION-211", "reviewing", "reviewer", "failed", ""},
			},
			stranded: `[{"issue":"LEGION-208","role":"architect","state":"suspended"},{"issue":"LEGION-208","role":"implementer","state":"suspended"},` +
				`{"issue":"LEGION-210","role":"architect","state":"failed"},{"issue":"LEGION-211","role":"reviewer","state":"failed"}]`,
			want: "claims nothing will wake: 4 — resume LEGION-208 architect; suspended workers, each brought back as its suspendedBy calls for (legion claims list --json) LEGION-208 implementer; failed, retry LEGION-210 architect; " +
				workflowStart + " LEGION-211 reviewer\n",
		},
		{
			name: "only failed",
			claims: []recorded{
				{"LEGION-210", "reviewing", "architect", "ready", ""},
				{"LEGION-210", "reviewing", "reviewer", "failed", ""},
			},
			stranded: `[{"issue":"LEGION-210","role":"reviewer","state":"failed"}]`,
			want:     "claims nothing will wake: 1 — " + workflowStart + " LEGION-210 reviewer\n",
		},
		// INFRA-945 R6: a claim whose idle pod the daemon released and whose wake never brought
		// the pod back reads as that, under a move of its own, never as a suspension to resume or
		// a failure to retry.
		{
			name: "a released claim apart from a suspended and a failed one", bearer: true,
			claims: releasedClaims, stranded: released,
			want: "claims nothing will wake: 3 — suspended workers, each brought back as its suspendedBy calls for (legion claims list --json) LEGION-209 tester; " +
				"released, woken over ten minutes ago and the pod never came back LEGION-208 implementer; " + workflowStart + " LEGION-210 reviewer\n",
		},
		{
			name: "no bearer to read the suspensions with", claims: releasedClaims, stranded: released,
			want: "claims nothing will wake: 3 — suspended workers, each brought back as its suspendedBy calls for (legion claims list --json) LEGION-208 implementer, LEGION-209 tester; " +
				workflowStart + " LEGION-210 reviewer\n",
		},
		// INFRA-1480: a retired claim needs the same workflow start a failed worker does, and the
		// operator claim list still names the one a release suspended before its close retired it
		// as released: the line names it under the workflow start, never as a pod coming back.
		{
			name: "a retired claim beside a failed one", bearer: true,
			claims: []recorded{
				{"LEGION-208", "implementing", "architect", "ready", ""},
				{"LEGION-208", "implementing", "implementer", "retired", "released"},
				{"LEGION-210", "reviewing", "architect", "ready", ""},
				{"LEGION-210", "reviewing", "reviewer", "failed", ""},
			},
			stranded: `[{"issue":"LEGION-208","role":"implementer","state":"retired"},` +
				`{"issue":"LEGION-210","role":"reviewer","state":"failed"}]`,
			want: "claims nothing will wake: 2 — " + workflowStart + " LEGION-208 implementer, LEGION-210 reviewer\n",
		},
		{name: "none", stranded: `[]`, want: "claims nothing will wake: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + issuesOf(tc.claims) + `,"strandedClaims":` + tc.stranded + "}"
			listing := listOf(tc.claims)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path == claimsRoute {
					if r.Header.Get("Authorization") != "Bearer operator-token" {
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
					_, _ = w.Write([]byte(listing))
					return
				}
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_ISSUE", "")
			t.Setenv("LEGION_DAEMON_URL", server.URL)

			args := []string{"legion", "state"}
			if tc.bearer {
				args = append(args, "--operator-token-file", writeFile(t, "operator-token", "operator-token\n"))
			}

			var out, errb bytes.Buffer
			if code := run(context.Background(), args, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told which wakes the daemon's pacing is holding,
// each by claim with its kind and when it is due, on one line however many there are
// (api.State.WakesWaiting). The line is there only while something waits: outside a restart or a
// stale-plugin refresh wave the queue is empty, and a line saying so on every read would be
// noise.
//
// The daemon serves a wake beside its claim's view, which names the same wake (api.ClaimWakes),
// on its issue's record: LEGION-208's new implementer waits for its first launch
// (supervise.WakeLaunch), and LEGION-210's idle reviewer for the relaunch the stale-plugin lane
// raises (supervise.WakePluginRefresh). The state carries no admission block: the line reads
// none, and both issues hold a slot (record.PhaseKeepsSlot), which an empty `active` would deny.
func TestPlainStateNamesTheWakesThePacingHolds(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"pendingStatusWrites":[]`
	waiting := `{"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"implementing","status":"in_progress","tree":"LEGION-208",` +
		`"architect":{"session":"ses_legion-208_architect","state":"ready","pluginContract":48},` +
		`"workers":{"implementer":{"claim":{"session":"","state":"queued","pluginContract":0,"wake":{"kind":"launch","dueAt":"2026-09-23T00:00:08Z"}}}}},` +
		`"LEGION-210":{"key":"LEGION-210","generation":1,"phase":"reviewing","status":"needs_review","tree":"LEGION-210",` +
		`"architect":{"session":"ses_legion-210_architect","state":"ready","pluginContract":48},` +
		`"workers":{"reviewer":{"claim":{"session":"ses_legion-210_reviewer","state":"idle","pluginContract":48,"wake":{"kind":"plugin-refresh","dueAt":"2026-09-23T00:00:15Z"}}}}}}`
	for _, tc := range []struct {
		name, issues, wakes, want string
	}{
		{
			name:   "a launch and a stale-plugin relaunch",
			issues: waiting,
			wakes: `[{"claim":"legion-legion-legion-208-implementer","issue":"LEGION-208","role":"implementer","kind":"launch","dueAt":"2026-09-23T00:00:08Z"},` +
				`{"claim":"legion-legion-legion-210-reviewer","issue":"LEGION-210","role":"reviewer","kind":"plugin-refresh","dueAt":"2026-09-23T00:00:15Z"}]`,
			want: "wakes waiting: 2 — legion-legion-legion-208-implementer launch due 2026-09-23T00:00:08Z; " +
				"legion-legion-legion-210-reviewer plugin-refresh due 2026-09-23T00:00:15Z\n",
		},
		{name: "none", issues: `{}`, wakes: `[]`, want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + `,"issues":` + tc.issues + `,"wakesWaiting":` + tc.wakes + "}"
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if tc.want == "" {
				if strings.Contains(out.String(), "wakes waiting") {
					t.Fatalf("legion state printed %q, want no wakes-waiting line while nothing waits", out.String())
				}
				return
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// An operator reading plain `legion state` is told each repository a live record names that
// Dispatch's GitHub App is not known to be installed on, one line each with why, as the daemon
// serves the state; with none the one line says so. The body is the one this contract serves:
// `withoutWebhookApp` lists each such repository with its reason, in contract 152's shape, and is
// the block's one report of the webhook App, so it is the list the lines are read from. A block
// with no such list says nothing of the webhook App and gets no line at all. The state carries a
// record on each repository the block lists (recordsOn).
func TestPlainStateNamesEachRepositoryWithoutTheWebhookApp(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (plainStateOf); it changes the whole process's working directory (plainStateOf).
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":` + recordsOn("acme/tools", "acme/widgets", "zeta/tools") + `,"pendingStatusWrites":[]`
	missing := "Dispatch's GitHub App is not installed on acme/widgets: GitHub sends Legion none of its events, nothing redelivers them, and no periodic pass makes up for them, so its issues stand still until the App is installed"
	failed := "the webhook App check failed: GITHUB_UNREADABLE: GitHub answered 500"
	both := `"apps":{"implement":true,"review":true}`
	live := `[{"repo":"acme/tools",` + both + `},{"repo":"acme/widgets",` + both + `},{"repo":"zeta/tools",` + both + `}]`
	for _, tc := range []struct {
		name, block, want string
	}{
		{
			name: "two repositories",
			block: `{"live":` + live + `,"withoutWebhookApp":[{"repo":"acme/widgets","reason":"` + missing + `"},` +
				`{"repo":"zeta/tools","reason":"` + failed + `"}],"caches":[]}`,
			want: "webhook App missing on acme/widgets: " + missing + "\n" +
				"webhook App missing on zeta/tools: " + failed + "\n",
		},
		{name: "none", block: `{"live":` + live + `,"withoutWebhookApp":[],"caches":[]}`, want: "webhook App missing: none\n"},
		{name: "a block with no list", block: `{"live":` + live + `,"caches":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := plainStateOf(t, "{"+daemon+`,"repositories":`+tc.block+"}")
			if tc.want == "" {
				if strings.Contains(out, "webhook App missing") {
					t.Fatalf("legion state printed %q, want no webhook App line from a block with no withoutWebhookApp", out)
				}
				return
			}
			if !strings.Contains(out, tc.want) {
				t.Fatalf("legion state printed %q, want the lines %q", out, tc.want)
			}
			if strings.Contains(out, "webhook App missing on acme/tools") {
				t.Fatalf("legion state printed %q, which names acme/tools, which withoutWebhookApp does not list", out)
			}
		})
	}
}

// An operator whose `legion` is of this contract and whose daemon is of an earlier one, as during
// a rollout, reads that daemon's state: its `repositories` block has no `live` key, but it writes
// `withoutWebhookApp`, a key both releases write in one shape, and that list is what this CLI's
// webhook App lines are read from (webhookAppLines). So the CLI prints the line that daemon's
// list names, for acme/widgets here, and never says that no repository lacks the webhook App.
// Found by the tester of dispatch://INFRA-4401 at a8076cb487b2, against a running daemon of
// contract 152, whose own `legion state` printed `webhook App missing on sjawhar/legion-smoke: …`
// where this CLI printed `webhook App missing: none`.
//
// The control is the CLI that read the gaps from the `live` block: webhookAppLines is then fed
// nothing for this body, and the line this test reads is gone. The state carries a record on the
// repository the list names (recordsOn).
func TestPlainStateDoesNotSayNoWebhookAppIsMissingFromADaemonWithNoLiveBlock(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (plainStateOf); it changes the whole process's working directory (plainStateOf).
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":` + recordsOn("acme/widgets") + `,"pendingStatusWrites":[]`
	failed := "the webhook App check failed: GITHUB_UNREADABLE: GitHub answered 500"
	block := `{"owners":["acme"],"mapped":[{"repo":"acme/widgets","default":true,"apps":{"implement":true,"review":true}}],` +
		`"refused":[],"withoutWebhookApp":[{"repo":"acme/widgets","reason":"` + failed + `"}],"caches":[]}`
	out := plainStateOf(t, "{"+daemon+`,"repositories":`+block+"}")
	if want := "webhook App missing on acme/widgets: " + failed + "\n"; !strings.Contains(out, want) {
		t.Fatalf("legion state printed %q, want the line %q: the daemon's withoutWebhookApp names acme/widgets", out, want)
	}
	if strings.Contains(out, "webhook App missing: none") {
		t.Fatalf("legion state printed %q: it says no repository lacks the webhook App, while the daemon it read names acme/widgets as one", out)
	}
}

// An operator reading plain `legion state` is told each repository a live record names that
// GitHub's last read did not name or a role App is not installed on, one line each with why — the
// entry's `readError`, the Apps GitHub answered are not installed on the name it is served under,
// or both — in the state's order, and the name its pair serves it as where the rename rule serves
// it under the other name. A repository both Apps are installed on, and one GitHub has not yet
// answered, have no line.
//
// The control is the property put back: the plain state before this contract printed no line
// for such a repository, only the webhook App lines, and every line this test reads is then gone.
// The state carries a record on each live repository (recordsOn), under the name the records keep
// it under: sjawhar/legion for the repository served as cybermonklabs/legion.
func TestPlainStateNamesEachLiveRepositoryGitHubDidNotReadOrAnAppIsMissingFrom(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process (plainStateOf); it changes the whole process's working directory (plainStateOf).
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"issues":` + recordsOn("acme/fresh", "acme/gadgets", "acme/widgets", "sjawhar/legion", "zeta/archive", "zeta/gone") +
		`,"pendingStatusWrites":[]`
	unread := "the implement App's installation on zeta/archive could not be read: GitHub answered 502; Legion reads it again"
	live := `[{"repo":"acme/fresh"},` +
		`{"repo":"acme/gadgets","apps":{"implement":true,"review":false}},` +
		`{"repo":"acme/widgets","apps":{"implement":true,"review":true}},` +
		`{"repo":"sjawhar/legion","servedAs":"cybermonklabs/legion","apps":{"implement":false,"review":true}},` +
		`{"repo":"zeta/archive","readError":"` + unread + `"},` +
		`{"repo":"zeta/gone","readError":"GitHub answered 404 for zeta/gone","apps":{"implement":false,"review":false}}]`
	out := plainStateOf(t, "{"+daemon+`,"repositories":{"live":`+live+`,"caches":[]}}`)

	want := "repository acme/gadgets: the review App is not installed on acme/gadgets\n" +
		"repository sjawhar/legion (served as cybermonklabs/legion): the implement App is not installed on cybermonklabs/legion\n" +
		"repository zeta/archive: " + unread + "\n" +
		"repository zeta/gone: GitHub answered 404 for zeta/gone; the implement and review Apps are not installed on zeta/gone\n"
	if !strings.Contains(out, want) {
		t.Fatalf("legion state printed %q, want the lines %q", out, want)
	}
	for _, repo := range []string{"acme/fresh", "acme/widgets"} {
		if strings.Contains(out, "repository "+repo) {
			t.Errorf("legion state printed %q, which names %s: it has no read error and no App missing", out, repo)
		}
	}
}

// plainStateOf is what plain `legion state` prints of served, the body a stand-in daemon answers
// GET /legion/v1/state with, read from no pane.
func plainStateOf(t *testing.T, served string) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state = %d, stderr %q", code, errb.String())
	}
	return out.String()
}

// recordsOn is the issues block of a state whose live records name repos, one record at
// implementing on each, keyed from LEGION-208 up in the order given. The daemon lists a repository
// in its repositories block only where a live record of the same read names it (internal/daemon's
// source.State and repositoriesOf), so a state that lists one carries a record naming it. It
// carries no admission block beside them, since each of these records holds a slot
// (record.PhaseKeepsSlot), which an empty `active` would deny.
func recordsOn(repos ...string) string {
	records := make([]string, len(repos))
	for i, repo := range repos {
		key := "LEGION-" + strconv.Itoa(208+i)
		records[i] = `"` + key + `":{"key":"` + key + `","generation":1,"phase":"implementing","status":"in_progress","tree":"` + key +
			`","repo":"` + repo + `","defaultBranch":"main"}`
	}
	return `{` + strings.Join(records, ",") + `}`
}

// An operator reading plain `legion state` is told, one line per durable consumer, how many
// messages wait for it and how old the oldest is; when it is stalled, how long it has handled none
// and since when — its last handled message, or the daemon's start before the first; and what NATS
// did not answer, alone on the line when the consumer's info could not be read. With no consumers
// the one line says so.
func TestPlainStateGivesEachDurableConsumersLag(t *testing.T) {
	t.Parallel()
	startedAt := time.Date(2026, 10, 28, 9, 0, 0, 0, time.UTC)
	now := time.Date(2026, 10, 28, 9, 20, 30, 0, time.UTC)
	for _, tc := range []struct {
		name, consumers string
		want            []string
	}{
		{name: "none", consumers: `[]`, want: []string{"durable consumers: none"}},
		{
			name: "caught up, waiting, stalled since the last, stalled since the start",
			consumers: `[{"name":"legion-go-LEGION-dispatch","waiting":0,"oldestAt":null,"oldestAgeSeconds":null,"lastHandledAt":"2026-10-28T09:20:01Z","stalled":false},` +
				`{"name":"legion-go-LEGION-wake","waiting":2,"oldestAt":"2026-10-28T09:20:25Z","oldestAgeSeconds":5,"lastHandledAt":"2026-10-28T09:20:01Z","stalled":false},` +
				`{"name":"legion-go-LEGION-github","waiting":412,"oldestAt":"2026-10-28T09:08:00Z","oldestAgeSeconds":750,"lastHandledAt":"2026-10-28T09:10:00Z","stalled":true},` +
				`{"name":"legion-go-LEGION-other","waiting":3,"oldestAt":"2026-10-28T09:01:00Z","oldestAgeSeconds":1170,"lastHandledAt":null,"stalled":true}]`,
			want: []string{
				"consumer legion-go-LEGION-dispatch: 0 waiting",
				"consumer legion-go-LEGION-wake: 2 waiting, oldest 5s",
				"consumer legion-go-LEGION-github: 412 waiting, oldest 12m30s; STALLED: none handled for 10m30s, the last at 2026-10-28T09:10:00Z",
				"consumer legion-go-LEGION-other: 3 waiting, oldest 19m30s; STALLED: none handled for 20m30s, none since the daemon started at 2026-10-28T09:00:00Z",
			},
		},
		{
			name: "NATS did not answer",
			consumers: `[{"name":"legion-go-LEGION-dispatch","waiting":0,"oldestAt":null,"oldestAgeSeconds":null,"lastHandledAt":null,"stalled":false,"unavailable":"read the consumer's info: context deadline exceeded"},` +
				`{"name":"legion-go-LEGION-github","waiting":7,"oldestAt":null,"oldestAgeSeconds":null,"lastHandledAt":"2026-10-28T09:19:00Z","stalled":true,"unavailable":"read the oldest waiting message: nats: permissions violation"}]`,
			want: []string{
				"consumer legion-go-LEGION-dispatch: unavailable: read the consumer's info: context deadline exceeded",
				"consumer legion-go-LEGION-github: 7 waiting, oldest unknown; STALLED: none handled for 1m30s, the last at 2026-10-28T09:19:00Z; unavailable: read the oldest waiting message: nats: permissions violation",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var consumers []api.ConsumerLagView
			if err := json.Unmarshal([]byte(tc.consumers), &consumers); err != nil {
				t.Fatalf("decode consumers: %v", err)
			}
			if got := consumerLines(consumers, startedAt, now); !slices.Equal(got, tc.want) {
				t.Fatalf("consumerLines =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(tc.want, "\n"))
			}
		})
	}
}

// An operator reading plain `legion state` is told, one line per consumer with an open give-up,
// how many it has and the newest stream sequence among them, which `legion intake` takes as
// --through-seq; then the newest give-ups, at most plainStateGiveUps, each with its id, consumer,
// subject, sequence, when and after how many deliveries it was given up, why, and the first line of
// its error. With none open the one line says so.
func TestPlainStateGivesTheOpenGiveUps(t *testing.T) {
	t.Parallel()
	gaveUpAt := time.Date(2026, 11, 20, 9, 0, 0, 0, time.UTC)
	t.Run("none", func(t *testing.T) {
		if got := intakeGiveUpLines(api.IntakeGiveUpsView{}); !slices.Equal(got, []string{"intake give-ups: none"}) {
			t.Fatalf("intakeGiveUpLines = %q, want the one line saying none", got)
		}
	})
	t.Run("twelve open across two consumers print the counts and ten records", func(t *testing.T) {
		giveUps := api.IntakeGiveUpsView{Consumers: []api.IntakeGiveUpCountView{
			{Name: "legion-go-LEGION-dispatch", Open: 11, NewestSeq: 6044896},
			{Name: "legion-go-LEGION-github", Open: 1, NewestSeq: 812004},
		}}
		for i := range 12 {
			giveUps.Newest = append(giveUps.Newest, api.IntakeGiveUpView{
				ID: int64(60 - i), Consumer: "legion-go-LEGION-dispatch", Subject: fmt.Sprintf("notifications.dispatch.issue.LEGION-%d.issue.updated", 300-i),
				StreamSeq: uint64(6044896 - i), Deliveries: 21, GaveUpAt: gaveUpAt.Add(-time.Duration(i) * time.Minute), Reason: "bound",
				LastError: "apply the issue event: context deadline exceeded\ngoroutine 7 [running]",
			})
		}
		got := intakeGiveUpLines(giveUps)
		want := []string{
			"intake give-ups legion-go-LEGION-dispatch: 11 open, newest seq 6044896",
			"intake give-ups legion-go-LEGION-github: 1 open, newest seq 812004",
		}
		for i := range plainStateGiveUps {
			want = append(want, fmt.Sprintf("intake give-up %d legion-go-LEGION-dispatch notifications.dispatch.issue.LEGION-%d.issue.updated seq %d gave up %s after 21 deliveries (bound): apply the issue event: context deadline exceeded",
				60-i, 300-i, 6044896-i, gaveUpAt.Add(-time.Duration(i)*time.Minute).Format(time.RFC3339)))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("intakeGiveUpLines =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}

// A give-up's subject is the publisher's text, which Envoy and NATS refuse only for whitespace,
// and its error can quote that text. So plain `legion state` writes each character of the subject
// and of the error that does not print as its Go escape: an ESC or a BEL in them reaches the
// operator's terminal as text, and does not clear the screen or set the window title. The rest of
// the line stays as the guides show it.
func TestPlainStatePrintsNoControlCharacterOfAGiveUp(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	giveUps, err := json.Marshal(api.IntakeGiveUpsView{
		Consumers: []api.IntakeGiveUpCountView{{Name: "legion-go-LEGION-dispatch", Open: 1, NewestSeq: 48213}},
		Newest: []api.IntakeGiveUpView{{
			ID: 412, Consumer: "legion-go-LEGION-dispatch", Subject: "notifications.dispatch.issue.\x1b[2J.issue.updated",
			StreamSeq: 48213, Deliveries: 1, GaveUpAt: time.Date(2026, 10, 3, 8, 55, 2, 0, time.UTC), Reason: "undecodable",
			LastError: "issue name \x1b]0;x\x07 is in neither form\ngoroutine 7 [running]",
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	served := `{"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},` +
		`"admission":{"cap":2,"active":[],"waiting":[],"blocked":[]},"issues":{},"pendingStatusWrites":[],"intakeGiveUps":` + string(giveUps) + `}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(served))
	}))
	defer server.Close()
	t.Chdir(t.TempDir())
	t.Setenv("LEGION_DAEMON_URL", server.URL)
	t.Setenv("LEGION_ISSUE", "")

	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
		t.Fatalf("legion state = %d, stderr %q", code, errb.String())
	}
	if i := bytes.IndexAny(out.Bytes(), "\x1b\x07"); i >= 0 {
		t.Fatalf("legion state printed the byte %q of a give-up to the terminal, in %q", out.Bytes()[i], out.String())
	}
	want := `intake give-up 412 legion-go-LEGION-dispatch notifications.dispatch.issue.\x1b[2J.issue.updated seq 48213 ` +
		`gave up 2026-10-03T08:55:02Z after 1 deliveries (undecodable): issue name \x1b]0;x\a is in neither form` + "\n"
	if !strings.Contains(out.String(), want) {
		t.Fatalf("legion state printed %q, want the line %q", out.String(), want)
	}
}

// An operator reading plain `legion state` is told which issues Legion waits on a Dispatch issue
// nobody has finished for (api.Admission.Blocked): each by issue and what it waits on, roots and
// held children alike, and a started issue that gave its slot back for the wait, on one line
// however many there are; with none the line says
// so. Nothing here is the daemon's to clear, so the line names them and stops.
func TestPlainStateNamesWhatLegionIsBlockedOn(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// Each case serves a state the daemon serves: every issue its admission block names has its
	// record in `issues` and stands in the list the daemon puts it in (projection's Project,
	// record.HeldList), every record carries its own `priority`, null for none, and its `workers`,
	// and each issue `active` names carries the slot it holds. LEGION-208 runs its tree from a
	// slot. LEGION-209 is a child of that tree the workflow holds at `admitted` for its Dispatch
	// link, so it stands in `held` under dispatch_blocker. LEGION-211 is a root that has not
	// started, so it waits in the line, and admission passes over it for its links
	// (blockers.Blocked). The line reads `blocked` alone.
	admission := func(active, waiting, trees, blocked, held string) string {
		return `"admission":{"cap":2,"active":` + active + `,"waiting":` + waiting + `,"trees":` + trees +
			`,"blocked":` + blocked + `,"held":` + held + `}`
	}
	running := `"LEGION-208":{"key":"LEGION-208","generation":1,"phase":"implementing","status":"in_progress","tree":"LEGION-208",` +
		`"priority":null,"workers":{},"slot":{"index":0,"admittedAt":"2026-09-23T00:00:00Z"}}`
	heldChild := `"LEGION-209":{"key":"LEGION-209","generation":1,"phase":"admitted","status":"todo","tree":"LEGION-208","priority":null,"workers":{}}`
	// The waiting member carries its place in the line as a daemon before the delivery rank wrote
	// it for a root that has not started: with `rootRank`, and a reason by its own Dispatch rank.
	queuedRoot := `"LEGION-211":{"key":"LEGION-211","generation":1,"phase":"admitted","status":"todo","tree":"LEGION-211","priority":null,"workers":{},` +
		`"waitingLine":{"place":1,"length":1,"part":"starting","kind":"queued_root","partPlace":1,"partLength":1,"holdsSlot":false,` +
		`"rootRank":"00011","ownRank":"00011","rootKey":"LEGION-211","priority":null,"reason":"It has not started. ` +
		`It has no priority, so it waits after every issue at P0 to P3. It is 1st of 1 issue with no priority that has not started, by its own Dispatch rank."}}`
	heldByLink := `[{"issue":"LEGION-209","reason":"dispatch_blocker","heldBy":["LEGION-300"]}]`
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},`
	for _, tc := range []struct {
		name, active, waiting, trees, blocked, held, issues, want string
	}{
		{
			name:    "a held child and a waiting root",
			active:  `["LEGION-208"]`,
			waiting: `["LEGION-211"]`,
			trees:   `["LEGION-208","LEGION-211"]`,
			blocked: `[{"issue":"LEGION-209","blockedBy":["LEGION-300"]},` +
				`{"issue":"LEGION-211","blockedBy":["LEGION-301","LEGION-302"]}]`,
			held:   heldByLink,
			issues: `{` + running + `,` + heldChild + `,` + queuedRoot + `}`,
			want:   "blocked on Dispatch links: 2 — LEGION-209 waits on LEGION-300; LEGION-211 waits on LEGION-301, LEGION-302\n",
		},
		{
			name:    "one",
			active:  `["LEGION-208"]`,
			waiting: `[]`,
			trees:   `["LEGION-208"]`,
			blocked: `[{"issue":"LEGION-209","blockedBy":["LEGION-300"]}]`,
			held:    heldByLink,
			issues:  `{` + running + `,` + heldChild + `}`,
			want:    "blocked on Dispatch links: 1 — LEGION-209 waits on LEGION-300\n",
		},
		{name: "none", active: `[]`, waiting: `[]`, trees: `[]`, blocked: `[]`, held: `[]`, issues: `{}`, want: "blocked on Dispatch links: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + admission(tc.active, tc.waiting, tc.trees, tc.blocked, tc.held) +
				`,"issues":` + tc.issues + `,"pendingStatusWrites":[]}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
		})
	}
}

// `legion state` prints what the project holds beside what it waits on: how many issues the
// admission list holds and how many of each word for why, in the ladder's own order
// (record.HeldReasons) whatever order the state lists them in, and `none` where it holds
// nothing, as the blocked line reads. The prefix names the admission list, which is what tells
// a reader the line from the held lifecycle rows the same output prints below it. A grep of the
// source would pass on a comment, so this reads what the command prints.
func TestLegionStatePrintsTheHeldIssues(t *testing.T) {
	// Not parallel: it sets environment variables of the whole process; it changes the whole process's working directory.
	// Each case serves a state the daemon serves: every issue its admission block names, and every
	// issue that holds one of them, has its record in `issues` and stands in the list the daemon
	// puts it in (projection's Project, record.HeldList). Every record carries its own `priority`,
	// null for none, and its `workers`, and each issue `active` names carries the slot it holds.
	// Each record stands at the phase and status internal/projection's
	// TestEveryIssueInTheWorkflowHasAPlace gives an issue of the same word. The line reads `held`
	// alone.
	admission := func(active, trees, held string) string {
		return `"admission":{"cap":2,"active":` + active + `,"waiting":[],"trees":` + trees + `,"blocked":[],"held":` + held + `}`
	}
	issue := func(key, tree, at, status string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"` + at + `","status":"` + status + `","tree":"` + tree +
			`","priority":null,"workers":{}}`
	}
	// An issue `active` names, in the slot it holds.
	slotted := func(key, tree, at, status string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"` + at + `","status":"` + status + `","tree":"` + tree +
			`","priority":null,"workers":{},"slot":{"index":0,"admittedAt":"2026-09-23T00:00:00Z"}}`
	}
	// A root held from its retro, by the stop of its task or for the issues beneath it.
	heldFromRetro := func(key string) string {
		return `"` + key + `":{"key":"` + key + `","generation":1,"phase":"held","status":"needs_review","tree":"` + key +
			`","priority":null,"workers":{},"heldFrom":"retro"}`
	}
	records := func(issues ...string) string {
		return `{` + strings.Join(issues, ",") + `}`
	}
	daemon := `"daemon":{"project":"LEGION","schemaVersion":6,"boots":1,"firstBootAt":"2026-09-23T00:00:00Z","startedAt":"2026-09-23T00:00:00Z"},`
	for _, tc := range []struct {
		name, active, trees, held, issues, want string
	}{
		{
			// LEGION-208's architect writes its design from a slot while its gate stands shut, so
			// its members LEGION-209 and LEGION-213 read design_gate. LEGION-212 is parked in
			// backlog, so its member LEGION-210 reads tree_parked, and its tree is no live one.
			name:   "two words, counted in the ladder's order",
			active: `["LEGION-208"]`,
			trees:  `["LEGION-208"]`,
			held: `[{"issue":"LEGION-209","reason":"design_gate","heldBy":["LEGION-208"]},` +
				`{"issue":"LEGION-210","reason":"tree_parked","heldBy":["LEGION-212"]},` +
				`{"issue":"LEGION-213","reason":"design_gate","heldBy":["LEGION-208"]}]`,
			issues: records(slotted("LEGION-208", "LEGION-208", "admitted", "in_progress"), issue("LEGION-209", "LEGION-208", "admitted", "todo"),
				issue("LEGION-210", "LEGION-212", "admitted", "todo"), issue("LEGION-212", "LEGION-212", "admitted", "backlog"),
				issue("LEGION-213", "LEGION-208", "admitted", "todo")),
			want: "admission.held: 3 issues — tree_parked 1, design_gate 2\n",
		},
		{
			// A root at implementing that holds no slot row and that the line does not place: a gap,
			// which no word names (record.HeldUnclassified).
			name:   "one issue no word is true of",
			active: `[]`,
			trees:  `["LEGION-209"]`,
			held:   `[{"issue":"LEGION-209","reason":"unclassified"}]`,
			issues: records(issue("LEGION-209", "LEGION-209", "implementing", "in_progress")),
			want:   "admission.held: 1 issue — unclassified 1\n",
		},
		{
			// The two holds of an owner's plan stand after accepted_ancestor and before at_work and
			// unclassified in the ladder, so they are counted there, whatever order the rows come in.
			// LEGION-218 stands under LEGION-215, whose stopped task holds it from retro: that counts
			// as accepted, and LEGION-216's hold before its retro does not (record.Accepted).
			// LEGION-217, at work beneath LEGION-216, holds a slot. LEGION-214 is a root at
			// implementing that holds no slot row, as in the case above.
			name:   "the two holds of a plan, in the ladder's order",
			active: `["LEGION-217"]`,
			trees:  `["LEGION-214","LEGION-215","LEGION-216"]`,
			held: `[{"issue":"LEGION-214","reason":"unclassified"},` +
				`{"issue":"LEGION-215","reason":"task_stopped"},` +
				`{"issue":"LEGION-216","reason":"children_before_retro","heldBy":["LEGION-217"]},` +
				`{"issue":"LEGION-218","reason":"accepted_ancestor","heldBy":["LEGION-215"]}]`,
			issues: records(issue("LEGION-214", "LEGION-214", "implementing", "in_progress"), heldFromRetro("LEGION-215"),
				heldFromRetro("LEGION-216"), slotted("LEGION-217", "LEGION-216", "implementing", "in_progress"),
				issue("LEGION-218", "LEGION-215", "admitted", "todo")),
			want: "admission.held: 4 issues — accepted_ancestor 1, children_before_retro 1, task_stopped 1, unclassified 1\n",
		},
		{name: "none", active: `[]`, trees: `[]`, held: `[]`, issues: `{}`, want: "admission.held: none\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			served := "{" + daemon + admission(tc.active, tc.trees, tc.held) + `,"issues":` + tc.issues + `,"pendingStatusWrites":[]}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(served))
			}))
			defer server.Close()
			t.Chdir(t.TempDir())
			t.Setenv("LEGION_DAEMON_URL", server.URL)
			t.Setenv("LEGION_ISSUE", "")

			var out, errb bytes.Buffer
			if code := run(context.Background(), []string{"legion", "state"}, &out, &errb); code != 0 {
				t.Fatalf("legion state = %d, stderr %q", code, errb.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Fatalf("legion state printed %q, want the line %q", out.String(), tc.want)
			}
			if !strings.Contains(out.String(), "held lifecycle rows: none\n") {
				t.Fatalf("legion state printed %q, want the held lifecycle rows on a line of their own: the admission list is not those rows", out.String())
			}
		})
	}
}
