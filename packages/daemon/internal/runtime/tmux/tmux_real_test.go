package tmux

//ci:builds packages/daemon ./cmd/legion standins go build .../daemon/cmd/legion
//ci:reads packages/daemon/cmd/legion/testdata/gh-help/** TestRealTmuxPaneResolvesThisDaemonsLegionCLI

// The real-tmux tests. Each test gets a private tmux server of its own (its own socket name under
// its own TMUX_TMPDIR), the real `legion worker-shim` built from cmd/legion, the stand-in OMP built
// from testdata, an httptest daemon serving the two claim routes the stand-in calls, and a
// unix-socket stub standing in for the worker stream listener. They skip, naming tmux, where tmux
// is not on PATH.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/api"
	"github.com/sjawhar/legion/daemon/internal/appauth"
	"github.com/sjawhar/legion/daemon/internal/claim"
	"github.com/sjawhar/legion/daemon/internal/clock/clocktest"
	"github.com/sjawhar/legion/daemon/internal/config"
	"github.com/sjawhar/legion/daemon/internal/fixturegit"
	"github.com/sjawhar/legion/daemon/internal/ghconfig"
	"github.com/sjawhar/legion/daemon/internal/ghrepo"
	"github.com/sjawhar/legion/daemon/internal/leakguard"
	"github.com/sjawhar/legion/daemon/internal/leakguard/leakguardtest"
	"github.com/sjawhar/legion/daemon/internal/runtime"
	"github.com/sjawhar/legion/daemon/internal/runtime/shellprefix"
	"github.com/sjawhar/legion/daemon/internal/runtime/workerbin"
	"github.com/sjawhar/legion/daemon/internal/shimwire"
	"github.com/sjawhar/legion/daemon/internal/testtmp"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

var (
	standinOnce sync.Once
	standinDir  string
	standinErr  error
)

func TestMain(m *testing.M) { os.Exit(runRemovingTheStandins(m)) }

// runRemovingTheStandins runs the package's tests and removes the stand-in binaries' directory
// afterwards. standins makes that directory during a test, not here, so the deferred call reads
// standinDir when it runs rather than taking its value now, when it is still empty. Being
// deferred, the removal also runs when setup here panics. A run killed by a signal still keeps
// the directory, which nothing here can help.
func runRemovingTheStandins(m *testing.M) int {
	defer func() {
		if standinDir != "" {
			os.RemoveAll(standinDir)
		}
	}()
	return m.Run()
}

func requireTmux(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("tmux"); err != nil {
		t.Skip("tmux is not on PATH: the real-tmux runtime tests need a tmux binary")
	}
}

// standins builds the real `legion` (whose worker-shim every pane runs) and the stand-in OMP (as
// `omp`), once per run. The `legion` links leakguardtest.NoCurl as its guards' curl
// (leakguardtest.NoCurlLinked): a pane's `legion gh` here runs a stand-in gh, and a guard whose
// bound stopped that gh's REST read would otherwise read through the system's /usr/bin/curl, with
// a token of the rig's bundle (INFRA-3904).
func standins(t *testing.T) (legion, omp string) {
	t.Helper()
	standinOnce.Do(func() {
		if standinDir, standinErr = os.MkdirTemp("", "lgt-bin"); standinErr != nil {
			return
		}
		for name, source := range map[string]string{"legion": "github.com/sjawhar/legion/daemon/cmd/legion", "omp": "testdata/omp-standin.go"} {
			args := []string{"build", "-o", filepath.Join(standinDir, name)}
			if name == "legion" {
				args = append(args, "-ldflags", leakguardtest.NoCurlLinked)
			}
			if out, err := exec.Command("go", append(args, source)...).CombinedOutput(); err != nil {
				standinErr = fmt.Errorf("build %s: %v\n%s", source, err, out)
				return
			}
		}
	})
	if standinErr != nil {
		t.Fatal(standinErr)
	}
	return filepath.Join(standinDir, "legion"), filepath.Join(standinDir, "omp")
}

func randomHex(t *testing.T, n int) string {
	t.Helper()
	raw := make([]byte, n)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(raw)
}

// armOrphanWatchdog reaps this rig's private tmux server if the test binary itself dies before
// t.Cleanup runs -- a SIGKILL past every deferred cleanup is exactly how an agent's tool timeout
// ends a `go test` run, and the pane's `legion worker-shim` (and the stand-in OMP behind it) would
// otherwise keep the server alive forever. setsid is not asked to --fork: a process os/exec starts
// is never its own process-group leader, so setsid calls setsid() in place rather than forking,
// and the returned Cmd's pid is the actual watchdog loop, now in a session and process group of
// its own that a SIGKILL to this test binary's own process group cannot reach. The loop polls only
// this process's own liveness -- there is no server yet to check at arm time (newRig calls this
// before the rig's first tmux command), so a session-existence check here would exit the watchdog
// within milliseconds of arming, before the test ever creates one, guarding nothing; kill-server is
// idempotent (tmux reports an already-exited or never-created server without creating one), so
// running it unconditionally once this process dies is safe whether or not a server ever existed.
// newRig's Cleanup kills the watchdog outright once its own kill-server returns, so the watchdog
// never outlives both the test and the server it guards.
func armOrphanWatchdog(t *testing.T, session string, env []string) *exec.Cmd {
	t.Helper()
	script := fmt.Sprintf(
		"while kill -0 %d 2>/dev/null; do sleep 3; done\n"+
			"tmux -L %s kill-server 2>/dev/null",
		os.Getpid(), session,
	)
	cmd := exec.Command("setsid", "sh", "-c", script)
	cmd.Env = env
	if err := cmd.Start(); err != nil {
		t.Fatalf("arming the orphan watchdog: %v", err)
	}
	go func() { _ = cmd.Wait() }()
	return cmd
}

// bootClaim is what a boot token stands for.
type bootClaim struct {
	token      claim.Token
	tree       string
	issue      string
	role       claim.Role
	generation uint64
}

// fakeDaemon serves POST /legion/v1/claims/register and /ready as the real routes will: the boot
// token resolves to a claim or the registration is refused, and each registration gets a secret
// of its own, which its agent's ready carries back.
type fakeDaemon struct {
	server    *httptest.Server
	mu        sync.Mutex
	claims    map[string]bootClaim
	registers []registered
	readies   []claim.ReadyRequest
}

// registered is one registration and the secret minted for it.
type registered struct {
	claim.RegisterRequest
	secret string
}

func newFakeDaemon() *fakeDaemon {
	d := &fakeDaemon{claims: map[string]bootClaim{}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /legion/v1/claims/register", func(w http.ResponseWriter, req *http.Request) {
		var body claim.RegisterRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		c, ok := d.resolve(body.BootToken)
		if !ok {
			w.WriteHeader(claim.InvalidBootToken.Status)
			_ = json.NewEncoder(w).Encode(claim.InvalidBootToken)
			return
		}
		d.mu.Lock()
		secret := fmt.Sprintf("capability-%d", len(d.registers)+1)
		d.registers = append(d.registers, registered{RegisterRequest: body, secret: secret})
		d.mu.Unlock()
		_ = json.NewEncoder(w).Encode(claim.RegisterResponse{
			ClaimToken: c.token, Tree: c.tree, Issue: c.issue, Role: c.role, Generation: c.generation, Secret: secret,
		})
	})
	mux.HandleFunc("POST /legion/v1/claims/ready", func(w http.ResponseWriter, req *http.Request) {
		var body claim.ReadyRequest
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		d.mu.Lock()
		d.readies = append(d.readies, body)
		d.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	d.server = httptest.NewServer(mux)
	return d
}

func (d *fakeDaemon) resolve(bootToken string) (bootClaim, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	c, ok := d.claims[bootToken]
	return c, ok
}

// awaitReady waits for the agent holding bootToken to register and then declare itself ready,
// returning its registration. The ready is the one carrying that registration's secret: a resumed
// agent registers as the session of the incarnation before it, and that incarnation's ready names
// the same session, so a match on the session passed before the resumed agent had written its
// report, let alone declared itself ready.
func (d *fakeDaemon) awaitReady(t *testing.T, bootToken string) claim.RegisterRequest {
	t.Helper()
	var registration claim.RegisterRequest
	testwait.Eventually(t, "the agent to register and declare ready", func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		for _, r := range d.registers {
			if r.BootToken == bootToken {
				registration = r.RegisterRequest
				for _, ready := range d.readies {
					if ready.Secret == r.secret && ready.SessionID == r.SessionID {
						return true
					}
				}
			}
		}
		return false
	})
	return registration
}

// streamStub stands in for the worker stream listener: it takes a shim's hello, resolves the boot
// token, answers hello_ack, and files the connection under its claim — runtime.Conns over real
// sockets, without internal/stream.
type streamStub struct {
	listener net.Listener
	daemon   *fakeDaemon
	mu       sync.Mutex
	conns    map[claim.Token]*stubConn
	// registrations numbers the connections in the order they are admitted, as the listener does.
	registrations uint64
}

var _ runtime.Conns = (*streamStub)(nil)

func newStreamStub(t *testing.T, path string, daemon *fakeDaemon) *streamStub {
	t.Helper()
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	s := &streamStub{listener: listener, daemon: daemon, conns: map[claim.Token]*stubConn{}}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go s.admit(conn)
		}
	}()
	return s
}

func (s *streamStub) admit(conn net.Conn) {
	reader := shimwire.NewReader(conn)
	line, err := reader.ReadLine()
	if err != nil {
		conn.Close()
		return
	}
	frame, err := shimwire.Decode(line)
	hello, ok := frame.(shimwire.Hello2)
	if err != nil || !ok {
		conn.Close()
		return
	}
	c, ok := s.daemon.resolve(hello.BootToken)
	if !ok {
		conn.Close()
		return
	}
	stub := &stubConn{
		writer:  shimwire.NewWriter(conn),
		pending: map[string]chan shimwire.Response{},
		events:  make(chan string, 64),
		done:    make(chan struct{}),
	}
	if err := stub.writer.WriteFrame(shimwire.HelloAck{}); err != nil {
		conn.Close()
		return
	}
	s.mu.Lock()
	s.registrations++
	stub.seq = s.registrations
	s.conns[c.token] = stub
	s.mu.Unlock()
	stub.read(reader)
	conn.Close()
	s.mu.Lock()
	if s.conns[c.token] == stub {
		delete(s.conns, c.token)
	}
	s.mu.Unlock()
}

func (s *streamStub) Conn(token claim.Token) (runtime.Conn, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	conn, ok := s.conns[token]
	return conn, ok
}

// await is the claim's live connection, once its shim has said hello.
func (s *streamStub) await(t *testing.T, token claim.Token) *stubConn {
	t.Helper()
	var conn *stubConn
	testwait.Eventually(t, "the shim of "+string(token)+" to connect", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		c, ok := s.conns[token]
		if ok {
			select {
			case <-c.done:
				return false
			default:
				conn = c
				return true
			}
		}
		return false
	})
	return conn
}

// stubConn is one shim connection as a runtime.Conn. shutdowns counts the shutdown frames the
// runtime sent through it.
type stubConn struct {
	seq       uint64
	writer    *shimwire.Writer
	mu        sync.Mutex
	pending   map[string]chan shimwire.Response
	next      int
	events    chan string
	done      chan struct{}
	shutdowns atomic.Int32
	// holdShutdowns makes Shutdown count its frame and never write it, so the pane's agent has no
	// end of its own coming and only the release's grace can end it.
	holdShutdowns atomic.Bool
}

func (c *stubConn) read(reader *shimwire.Reader) {
	defer close(c.done)
	for {
		line, err := reader.ReadLine()
		if err != nil {
			return
		}
		frame, err := shimwire.Decode(line)
		if err != nil {
			return
		}
		switch f := frame.(type) {
		case shimwire.Response:
			c.mu.Lock()
			ch := c.pending[f.ID]
			delete(c.pending, f.ID)
			c.mu.Unlock()
			if ch != nil {
				ch <- f
			}
		default:
			select {
			case c.events <- frame.FrameType():
			default:
			}
		}
	}
}

func (c *stubConn) request(ctx context.Context, build func(id string) shimwire.Frame) (shimwire.Response, error) {
	c.mu.Lock()
	c.next++
	id := "req-" + strconv.Itoa(c.next)
	ch := make(chan shimwire.Response, 1)
	c.pending[id] = ch
	c.mu.Unlock()
	if err := c.writer.WriteFrame(build(id)); err != nil {
		return shimwire.Response{}, err
	}
	select {
	case resp := <-ch:
		if !resp.Success {
			return resp, errors.New(resp.Error)
		}
		return resp, nil
	case <-c.done:
		return shimwire.Response{}, errors.New("connection closed")
	case <-ctx.Done():
		return shimwire.Response{}, ctx.Err()
	}
}

func (c *stubConn) Prompt(ctx context.Context, deliveryID, message string) error {
	_, err := c.request(ctx, func(id string) shimwire.Frame {
		return shimwire.Prompt{ID: id, DeliveryID: deliveryID, Message: message}
	})
	return err
}

func (c *stubConn) GetState(ctx context.Context) (runtime.ConnState, error) {
	resp, err := c.request(ctx, func(id string) shimwire.Frame { return shimwire.GetState{ID: id} })
	if err != nil {
		return runtime.ConnState{}, err
	}
	var data shimwire.StateData
	if err := json.Unmarshal(resp.Data, &data); err != nil || data.IsStreaming == nil {
		return runtime.ConnState{}, fmt.Errorf("get_state answered %s", resp.Data)
	}
	return runtime.ConnState{IsStreaming: *data.IsStreaming}, nil
}

func (c *stubConn) Shutdown(context.Context) error {
	c.shutdowns.Add(1)
	if c.holdShutdowns.Load() {
		return nil
	}
	return c.writer.WriteFrame(shimwire.Shutdown{})
}

func (c *stubConn) Sequence() uint64 { return c.seq }

func (c *stubConn) AdoptWorkingCopy(context.Context, runtime.GitIdentity, string, time.Duration) error {
	return errors.New("the stream stub does not adopt working copies")
}

func (c *stubConn) StartAtBranch(context.Context, runtime.StartAt, time.Duration) (runtime.StartedAt, error) {
	return runtime.StartedAt{}, errors.New("the stream stub starts no working copy")
}

func (c *stubConn) Compact(context.Context, string, time.Duration) error {
	return errors.New("the stream stub does not compact sessions")
}

func (c *stubConn) WorkspaceWork(context.Context, string, time.Duration, []string) (runtime.WorkspaceWork, error) {
	return runtime.WorkspaceWork{}, errors.New("the stream stub reads no workspace")
}

func (c *stubConn) AgentSecretsEnrollment(context.Context, string) error {
	return errors.New("the stream stub does not enroll agent secrets")
}

func (c *stubConn) AgentSecretsToken(context.Context) (string, error) {
	return "", errors.New("the stream stub reads no projected token")
}

func (c *stubConn) ModelTotals(context.Context) (runtime.LaunchTotals, error) {
	return runtime.LaunchTotals{}, errors.New("the stream stub reads no model totals")
}

func (c *stubConn) awaitEvent(t *testing.T, want string) {
	t.Helper()
	for {
		if got := testwait.Receive(t, "an "+want+" frame", c.events); got == want {
			return
		}
	}
}

// rig is one test's private tmux server, daemon, stream stub, and runtime.
type rig struct {
	t *testing.T
	// clock is every runtime's of the rig (Options.Clock): the sweep's period, each tmux client's
	// command timeout, a launch's wait for its pane's command and a stop's grace run on it, and a
	// row moves it (nextSweep, hungServer.outlast, passDeadline).
	clock        *clocktest.Fake
	dir          string // the server's TMUX_TMPDIR as well as the rig's files
	stateDir     string
	rolePrompt   string
	instructions string
	legion, omp  string
	project      string
	environ      []string
	daemon       *fakeDaemon
	stream       *streamStub
	rt           *Runtime
	argvMu       sync.Mutex
	argvs        [][]string
}

func newRig(t *testing.T, adjust ...func(*Options)) *rig {
	t.Helper()
	requireTmux(t)
	r := &rig{t: t, clock: clocktest.New(time.Now())}
	r.legion, r.omp = standins(t)
	r.project = "t" + randomHex(t, 4)
	// The directory is the server's TMUX_TMPDIR itself, with no subdirectory: tmux binds
	// <TMUX_TMPDIR>/tmux-<uid>/legion-<project>, the longest path put under the directory and
	// the one a unix socket path's 107 bytes have to hold, so that is the room asked for here.
	dir := testtmp.Dir(t, filepath.Join("tmux-"+strconv.Itoa(os.Getuid()), "legion-"+r.project))
	r.dir = dir
	r.stateDir = filepath.Join(dir, "state")
	for _, d := range []string{r.stateDir, filepath.Join(dir, "roles")} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	r.rolePrompt = filepath.Join(dir, "roles", "tester.md")
	if err := os.WriteFile(r.rolePrompt, []byte("You are the stand-in tester.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	r.instructions = filepath.Join(r.stateDir, "deployment-instructions.md")
	if err := os.WriteFile(r.instructions, []byte("# Deployment instructions (demo)\n\nRun the checks.\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The daemon's HOME is an empty directory of the rig's own. tmux reads ~/.tmux.conf from the
	// HOME of the client that starts its server, and the runtime hands every tmux client the
	// daemon's HOME (PaneEnvironment), so the operator's own configuration ran in each rig's
	// server, and the new-session that starts it returned only once that file had run: a `run`
	// line in it (tpm's, which calls tmux again for each option of each plugin) took 4 to 13 s
	// on a loaded machine, against 0.1 s with no file, and past the CommandTimeout below the
	// new-session of a Spawn or a Resume failed. What an operator configures is no part of what
	// these tests prove.
	home := filepath.Join(dir, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "TMUX_TMPDIR=") && !strings.HasPrefix(entry, "HOME=") {
			r.environ = append(r.environ, entry)
		}
	}
	r.environ = append(r.environ, "TMUX_TMPDIR="+dir, "HOME="+home, "LEGION_STANDIN_PLUGIN_CONTRACT="+strconv.Itoa(api.DaemonAPIVersion()))
	watchdog := armOrphanWatchdog(t, "legion-"+r.project, r.environ)
	r.daemon = newFakeDaemon()
	r.stream = newStreamStub(t, filepath.Join(dir, "stream.sock"), r.daemon)
	r.rt = r.newRuntime(adjust...)
	t.Cleanup(func() {
		_, _ = r.tmux("kill-server")
		_ = watchdog.Process.Kill()
		r.stream.listener.Close()
		r.daemon.server.Close()
	})
	return r
}

// newRuntime is a runtime on the rig's server — a second one is a restarted daemon — recording
// every argv it hands tmux.
func (r *rig) newRuntime(adjust ...func(*Options)) *Runtime {
	r.t.Helper()
	opts := Options{
		Project:       r.project,
		StateDir:      r.stateDir,
		StreamAddress: "unix://" + filepath.Join(r.dir, "stream.sock"),
		DaemonURL:     r.daemon.server.URL,
		EnvoyURL:      "http://127.0.0.1:9020",
		NatsURLs:      []string{"nats://127.0.0.1:4222"},
		Launchers:     ompOnly(shellprefix.Word(r.omp)),
		StopGrace:     5 * time.Second,
		// The daemon's defaults: probe_interval_seconds, on the rig's fake clock, which only a row
		// moves, as the runtime's own 30 s command timeout is; and slow_command_timeout_seconds,
		// which the agent's connection measures (AdoptWorkingCopy), not the runtime's clock.
		ProbeInterval:        30 * time.Second,
		AdoptTimeout:         300 * time.Second,
		Clock:                r.clock,
		Conns:                r.stream,
		Environ:              r.environ,
		Executable:           func() (string, error) { return r.legion, nil },
		GitHubBundles:        appauth.BundlesOf(staticCredential),
		ControllerCredential: staticControllerCredential,
		GH:                   fakeGH,
		ClaimRepository:      acmeWidgets,
		ClaimRole:            claimNamedRole,
	}
	for _, f := range adjust {
		f(&opts)
	}
	rt, err := New(opts)
	if err != nil {
		r.t.Fatal(err)
	}
	run := rt.run
	rt.run = func(ctx context.Context, argv []string) (result, error) {
		r.argvMu.Lock()
		r.argvs = append(r.argvs, argv)
		r.argvMu.Unlock()
		return run(ctx, argv)
	}
	return rt
}

func (r *rig) recorded() [][]string {
	r.argvMu.Lock()
	defer r.argvMu.Unlock()
	return slices.Clone(r.argvs)
}

// tmux runs a command against the rig's server as a bystander would: not through the runtime. It
// passes `-u`, as utf8Argv does, since a test reads some listings split on tabs and tmux prints a
// tab as `_` to a client with neither TMUX nor a UTF-8 locale in its environment.
func (r *rig) tmux(args ...string) (string, error) {
	cmd := exec.Command("tmux", append([]string{"-u", "-L", "legion-" + r.project}, args...)...)
	cmd.Env = r.environ
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func (r *rig) mustTmux(args ...string) string {
	r.t.Helper()
	out, err := r.tmux(args...)
	if err != nil {
		r.t.Fatalf("tmux %q: %v: %s", args, err, out)
	}
	return out
}

// spec is a spawn spec for a claim, with a boot token minted for this launch and known to the
// daemon, no repository — so the runtime makes the issue's own workspace (rig.workspace) — a PATH
// distinguishable from the daemon's, and an Envoy secret.
func (r *rig) spec(tree, issue string, role claim.Role) runtime.SpawnSpec {
	r.t.Helper()
	// The token is the one the claim's coordinates derive, as the daemon mints it and as
	// runtime.ValidateSpawnSpec holds every spec to.
	derived, err := claim.NewToken(r.project, issue, role)
	if err != nil {
		r.t.Fatalf("claim token for %s/%s: %v", issue, role, err)
	}
	token := string(derived)
	bootToken := "boot-" + randomHex(r.t, 8)
	r.daemon.mu.Lock()
	r.daemon.claims[bootToken] = bootClaim{token: claim.Token(token), tree: tree, issue: issue, role: role, generation: 1}
	r.daemon.mu.Unlock()
	return runtime.SpawnSpec{
		Claim:      claim.Token(token),
		Project:    r.project,
		Tree:       tree,
		Issue:      issue,
		Role:       role,
		Generation: 1,
		BootToken:  bootToken,
		Env:        map[string]string{"PATH": "/legion-test-path-marker:" + os.Getenv("PATH")},
		Secrets:    map[string]string{"ENVOY_TOKEN": "envoy-" + randomHex(r.t, 8), "NATS_NKEY_SEED": "SU" + randomHex(r.t, 8)},
		Prompt: runtime.PromptParts{
			RolePromptPaths:            []string{r.rolePrompt},
			Addressing:                 `Your topic is "notifications.role.` + token + `"; $HOME stays literal.`,
			DeploymentInstructionsPath: r.instructions,
		},
	}
}

// workspace is the directory the runtime locates for an issue of a configuration with no
// repository: `<state_dir>/workspaces/<issue>`.
func (r *rig) workspace(issue string) string {
	return filepath.Join(r.stateDir, "workspaces", issue)
}

// probe is rt's Probe of loc, bounded by the test binary's deadline (testwait.Context): the rig's
// command timeout runs on its fake clock, which a probe does not move, so a tmux client that never
// answers would hold the probe to the binary's alarm, and the row fails by name instead.
func probe(t *testing.T, rt *Runtime, loc runtime.Locator) runtime.Observation {
	t.Helper()
	obs, err := rt.Probe(testwait.Context(t), loc)
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	return obs
}

// nextSweep is the report of the sweep that starts once the rig's clock reaches the end of the
// sweep's period. The caller has received the previous sweep's report, after which that sweep
// runs no tmux client, so it moves the clock only once exactly one deadline is armed and that
// deadline is the period's, ProbeInterval from the clock's present, and only to it: the move ends
// no client's wait. Then it waits for the report the next sweep sends.
func (r *rig) nextSweep(t *testing.T, what string, observations <-chan runtime.Observation) runtime.Observation {
	t.Helper()
	period := r.clock.Now().Add(r.rt.probeInterval)
	testwait.Until(t, what+": the sweep's period, at "+period.Format(time.RFC3339Nano)+", the one deadline armed", func() ([]time.Time, bool) {
		armed := r.clock.Armed()
		return armed, len(armed) == 1 && armed[0].Equal(period)
	})
	r.clock.Set(period)
	got := testwait.Until(t, what, func() (sweepReport, bool) {
		select {
		case obs, open := <-observations:
			return sweepReport{obs, open}, true
		default:
			return sweepReport{}, false
		}
	})
	if !got.open {
		t.Fatalf("%s: the sweep's channel closed", what)
	}
	return got.obs
}

// sweepReport is one receive from the sweep's channel: what came, and whether the channel was
// still open.
type sweepReport struct {
	obs  runtime.Observation
	open bool
}

// hungServer is a tmux server that accepts every client and never says anything to one: a server
// not responding. Each client it accepts it holds, under its lock, until the row ends.
type hungServer struct {
	mu   sync.Mutex
	held []net.Conn
	// ranOut is how many of the held clients the row has moved its clock past (outlast); the
	// row's own goroutine alone reads and writes it.
	ranOut int
}

// listenHung serves a hung server on the unix socket at path until the test ends.
func listenHung(t *testing.T, path string) *hungServer {
	t.Helper()
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	h := &hungServer{}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			h.mu.Lock()
			h.held = append(h.held, conn)
			h.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		h.mu.Lock()
		defer h.mu.Unlock()
		for _, conn := range h.held {
			conn.Close()
		}
	})
	return h
}

// accepted is how many clients the server has accepted and holds.
func (h *hungServer) accepted() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.held)
}

// outlast waits until done reports true, running out on clk, the clock of the runtime whose
// clients reach the server, the command timeout of each client the server holds: once the server
// has accepted a client the clock has not yet been moved past and that client's deadline,
// commandTimeout from the clock's present, is armed, it sets the clock to that deadline and no
// further. A client the server holds never hears from it, so only its timeout ends it; the clock
// moves for no other wait.
func (h *hungServer) outlast(t *testing.T, clk *clocktest.Fake, commandTimeout time.Duration, what string, done func() bool) {
	t.Helper()
	for {
		var deadline time.Time
		finished := false
		testwait.Eventually(t, what+", or a client the hung server holds, its command timeout armed", func() bool {
			if done() {
				finished = true
				return true
			}
			if h.accepted() <= h.ranOut {
				return false
			}
			deadline = clk.Now().Add(commandTimeout)
			return slices.Contains(clk.Armed(), deadline)
		})
		if finished {
			return
		}
		clk.Set(deadline)
		h.ranOut++
	}
}

// returning runs call, running out the command timeout of each client of its that the server
// holds (outlast) until it returns.
func (h *hungServer) returning(t *testing.T, r *rig, what string, call func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		call()
	}()
	h.outlast(t, r.clock, r.rt.commandTimeout, what+" to return", func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
}

// awaitGone re-probes loc until it reads Gone, and fails if the process is ever Alive again. A stop
// returns once its process no longer runs, and the pane then passes through states a single probe
// cannot call Gone (LEGION-274): the exited process not yet reaped, whose pane still lists its pid
// with an empty command line (NotRecordedProcess), and, for the server's last pane, the server
// exiting under the probe's own list-panes. Both converge on Gone.
func awaitGone(t *testing.T, rt *Runtime, loc runtime.Locator, after string) {
	t.Helper()
	testwait.Until(t, "Probe after "+after+" to read gone", paced(costlyPace, func() (runtime.Observation, bool) {
		obs := probe(t, rt, loc)
		if obs.Kind == runtime.Alive {
			t.Fatalf("Probe after %s = %+v: the stopped process is running", after, obs)
		}
		return obs, obs.Kind == runtime.Gone
	}))
}

// costlyPace is how often a wait asks a question that costs a tmux client or a walk of /proc:
// testwait asks every 10 ms, which testwait.Holds's rule keeps for questions that cost nothing.
const costlyPace = 50 * time.Millisecond

// paced is read asked at most once per every, for a testwait.Until whose question costs
// something; the wait is still testwait's, bounded by the test binary's deadline and failing by
// name.
func paced[T any](every time.Duration, read func() (T, bool)) func() (T, bool) {
	var last time.Time
	return func() (T, bool) {
		if wait := every - time.Since(last); !last.IsZero() && wait > 0 {
			time.Sleep(wait)
		}
		last = time.Now()
		return read()
	}
}

func panePid(t *testing.T, loc runtime.Locator) int {
	t.Helper()
	inc, err := parseIncarnation(loc.Incarnation)
	if err != nil {
		t.Fatal(err)
	}
	return inc.pid
}

func procCmdline(pid int) []string {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
}

func procEnviron(t *testing.T, pid int) map[string]string {
	t.Helper()
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid))
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for _, entry := range strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00") {
		name, value, _ := strings.Cut(entry, "=")
		env[name] = value
	}
	return env
}

// descendant is the first process under root, walking children breadth first, whose argv[0] is
// named name.
func descendant(t *testing.T, root int, name string) int {
	t.Helper()
	found := 0
	testwait.Until(t, name+" under pid "+strconv.Itoa(root), paced(costlyPace, func() (int, bool) {
		children := map[int][]int{}
		entries, _ := os.ReadDir("/proc")
		for _, entry := range entries {
			pid, err := strconv.Atoi(entry.Name())
			if err != nil {
				continue
			}
			stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
			if err != nil {
				continue
			}
			fields := strings.Fields(string(stat[strings.LastIndexByte(string(stat), ')')+1:]))
			if ppid, err := strconv.Atoi(fields[1]); err == nil {
				children[ppid] = append(children[ppid], pid)
			}
		}
		queue := []int{root}
		for len(queue) > 0 {
			pid := queue[0]
			queue = queue[1:]
			if argv := procCmdline(pid); len(argv) > 0 && filepath.Base(argv[0]) == name {
				found = pid
				return found, true
			}
			queue = append(queue, children[pid]...)
		}
		return 0, false
	}))
	return found
}

// readReport is what the Oh My Pi stand-in recorded about its own launch. The stand-in renames the
// report into place whole as it starts (omp-standin.go's writeWhole), which is after the pane
// exists and after its agent registered, so the report is waited for rather than read once. The
// wait ends on a report that parses and names pid, a fact an empty or half-written file cannot
// hold, should a stand-in ever write the file in place again.
func readReport(t *testing.T, workspace string, pid int) map[string]any {
	t.Helper()
	path := filepath.Join(workspace, fmt.Sprintf("standin-%d.json", pid))
	type reading struct {
		Report map[string]any
		Err    string
	}
	got := testwait.Until(t, fmt.Sprintf("the stand-in's report at %s, naming pid %d", path, pid), func() (reading, bool) {
		raw, err := os.ReadFile(path)
		if err != nil {
			return reading{Err: err.Error()}, false
		}
		var report map[string]any
		if err := json.Unmarshal(raw, &report); err != nil {
			return reading{Err: fmt.Sprintf("%d bytes that do not parse: %v", len(raw), err)}, false
		}
		if named, ok := report["pid"].(float64); !ok || int(named) != pid {
			return reading{Report: report, Err: fmt.Sprintf("the report names pid %v", report["pid"])}, false
		}
		return reading{Report: report}, true
	})
	return got.Report
}

// awaitSweepReport is the next report on observations. Observe closes its channel when its context
// ends, and testwait.Context ends at the moment a wait gives up, so a closed channel is a sweep
// that never came, said so, not a report of zero.
func awaitSweepReport(t *testing.T, what string, observations <-chan runtime.Observation) runtime.Observation {
	t.Helper()
	type read struct {
		obs  runtime.Observation
		open bool
	}
	reads := make(chan read, 1)
	go func() {
		obs, open := <-observations
		reads <- read{obs, open}
	}()
	got := testwait.Receive(t, what, reads)
	if !got.open {
		t.Fatalf("%s: the sweep's channel closed first: Observe's context ended before the sweep reported", what)
	}
	return got.obs
}

func hasKillPane(argvs [][]string) bool {
	for _, argv := range argvs {
		if slices.Contains(argv, "kill-pane") {
			return true
		}
	}
	return false
}

// A spawned agent's whole life on a real server: it opens, registers, is ready, answers a prompt
// through its pane, runs under exactly the environment the runtime promises, stops gracefully when
// asked, resumes as the same session, and — when it will not end itself — is killed after the
// grace.
func TestRealTmuxLifecycle(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	spec := r.spec("LEGION-1", "LEGION-1", claim.RoleArchitect)

	loc, err := r.rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	if err := loc.Validate(); err != nil || loc.Runtime != runtime.RuntimeTmux || loc.Claim != spec.Claim {
		t.Fatalf("Spawn returned %+v (%v)", loc, err)
	}
	registration := r.daemon.awaitReady(t, spec.BootToken)
	if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
		t.Fatalf("Probe after spawn = %+v, want alive", obs)
	}

	// OMP's RPC frames reach the pane's process and come back.
	conn := r.stream.await(t, spec.Claim)
	if err := conn.Prompt(ctx, "delivery-1", "hello"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	conn.awaitEvent(t, shimwire.TypeAgentStart)
	if state, err := conn.GetState(ctx); err != nil || state.IsStreaming {
		t.Fatalf("GetState = (%+v, %v)", state, err)
	}

	// The pane ran `sh -c`, and its OMP runs under the environment the runtime promises, from OMP's
	// start: Oh My Pi copies its own environment once for every `gh` it runs to resolve a pr:// or
	// issue:// read (LEGION-262), so GH_CONFIG_DIR and the `legion gh` wrapper's two variables must
	// be there before its first.
	pid := panePid(t, loc)
	if argv := procCmdline(pid); len(argv) < 2 || argv[0] != "/bin/sh" || argv[1] != "-c" {
		t.Errorf("the pane's process is %q, want /bin/sh -c", argv)
	}
	omp := descendant(t, pid, "omp")
	env := procEnviron(t, omp)
	secrets := filepath.Join(r.stateDir, "secrets")
	for name, want := range map[string]string{
		"PATH":                   filepath.Join(r.stateDir, "bin") + ":" + spec.Env["PATH"],
		"GH_CONFIG_DIR":          filepath.Join(secrets, string(spec.Claim)+"-gh", "acme"),
		"LEGION_GH_OWNERS_DIR":   filepath.Join(secrets, string(spec.Claim)+"-gh"),
		"LEGION_GH_PATH":         fakeGH,
		"GH_TOKEN":               "",
		"GITHUB_TOKEN":           "",
		"GH_HOST":                "",
		"XDG_CONFIG_HOME":        filepath.Join(r.stateDir, "home", ".config"),
		"XDG_CACHE_HOME":         filepath.Join(r.stateDir, "home", ".cache"),
		"XDG_DATA_HOME":          filepath.Join(r.stateDir, "home", ".local", "share"),
		"XDG_STATE_HOME":         filepath.Join(r.stateDir, "home", ".local", "state"),
		"LEGION_TREE":            "LEGION-1",
		"LEGION_ISSUE":           "LEGION-1",
		"LEGION_ROLE":            "architect",
		"LEGION_GENERATION":      "1",
		"LEGION_PROJECT":         r.project,
		"LEGION_DAEMON_URL":      r.daemon.server.URL,
		"LEGION_STATE_DIR":       r.stateDir,
		"LEGION_WORKSPACE":       r.workspace(spec.Issue),
		"ENVOY_NATS_URL":         "nats://127.0.0.1:4222",
		"ENVOY_URL":              "http://127.0.0.1:9020",
		"GIT_TERMINAL_PROMPT":    "0",
		"LEGION_BOOT_TOKEN_FILE": filepath.Join(secrets, string(spec.Claim)),
		"ENVOY_TOKEN_FILE":       filepath.Join(secrets, string(spec.Claim)+"-envoy_token"),
		"NATS_NKEY_SEED_FILE":    filepath.Join(secrets, string(spec.Claim)+"-nats_nkey_seed"),
	} {
		if env[name] != want {
			t.Errorf("OMP's %s = %q, want %q", name, env[name], want)
		}
	}
	for name, value := range env {
		if value == spec.BootToken || value == spec.Secrets["ENVOY_TOKEN"] || strings.Contains(value, spec.Secrets["NATS_NKEY_SEED"]) {
			t.Errorf("OMP's %s carries a secret's value", name)
		}
	}
	for pointer, want := range map[string]string{
		"LEGION_BOOT_TOKEN_FILE": spec.BootToken,
		"ENVOY_TOKEN_FILE":       spec.Secrets["ENVOY_TOKEN"],
		"NATS_NKEY_SEED_FILE":    spec.Secrets["NATS_NKEY_SEED"],
	} {
		if info, err := os.Stat(env[pointer]); err != nil {
			t.Errorf("%s file %s: %v", pointer, env[pointer], err)
		} else if info.Mode().Perm() != 0o600 {
			t.Errorf("%s file %s: mode %v, want 0600", pointer, env[pointer], info.Mode().Perm())
		}
		if got, _ := os.ReadFile(env[pointer]); string(got) != want {
			t.Errorf("%s file holds the wrong secret", pointer)
		}
	}
	// The pane's GH_CONFIG_DIR, its default owner's directory of its gh bundle, holds the role's gh
	// files, which its gh reads the App token from: a 0700 directory of 0600 files, no token in the
	// environment.
	if info, err := os.Stat(env["GH_CONFIG_DIR"]); err != nil || !info.IsDir() || info.Mode().Perm() != 0o700 {
		t.Errorf("GH_CONFIG_DIR %s: %v, %v; want a 0700 directory", env["GH_CONFIG_DIR"], info, err)
	}
	hosts, err := os.ReadFile(filepath.Join(env["GH_CONFIG_DIR"], ghconfig.HostsFile))
	if err != nil {
		t.Errorf("the pane's hosts.yml: %v", err)
	} else if token, err := ghconfig.TokenFromHosts(hosts); err != nil || token != staticCredentialToken(spec.Role) {
		t.Errorf("the pane's hosts.yml holds %q (%v), want %q", token, err, staticCredentialToken(spec.Role))
	}
	if info, err := os.Stat(filepath.Join(env["GH_CONFIG_DIR"], ghconfig.ConfigFile)); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("the pane's config.yml: %v, %v; want mode 0600", info, err)
	}
	if info, err := os.Stat(secrets); err != nil {
		t.Errorf("secrets directory: %v", err)
	} else if info.Mode().Perm() != 0o700 {
		t.Errorf("secrets directory mode %v, want 0700", info.Mode().Perm())
	}
	for _, argv := range r.recorded() {
		for i, word := range argv {
			if strings.Contains(word, spec.BootToken) || strings.Contains(word, spec.Secrets["ENVOY_TOKEN"]) || strings.Contains(word, spec.Secrets["NATS_NKEY_SEED"]) {
				t.Errorf("a secret reached tmux's argv: %q", argv[3])
			}
			if word == "-e" && i+1 < len(argv) && strings.HasPrefix(argv[i+1], "PATH=") {
				t.Errorf("PATH rode a -e pair: %q", argv[i+1])
			}
		}
	}

	// One --append-system-prompt value, the claim's prompt file, and the text Oh My Pi takes from
	// it the whole composed prompt, the addressing text literal.
	report := readReport(t, r.workspace(spec.Issue), omp)
	args, _ := report["systemPromptArgs"].([]any)
	if promptFile := filepath.Join(r.stateDir, "secrets", string(spec.Claim)+"-system-prompt.md"); len(args) != 1 || args[0] != promptFile {
		t.Errorf("OMP's --append-system-prompt values = %q, want exactly one: the claim's prompt file %s", args, promptFile)
	}
	prompts, _ := report["systemPrompt"].([]any)
	want := "You are the stand-in tester.\n\n" + spec.Prompt.Addressing + "\n\n# Deployment instructions (demo)\n\nRun the checks."
	if len(prompts) != 1 || prompts[0] != want {
		t.Errorf("OMP's system prompt texts = %q, want exactly one: %q", prompts, want)
	}
	if report["mode"] != "rpc" || report["resumed"] != false {
		t.Errorf("OMP ran with mode %v resumed %v, want rpc and fresh", report["mode"], report["resumed"])
	}

	// Suspend: the shutdown frame ends the agent itself, and nothing is killed.
	before := len(r.recorded())
	if err := r.rt.Suspend(ctx, loc); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if hasKillPane(r.recorded()[before:]) {
		t.Errorf("a graceful stop killed the pane")
	}
	awaitGone(t, r.rt, loc, "suspend")

	// Resume: the same session, from the file it registered, in a new incarnation.
	resumed := r.spec("LEGION-1", "LEGION-1", claim.RoleArchitect)
	resumed.ResumeSessionFile = registration.OmpSessionFile
	loc2, err := r.rt.Resume(ctx, &loc, resumed)
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if loc2.Incarnation == loc.Incarnation {
		t.Errorf("Resume kept the old incarnation %s", loc.Incarnation)
	}
	if again := r.daemon.awaitReady(t, resumed.BootToken); again.SessionID != registration.SessionID {
		t.Errorf("the resumed agent registered as session %s, want %s", again.SessionID, registration.SessionID)
	}
	if report := readReport(t, r.workspace(spec.Issue), descendant(t, panePid(t, loc2), "omp")); report["resumed"] != true {
		t.Errorf("the resumed OMP was not started with --resume: %v", report["argv"])
	}

	// An agent that will not end itself: the grace runs out and its pane is killed. The grace runs
	// on the rig's clock, which the row moves past it once the release has armed it. The release's
	// shutdown frame is counted and held (holdShutdowns), so nothing ends the agent in the
	// meantime: given the frame, the pane's shim kills its agent itself after its own 5 s grace
	// (shim.DefaultGrace), a real timer in another process that a loaded machine can let run out
	// before the row moves the rig's clock, and the pane is then gone before it can be killed.
	conn2 := r.stream.await(t, spec.Claim)
	if err := conn2.Prompt(ctx, "delivery-2", "ignore SIGTERM"); err != nil {
		t.Fatalf("Prompt: %v", err)
	}
	conn2.holdShutdowns.Store(true)
	before = len(r.recorded())
	const grace = 500 * time.Millisecond
	impatient := r.newRuntime(func(o *Options) { o.StopGrace = grace })
	released := make(chan error, 1)
	go func() { released <- impatient.Release(ctx, runtime.Known{Claim: loc2.Claim, Locator: &loc2}) }()
	if err := passDeadline(t, r.clock, r.clock.Now().Add(grace), fmt.Sprintf("the release's %s grace", grace), released); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if sent := conn2.shutdowns.Load(); sent != 1 {
		t.Errorf("the release sent %d shutdown frames, want one before it killed the pane", sent)
	}
	if !hasKillPane(r.recorded()[before:]) {
		t.Errorf("an agent that ignored its shutdown was not killed")
	}
	awaitGone(t, r.rt, loc2, "release")

	// Releasing a claim with no process — a suspended one — asks tmux nothing: a pane holds nothing
	// of a claim once its process is gone.
	before = len(r.recorded())
	if err := r.rt.Release(ctx, runtime.Known{Claim: loc2.Claim}); err != nil {
		t.Fatalf("Release with no locator: %v", err)
	}
	if ran := r.recorded()[before:]; len(ran) != 0 {
		t.Errorf("a release with no locator ran %q", ran)
	}

	// Resuming from a session file found nowhere over a pane's previous incarnation starts nothing
	// and is runtime.ErrSessionFileMissing, whatever `runtime.tmux.take_over` says — unset here.
	// The search is the same search either way, and a session no folder holds is the same fact
	// however the daemon is configured (spawn.go's launch), so the runtime reports the fact and
	// the claim's machine decides what to do with it: it starts a fresh agent in its place,
	// charged nothing and reported. Before R8 this host refused the launch outright unless the
	// takeover key was set, which left a claim whose session file had gone relaunching into the
	// same refusal for ever.
	missing := r.spec("LEGION-1", "LEGION-1", claim.RoleArchitect)
	missing.ResumeSessionFile = filepath.Join(r.dir, "no-such-session.jsonl")
	before = len(r.recorded())
	if _, err := r.rt.Resume(ctx, &loc2, missing); err == nil || !errors.Is(err, runtime.ErrSessionFileMissing) ||
		!strings.Contains(err.Error(), "no OMP session at "+missing.ResumeSessionFile) {
		t.Errorf("Resume from a missing session file = %v, want it to name the session and wrap runtime.ErrSessionFileMissing", err)
	}
	for _, argv := range r.recorded()[before:] {
		if v := verb(argv); v == "new-window" || v == "split-window" {
			t.Errorf("a resume of a missing session opened a pane: %q", argv)
		}
	}
}

// Spawn hands out a locator only once its pane runs the pane's own command. tmux reports a new
// pane's pid at fork, and until that child execs its command it is a copy of the tmux server: its
// /proc names the server, its argv included. A probe in that window read a starting agent as not
// running OMP, which supervision takes for a death, relaunching the claim over its still-starting
// process (LEGION-274, window 1). Here every pane reads as the server's copy for the runtime's
// first forkReads reads of it once it has exec'd, as a pane does on a loaded host for as long as
// its exec waits: a count of the runtime's own reads rather than a span of the clock, so the window
// holds as many reads at any load.
func TestRealTmuxSpawnReturnsOnlyOnceThePaneRunsItsCommand(t *testing.T) {
	const forkReads = 20
	r := newRig(t)
	ctx := testwait.Context(t)
	read := r.rt.readProc
	var mu sync.Mutex
	reads := map[int]int{}
	r.rt.readProc = func(path string) ([]byte, error) {
		body, err := read(path)
		var pid int
		var file string
		if err != nil || !procFile.MatchString(path) {
			return body, err
		}
		fmt.Sscanf(strings.TrimPrefix(path, "/proc/"), "%d/%s", &pid, &file)
		stat, err := read(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return body, nil
		}
		comm, parentPid, err := parseProcStatCommAndParent(string(stat))
		if err != nil {
			t.Errorf("read pid %d's stat: %v", pid, err)
			return body, nil
		}
		parent, err := read(fmt.Sprintf("/proc/%d/stat", parentPid))
		if err != nil {
			return body, nil
		}
		if parentComm, _, err := parseProcStatCommAndParent(string(parent)); err != nil || parentComm != "tmux: server" || comm == "tmux: server" {
			return body, nil
		}
		mu.Lock()
		reads[pid]++
		forked := reads[pid] <= forkReads
		mu.Unlock()
		if !forked {
			return body, nil
		}
		// Still the server's fork, as the kernel shows it before exec: its comm and argv.
		if file == "cmdline" {
			return read(fmt.Sprintf("/proc/%d/cmdline", parentPid))
		}
		open, end := strings.IndexByte(string(body), '('), strings.LastIndexByte(string(body), ')')
		return []byte(string(body[:open+1]) + "tmux: server" + string(body[end:])), nil
	}

	loc, err := r.rt.Spawn(ctx, r.spec("LEGION-8", "LEGION-8", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
		t.Fatalf("Probe right after Spawn = %+v, want alive: the locator was handed out while its pane was still tmux's fork", obs)
	}
}

// A Spawn that fails after it opened its pane returns no locator for the pane's process, so it
// kills the pane itself: no process the daemon never recorded runs on (runtime.Runtime's Spawn).
// Each case refuses a read of the new pane process's /proc stat with a permission error, which
// proves nothing about the process, at one of the two reads that follow the pane's opening: while
// the launch waits for the pane's command (awaitPaneCommand), and once the command runs, when it
// reads the process's start time (startTicks).
func TestRealTmuxSpawnThatFailsAfterOpeningItsPaneKillsThePane(t *testing.T) {
	for name, tc := range map[string]struct {
		// refuse is whether to refuse a read of the pane process's stat: execed is whether the
		// process runs its command yet (its comm is no longer the server's), and reads counts the
		// reads since it does, this one included.
		refuse func(execed bool, reads int) bool
		// startTime is whether the refused read is startTicks': awaitPaneCommand reads the process
		// once it runs its command and stops there, so only startTicks reads it a second time.
		startTime bool
	}{
		"while it waits for the pane's command":       {refuse: func(bool, int) bool { return true }},
		"when it reads the pane process's start time": {refuse: func(execed bool, reads int) bool { return execed && reads >= 2 }, startTime: true},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			ctx := testwait.Context(t)
			read := r.rt.readProc
			var mu sync.Mutex
			execedReads, refused := map[int]int{}, map[int]int{}
			r.rt.readProc = func(path string) ([]byte, error) {
				var pid int
				if _, err := fmt.Sscanf(path, "/proc/%d/stat", &pid); err != nil {
					return read(path)
				}
				stat, err := read(path)
				if err != nil {
					return stat, err
				}
				comm, parentPid, err := parseProcStatCommAndParent(string(stat))
				if err != nil {
					return stat, nil
				}
				parent, err := read(fmt.Sprintf("/proc/%d/stat", parentPid))
				if err != nil {
					return stat, nil
				}
				if parentComm, _, err := parseProcStatCommAndParent(string(parent)); err != nil || parentComm != "tmux: server" {
					return stat, nil
				}
				mu.Lock()
				defer mu.Unlock()
				execed := comm != "tmux: server"
				if execed {
					execedReads[pid]++
				}
				if !tc.refuse(execed, execedReads[pid]) {
					return stat, nil
				}
				refused[pid] = execedReads[pid]
				return nil, &fs.PathError{Op: "open", Path: path, Err: syscall.EACCES}
			}

			if loc, err := r.rt.Spawn(ctx, r.spec("LEGION-8", "LEGION-8", claim.RoleArchitect)); err == nil || !errors.Is(err, syscall.EACCES) {
				t.Fatalf("Spawn = %+v, %v; want the refused /proc read", loc, err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(refused) == 0 {
				t.Fatal("no pane process read was refused: the launch did not get as far as its pane")
			}
			for pid, reads := range refused {
				if tc.startTime && reads < 2 {
					t.Fatalf("pane process %d's refused read came %d reads after its command started, not startTicks' second", pid, reads)
				}
				testwait.Eventually(t, fmt.Sprintf("pane process %d to end after its Spawn failed", pid), func() bool {
					_, err := os.Stat(fmt.Sprintf("/proc/%d", pid))
					return os.IsNotExist(err)
				})
			}
		})
	}
}

// procFile matches the /proc files a verification reads.
var procFile = regexp.MustCompile(`^/proc/[0-9]+/(stat|cmdline)$`)

// Panes of one issue share its window, while a pane there still verifies; another issue gets a
// window of its own; and one claim never has two processes.
func TestRealTmuxSplitsIntoTheIssueWindow(t *testing.T) {
	// Each mint is a fresh token, as a daemon's re-minted lease is, so a refused launch that
	// wrote its credential would change the live pane's gh files.
	var mintMu sync.Mutex
	mints := 0
	minting := func(ctx context.Context, role claim.Role, repo ghrepo.Repository) (ghconfig.Bundle, error) {
		bundle, err := staticCredential(ctx, role, repo)
		mintMu.Lock()
		mints++
		token := fmt.Sprintf("ghs_mint_%d", mints)
		mintMu.Unlock()
		written := bundle.Dirs[bundle.Default]
		bundle.Dirs[bundle.Default] = ghconfig.Render(token, written.App, staticCredentialExpiry)
		return bundle, err
	}
	withMinting := func(o *Options) { o.GitHubBundles = appauth.BundlesOf(minting) }
	r := newRig(t, withMinting)
	ctx := testwait.Context(t)

	architect, err := r.rt.Spawn(ctx, r.spec("LEGION-2", "LEGION-2", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn architect: %v", err)
	}
	testerSpec := r.spec("LEGION-2", "LEGION-2", claim.RoleTester)
	tester, err := r.rt.Spawn(ctx, testerSpec)
	if err != nil {
		t.Fatalf("Spawn tester: %v", err)
	}
	other, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-3", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn on another issue: %v", err)
	}
	if tester.Tmux.Window != architect.Tmux.Window || tester.Tmux.Pane == architect.Tmux.Pane {
		t.Errorf("the tester opened %+v, want a new pane in the architect's window %s", tester.Tmux, architect.Tmux.Window)
	}
	if other.Tmux.Window == architect.Tmux.Window {
		t.Errorf("another issue's pane landed in LEGION-2's window %s", other.Tmux.Window)
	}
	split := false
	for _, argv := range r.recorded() {
		if len(argv) > 5 && argv[3] == "split-window" && argv[5] == architect.Tmux.Window {
			split = true
		}
	}
	if !split {
		t.Errorf("no split-window into %s was recorded", architect.Tmux.Window)
	}
	for _, loc := range []runtime.Locator{architect, tester, other} {
		if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
			t.Errorf("Probe %s = %+v, want alive", loc.Claim, obs)
		}
	}
	if windows := r.mustTmux("list-windows", "-F", "#{window_id} #{window_name} #{@legion_owner}"); !strings.Contains(windows, architect.Tmux.Window+" legion-2 legion-"+r.project) {
		t.Errorf("the issue's window is not named for it and marked as the daemon's:\n%s", windows)
	}

	// One claim, one process: a second spawn of a live claim is refused, leaving the files the live
	// process reads as they were, and a resume waits for the previous incarnation to go — and
	// refuses when it does not.
	readSecrets := func() map[string]string {
		t.Helper()
		contents := map[string]string{}
		for _, file := range secretFiles(r.stateDir, testerSpec) {
			raw, err := os.ReadFile(file.Path)
			if err != nil {
				t.Fatal(err)
			}
			contents[file.Variable] = string(raw)
		}
		root := runtime.GHConfigDir(r.stateDir, testerSpec.Claim)
		if err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return err
			}
			raw, err := os.ReadFile(path)
			contents[path] = string(raw)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return contents
	}
	before := readSecrets()
	if _, err := r.rt.Spawn(ctx, r.spec("LEGION-2", "LEGION-2", claim.RoleTester)); err == nil ||
		!strings.Contains(err.Error(), "is still running in pane "+tester.Tmux.Pane) {
		t.Errorf("a second spawn of a live claim = %v", err)
	}
	if after := readSecrets(); !maps.Equal(after, before) {
		t.Errorf("the refused second spawn rewrote the live tester's secret files from %q to %q", before, after)
	}
	// The resume waits its grace on the rig's clock, which the row moves past it once the resume
	// has armed it, and the live tester is still running then.
	const grace = 300 * time.Millisecond
	impatient := r.newRuntime(withMinting, func(o *Options) { o.StopGrace = grace })
	resume := r.spec("LEGION-2", "LEGION-2", claim.RoleTester)
	resume.ResumeSessionFile = r.rolePrompt
	resumed := make(chan error, 1)
	go func() {
		_, err := impatient.Resume(ctx, &tester, resume)
		resumed <- err
	}()
	if err := passDeadline(t, r.clock, r.clock.Now().Add(grace), fmt.Sprintf("the resume's %s grace over a live incarnation", grace), resumed); err == nil ||
		!strings.Contains(err.Error(), "previous incarnation "+tester.Incarnation+" is still running") {
		t.Errorf("a resume over a live incarnation = %v", err)
	}
	if after := readSecrets(); !maps.Equal(after, before) {
		t.Errorf("the refused resume rewrote the live tester's secret files from %q to %q", before, after)
	}
}

// A tmux server that does not answer proves nothing about a pane: Probe says Uncertain, and a stop
// that cannot confirm its process gone is an error, never a success.
func TestRealTmuxUncertainOnABrokenSocket(t *testing.T) {
	r := newRig(t)
	socketDir := filepath.Join(r.dir, fmt.Sprintf("tmux-%d", os.Getuid()))
	if err := os.MkdirAll(socketDir, 0o700); err != nil {
		t.Fatal(err)
	}
	// A socket that accepts and never says anything: a server not responding.
	hung := listenHung(t, filepath.Join(socketDir, r.rt.Socket()))
	loc := runtime.Locator{
		Runtime:     runtime.RuntimeTmux,
		Claim:       "legion-t-LEGION-9-architect",
		Incarnation: strconv.Itoa(os.Getpid()) + ":1",
		Tmux:        &runtime.TmuxLocator{Window: "@1", Pane: "%1"},
	}
	ctx := testwait.Context(t)

	// Every client against the hung server runs to its command timeout, which runs on the rig's
	// clock: each call below returns once the clock has been moved past the timeout of each client
	// of its the server holds (outlast).
	var obs runtime.Observation
	var probeErr, suspendErr, releaseErr, reconcileErr error
	hung.returning(t, r, "the probe on the hung server", func() { obs, probeErr = r.rt.Probe(ctx, loc) })
	if probeErr != nil || obs.Kind != runtime.Uncertain || !strings.Contains(obs.Detail, "cannot verify pane %1: list-panes -t %1 timed out") {
		t.Errorf("Probe on a hung server = %+v, %v; want uncertain naming the timeout", obs, probeErr)
	}
	hung.returning(t, r, "the suspend on the hung server", func() { suspendErr = r.rt.Suspend(ctx, loc) })
	if suspendErr == nil || !strings.Contains(suspendErr.Error(), "cannot verify pane %1") {
		t.Errorf("Suspend on a hung server = %v, want a refusal", suspendErr)
	}
	hung.returning(t, r, "the release on the hung server", func() { releaseErr = r.rt.Release(ctx, runtime.Known{Claim: loc.Claim, Locator: &loc}) })
	if releaseErr == nil || !strings.Contains(releaseErr.Error(), "cannot verify pane %1") {
		t.Errorf("Release on a hung server = %v, want a refusal", releaseErr)
	}
	hung.returning(t, r, "the reconcile on the hung server", func() {
		reconcileErr = r.rt.ReconcileOrphans(ctx, []runtime.Known{{Claim: loc.Claim, Locator: &loc}}, 0)
	})
	if reconcileErr == nil || !strings.Contains(reconcileErr.Error(), "timed out") {
		t.Errorf("ReconcileOrphans on a hung server = %v, want the listing's failure", reconcileErr)
	}
	// The sweep reports the same, and keeps the process watched. Each sweep's probe is a client
	// the hung server holds, and the sweep's period and that client's timeout are armed from the
	// same present for the same length, so the move that runs the client out ends the period too,
	// and the next sweep starts as soon as this one has reported: no move of the period's own is
	// needed.
	if r.rt.probeInterval != r.rt.commandTimeout {
		t.Fatalf("the rig's probe interval %s is not its command timeout %s, which this row's sweeps rest on", r.rt.probeInterval, r.rt.commandTimeout)
	}
	sweepCtx, stop := context.WithCancel(ctx)
	defer stop()
	observations, err := r.rt.Observe(sweepCtx)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		what := fmt.Sprintf("sweep %d's report", i)
		var report sweepReport
		hung.outlast(t, r.clock, r.rt.commandTimeout, what, func() bool {
			select {
			case obs, open := <-observations:
				report = sweepReport{obs, open}
				return true
			default:
				return false
			}
		})
		if !report.open {
			t.Fatalf("%s: the sweep's channel closed", what)
		}
		if obs := report.obs; obs.Kind != runtime.Uncertain || obs.Locator.Incarnation != loc.Incarnation {
			t.Errorf("sweep %d reported %+v, want uncertain", i, obs)
		}
	}
}

// The scrub removes what the pane environment does not carry — including a multi-line value set
// the way tmux prints raw to a UTF-8 client — and keeps every allow-listed name.
func TestRealTmuxScrubRemovesAPlantedVariableAndKeepsTheAllowList(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	loc, err := r.rt.Spawn(ctx, r.spec("LEGION-5", "LEGION-5", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	session := r.rt.Socket()
	r.mustTmux("set-environment", "-g", "PLANTED_TOKEN", "stale-secret")
	r.mustTmux("set-environment", "-g", "PLANTED_PEM", "-----BEGIN KEY-----\nMIIabc=\nHOME;=x\n\"; export HOME;\n-----END KEY-----")
	r.mustTmux("set-environment", "-t", session, "SSH_AUTH_SOCK", "/tmp/agent.sock")
	globalsBefore, _, err := r.rt.environmentNames(ctx, globalTable)
	if err != nil {
		t.Fatalf("read the global table: %v", err)
	}

	removed, err := r.rt.ScrubServerEnvironment(ctx)
	if err != nil {
		t.Fatalf("ScrubServerEnvironment: %v", err)
	}
	for _, name := range []string{"PLANTED_PEM", "PLANTED_TOKEN", "SSH_AUTH_SOCK"} {
		if !slices.Contains(removed, name) {
			t.Errorf("the scrub did not remove %s (removed %q)", name, removed)
		}
	}
	for _, name := range removed {
		if _, allowed := r.rt.paneEnv[name]; allowed {
			t.Errorf("the scrub removed allow-listed %s", name)
		}
	}
	globals, _, err := r.rt.environmentNames(ctx, globalTable)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range globals {
		if _, allowed := r.rt.paneEnv[name]; !allowed && !tmuxOwnGlobals[name] {
			t.Errorf("the global table still holds %s", name)
		}
	}
	for _, name := range globalsBefore {
		if _, allowed := r.rt.paneEnv[name]; allowed && !slices.Contains(globals, name) {
			t.Errorf("the scrub lost allow-listed %s", name)
		}
	}
	for _, name := range []string{"HOME", "PATH", "XDG_CONFIG_HOME"} {
		if !slices.Contains(globals, name) {
			t.Errorf("the global table lacks allow-listed %s after the scrub", name)
		}
	}
	sessionNames, _, err := r.rt.environmentNames(ctx, sessionTable(session))
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(sessionNames, "SSH_AUTH_SOCK") {
		t.Errorf("the session table still holds SSH_AUTH_SOCK")
	}
	if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
		t.Errorf("the pane did not survive the scrub: %+v", obs)
	}
}

// A crash between new-window creating its pane and the daemon recording that pane's locator leaves
// the pane running but no runtime record. The pane must mark its own window before the report gets
// back to the daemon, so a restarted runtime can reap it at boot (grace zero).
func TestRealTmuxReconcilesAWindowWhoseReportWasLost(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	spec := r.spec("LEGION-1", "LEGION-9", claim.RoleReviewer)
	base := r.rt.run
	dropped := false
	r.rt.run = func(ctx context.Context, argv []string) (result, error) {
		res, err := base(ctx, argv)
		if err == nil && !dropped && verb(argv) == "new-window" {
			dropped = true
			return res, errors.New("the new-window report was lost")
		}
		return res, err
	}
	if _, err := r.rt.Spawn(ctx, spec); err == nil || !strings.Contains(err.Error(), "new-window report was lost") {
		t.Fatalf("Spawn after a lost report = %v, want the injected loss", err)
	}
	r.rt.run = base
	panes := func() string {
		return r.mustTmux("list-panes", "-a", "-F", "#{pane_id}\t#{window_id}\t#{@legion_owner}\t#{pane_start_command}")
	}
	// The pane marks its window as this runtime's from its own shell, after tmux has started it, and
	// reconciliation reaps only a marked window: the start command names the worker-shim from the
	// pane's creation, so waiting for that alone let a loaded host reconcile before the mark was set.
	testwait.Until(t, "the unrecorded worker-shim pane to mark its window", paced(costlyPace, func() (string, bool) {
		listing := panes()
		for _, line := range strings.Split(listing, "\n") {
			fields := strings.SplitN(line, "\t", 4)
			if len(fields) == 4 && fields[2] == r.rt.Socket() && strings.Contains(fields[3], "worker-shim") {
				return listing, true
			}
		}
		return listing, false
	}))
	if !strings.Contains(panes(), "sleep 3600") {
		t.Fatalf("the private server has no unmarked bootstrap pane before reconciliation:\n%s", panes())
	}
	if err := r.rt.ReconcileOrphans(ctx, nil, 0); err != nil {
		t.Fatalf("ReconcileOrphans: %v", err)
	}
	if listing := panes(); strings.Contains(listing, "worker-shim") {
		t.Fatalf("the lost-report worker pane survived reconciliation:\n%s", listing)
	} else if !strings.Contains(listing, "sleep 3600") {
		t.Fatalf("reconciliation reaped the unmarked private-server bootstrap pane too:\n%s", listing)
	}
}

// What a crash between opening a pane and recording it leaves — a worker-shim pane in a live
// window, a window marked as the daemon's — is reaped once idle past the grace; a window without
// the marker is a human's and stays. A restarted daemon told of a live pane watches it.
func TestRealTmuxReconcileOrphans(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	live, err := r.rt.Spawn(ctx, r.spec("LEGION-4", "LEGION-4", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	session := r.rt.Socket()
	orphanPane := r.mustTmux("split-window", "-d", "-t", live.Tmux.Window, "-P", "-F", "#{pane_id}", "/bin/sh", "-c", "exec sleep 300 # legion worker-shim")
	orphanWindow := r.mustTmux("new-window", "-d", "-t", session, "-P", "-F", "#{window_id}", "/bin/sh", "-c", "exec sleep 300")
	r.mustTmux("set-option", "-w", "-t", orphanWindow, "@legion_owner", session)
	humans := r.mustTmux("new-window", "-d", "-t", session, "-P", "-F", "#{window_id}", "sleep 300")
	panes := func() string { return r.mustTmux("list-panes", "-a", "-F", "#{pane_id} #{window_id}") }

	if err := r.rt.ReconcileOrphans(ctx, nil, time.Hour); err != nil {
		t.Fatalf("ReconcileOrphans within the grace: %v", err)
	}
	if listing := panes(); !strings.Contains(listing, orphanPane+" ") || !strings.Contains(listing, orphanWindow) {
		t.Fatalf("something was reaped within the grace:\n%s", listing)
	}

	if err := r.rt.ReconcileOrphans(ctx, nil, 0); err != nil {
		t.Fatalf("ReconcileOrphans: %v", err)
	}
	listing := panes()
	if strings.Contains(listing, orphanPane+" ") {
		t.Errorf("the orphaned worker-shim pane %s survived:\n%s", orphanPane, listing)
	}
	if strings.Contains(listing, orphanWindow) {
		t.Errorf("the orphaned marked window %s survived:\n%s", orphanWindow, listing)
	}
	if !strings.Contains(listing, humans) {
		t.Errorf("the unmarked window %s was reaped:\n%s", humans, listing)
	}
	if obs := probe(t, r.rt, live); obs.Kind != runtime.Alive {
		t.Errorf("the recorded pane did not survive: %+v", obs)
	}

	// A restarted daemon is told of every claim it has: the live one with its pane, and a suspended
	// one with none, which holds no pane and protects nothing.
	restarted := r.newRuntime()
	known := []runtime.Known{{Claim: live.Claim, Locator: &live}, {Claim: "legion-t-LEGION-4-planner"}}
	if err := restarted.ReconcileOrphans(ctx, known, 0); err != nil {
		t.Fatalf("ReconcileOrphans after a restart: %v", err)
	}
	sweepCtx, stop := context.WithCancel(ctx)
	defer stop()
	observations, err := restarted.Observe(sweepCtx)
	if err != nil {
		t.Fatal(err)
	}
	if obs := awaitSweepReport(t, "the restarted daemon's sweep to report", observations); obs.Kind != runtime.Alive || obs.Locator.Incarnation != live.Incarnation {
		t.Errorf("the restarted daemon's sweep reported %+v, want the known pane alive", obs)
	}
}

// The sweep reports a watched process alive, then — once its pane is killed from outside — one
// final verdict, Gone or NotRecordedProcess, and then never again.
func TestRealTmuxObserveReportsGoneOnce(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	loc, err := r.rt.Spawn(ctx, r.spec("LEGION-6", "LEGION-6", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	observations, err := r.rt.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if obs := awaitSweepReport(t, "the first sweep's report", observations); obs.Kind != runtime.Alive {
		t.Fatalf("first sweep = %+v, want alive", obs)
	}
	r.mustTmux("kill-pane", "-t", loc.Tmux.Pane)
	// The kill leaves states a single probe cannot call Gone (LEGION-274, LEGION-370): Alive, from a
	// probe that read /proc before the process died; and Uncertain, a listing that failed without
	// proving the pane gone — the server's last session destroyed while the server has not yet
	// exited ("no current target"). The sweep keeps both on watch, so they converge on a final
	// verdict: Gone once the pane or the server is provably gone, or NotRecordedProcess when the
	// probe straddled the kill — the pane listed the recorded pid, and its /proc had emptied or
	// vanished by the time it was read. The supervisor takes either for the same death
	// (internal/supervise/machine.go:806), and the sweep untracks on either, so it reports either
	// once (observe.go:58-60). Each wait names the last observation, since a classifier stuck on
	// Uncertain or Alive and a sweep gone silent would otherwise fail alike. Each later sweep starts
	// once the rig's clock passes the period (nextSweep).
	var last runtime.Observation
	for final := false; !final; {
		last = r.nextSweep(t, fmt.Sprintf("the sweep to report the killed pane gone (last report: %+v)", last), observations)
		final = last.Kind == runtime.Gone || last.Kind == runtime.NotRecordedProcess
	}
	// The sweep reports only what it watches, and lets a process go right after sending its final
	// verdict (untrack): once the watch no longer holds the killed pane's incarnation, no later
	// sweep reports it again.
	testwait.Eventually(t, "the sweep to let the killed pane go after its final verdict", func() bool {
		for _, entry := range r.rt.trackedProcesses() {
			if entry.locator.Incarnation == loc.Incarnation {
				return false
			}
		}
		return true
	})
}

// A pane id or a pid is never taken as proof of the recorded process. A locator whose pane now runs
// another process — another pid, the same pid started at another moment, or something that is not
// OMP — is NotRecordedProcess, and suspending or releasing it acts on nothing: no shutdown frame
// reaches the claim's live agent, nothing is killed, and the pane's real occupant survives.
func TestRealTmuxNeverKillsAPaneThatIsNotTheRecordedProcess(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	live, err := r.rt.Spawn(ctx, r.spec("LEGION-7", "LEGION-7", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	inc, err := parseIncarnation(live.Incarnation)
	if err != nil {
		t.Fatal(err)
	}
	liveConn := r.stream.await(t, live.Claim)
	bystander := strings.Fields(r.mustTmux("new-window", "-d", "-t", r.rt.Socket(), "-P", "-F", "#{window_id} #{pane_id} #{pane_pid}", "exec sleep 300"))
	bystanderPid, _ := strconv.Atoi(bystander[2])
	bystanderTicks, alive, err := r.rt.startTicks(bystanderPid)
	if err != nil || !alive {
		t.Fatalf("read the bystander's start ticks: %v", err)
	}
	stale := func(window, pane string, pid int, ticks uint64) runtime.Locator {
		return runtime.Locator{
			Runtime:     runtime.RuntimeTmux,
			Claim:       "legion-t-LEGION-7-architect",
			Incarnation: incarnation{pid: pid, ticks: ticks}.String(),
			Tmux:        &runtime.TmuxLocator{Window: window, Pane: pane},
		}
	}
	for _, tc := range []struct {
		name   string
		loc    runtime.Locator
		detail string
	}{
		{
			name:   "another pid in the pane",
			loc:    stale(live.Tmux.Window, live.Tmux.Pane, inc.pid+100000, inc.ticks),
			detail: fmt.Sprintf("pane %s now runs pid %d (recorded pid %d start %d)", live.Tmux.Pane, inc.pid, inc.pid+100000, inc.ticks),
		},
		{
			name:   "the same pid started at another moment",
			loc:    stale(live.Tmux.Window, live.Tmux.Pane, inc.pid, inc.ticks+1),
			detail: fmt.Sprintf("pane %s runs pid %d started at %d (recorded pid %d start %d)", live.Tmux.Pane, inc.pid, inc.ticks, inc.pid, inc.ticks+1),
		},
		{
			name:   "a process that is not OMP",
			loc:    stale(bystander[0], bystander[1], bystanderPid, bystanderTicks),
			detail: fmt.Sprintf("pane %s pid %d is not running OMP (recorded pid %d start %d)", bystander[1], bystanderPid, bystanderPid, bystanderTicks),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obs := probe(t, r.rt, tc.loc)
			if obs.Kind != runtime.NotRecordedProcess || obs.Detail != tc.detail {
				t.Errorf("Probe = %+v, want not_recorded_process: %s", obs, tc.detail)
			}
			before := len(r.recorded())
			if err := r.rt.Suspend(ctx, tc.loc); err != nil {
				t.Errorf("Suspend: %v", err)
			}
			if err := r.rt.Release(ctx, runtime.Known{Claim: tc.loc.Claim, Locator: &tc.loc}); err != nil {
				t.Errorf("Release: %v", err)
			}
			if hasKillPane(r.recorded()[before:]) {
				t.Errorf("a suspend or release killed a pane that is not the recorded process")
			}
		})
	}
	// A shutdown frame would have had the live agent's shim end it and close its connection, and
	// the runtime sends one only through the stream stub, which counts what it carried: the
	// suspends and releases above have returned, so none sent one if the count is still zero.
	if sent := liveConn.shutdowns.Load(); sent != 0 {
		t.Errorf("the live agent's connection carried %d shutdown frames: a stale locator reached the claim's live agent", sent)
	}
	if obs := probe(t, r.rt, live); obs.Kind != runtime.Alive {
		t.Errorf("the live agent did not survive: %+v", obs)
	}
	if panes := r.mustTmux("list-panes", "-a", "-F", "#{pane_id}"); !strings.Contains(panes, bystander[1]) {
		t.Errorf("the bystander's pane %s was killed:\n%s", bystander[1], panes)
	}
}

// A pane verifies as its recorded process only while its command line holds the marker of a
// harness the daemon launches (Launcher.Marker): the pane's own root process is `sh -c` on the
// whole pane command, which names the harness the shim runs. A Claude Code pane verifies under a
// daemon with both launchers; the same live pane, read by a runtime whose one launcher's marker it
// does not hold, is not its recorded process, and is said not to run that launcher's harness.
func TestRealTmuxVerifiesAPaneByItsConfiguredHarnessesMarkers(t *testing.T) {
	fakeClaude := filepath.Join(t.TempDir(), "claude")
	if err := os.WriteFile(fakeClaude, []byte("#!/bin/sh\nexec sleep 300\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	claude := NewClaudeLauncher(ClaudeLaunch{Binary: fakeClaude, PluginDir: t.TempDir(), Bun: "/bin/true"})
	r := newRig(t, func(o *Options) { o.Launchers[runtime.BackendClaude] = claude })
	ctx := testwait.Context(t)
	spec := r.spec("LEGION-2", "LEGION-2", claim.RoleImplementer)
	spec.Backend = runtime.BackendClaude
	loc, err := r.rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	pid := panePid(t, loc)
	if argv := procCmdline(pid); len(argv) != 3 || argv[0] != shell || argv[1] != "-c" ||
		!strings.Contains(argv[2], " worker-shim ") || !strings.Contains(argv[2], " claude-bridge -- ") {
		t.Fatalf("the pane's root process is %q, want sh -c on the pane command running the bridge", argv)
	}
	if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
		t.Fatalf("Probe with both launchers = %+v, want alive", obs)
	}
	// Claude Code, under the bridge under the shim, runs with the role's gh bundle exactly as a pane's
	// Oh My Pi does (TestRealTmuxLifecycle): the same gh variables, and the default owner's directory
	// holding the role App's token. The stand-in execs sleep, so the process named sleep is it.
	env := procEnviron(t, descendant(t, pid, "sleep"))
	secrets := filepath.Join(r.stateDir, "secrets")
	for name, want := range map[string]string{
		"PATH":                 filepath.Join(r.stateDir, "bin") + ":" + spec.Env["PATH"],
		"GH_CONFIG_DIR":        filepath.Join(secrets, string(spec.Claim)+"-gh", "acme"),
		"LEGION_GH_OWNERS_DIR": filepath.Join(secrets, string(spec.Claim)+"-gh"),
		"LEGION_GH_PATH":       fakeGH,
		"GH_TOKEN":             "",
		"GITHUB_TOKEN":         "",
		"GH_HOST":              "",
		"CLAUDE_CONFIG_DIR":    ClaudeConfigDir(r.stateDir, spec.Claim),
	} {
		if got, ok := env[name]; !ok || got != want {
			t.Errorf("Claude Code's %s = %q (set %v), want %q", name, got, ok, want)
		}
	}
	if hosts, err := os.ReadFile(filepath.Join(env["GH_CONFIG_DIR"], ghconfig.HostsFile)); err != nil {
		t.Errorf("the Claude Code pane's hosts.yml: %v", err)
	} else if token, err := ghconfig.TokenFromHosts(hosts); err != nil || token != staticCredentialToken(spec.Role) {
		t.Errorf("the Claude Code pane's hosts.yml holds %q (%v), want %q", token, err, staticCredentialToken(spec.Role))
	}
	// Every pane's command holds "omp" (in `--append-system-prompt`), so Claude Code's own marker is
	// proven by a runtime with its launcher alone.
	claudeOnly := r.newRuntime(func(o *Options) { o.Launchers = map[runtime.Backend]Launcher{runtime.BackendClaude: claude} })
	if obs := probe(t, claudeOnly, loc); obs.Kind != runtime.Alive {
		t.Fatalf("Probe with Claude Code's launcher alone = %+v, want alive", obs)
	}
	unmarked := r.newRuntime(func(o *Options) {
		o.Launchers = map[runtime.Backend]Launcher{runtime.BackendOmp: markedLauncher("no-such-harness")}
	})
	inc, err := parseIncarnation(loc.Incarnation)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("pane %s pid %d is not running OMP (recorded pid %d start %d)", loc.Tmux.Pane, pid, pid, inc.ticks)
	if obs := probe(t, unmarked, loc); obs.Kind != runtime.NotRecordedProcess || obs.Detail != want {
		t.Errorf("Probe by a runtime whose launcher's marker the pane does not hold = %+v, want not_recorded_process: %s", obs, want)
	}
}

// markedLauncher launches nothing; its marker is the string itself.
type markedLauncher string

func (m markedLauncher) Launch(runtime.SpawnSpec, Host, string) (string, []string, error) {
	return "", nil, errors.New("markedLauncher launches nothing")
}

func (m markedLauncher) Marker() string { return string(m) }

func (m markedLauncher) SessionsDir(runtime.SpawnSpec, Host, map[string]string, string) (string, error) {
	return "", errors.New("markedLauncher keeps no sessions")
}

// A provider key reaches a pane's OMP as the daemon resolved it at boot — the secretsd key's value
// under the variable OMP reads, through the daemon-held file the real shim is pointed at — and
// reaches nothing else: not the shim's own environment, not under the secretsd key's own name, and
// no pane ever sees the secret store's config or age identity, even when the daemon's own
// environment names them.
func TestRealTmuxProviderKeysReachOMPAndNothingElse(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	bin := t.TempDir()
	stub := "#!/bin/sh\ncase \"$2:$3\" in\n" +
		"  LEGION_TEST_PROVIDER_SECRET:--no-request) echo '{\"key\":\"LEGION_TEST_PROVIDER_SECRET\",\"tier\":\"agent\"}' ;;\n" +
		"  LEGION_TEST_PROVIDER_SECRET:--value) echo 'stub-provider-value' ;;\n" +
		"  *) exit 9 ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(bin, "secrets"), []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	ageIdentity := filepath.Join(t.TempDir(), "keys.txt")
	daemonEnviron := append(slices.Clone(r.environ),
		"PATH="+bin+":"+os.Getenv("PATH"),
		"SOPS_AGE_KEY_FILE="+ageIdentity,
		"SECRETSD_CONFIG=/home/legion/.config/secretsd/config.toml",
	)
	dir, err := config.MaterializeProviderKeys([]config.ProviderKey{{Env: "LEGION_TEST_PROVIDER_ENV", Secret: "LEGION_TEST_PROVIDER_SECRET"}}, r.stateDir, daemonEnviron,
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("MaterializeProviderKeys: %v", err)
	}
	r.environ = append(r.environ, "SOPS_AGE_KEY_FILE="+ageIdentity, "SECRETSD_CONFIG=/home/legion/.config/secretsd/config.toml")
	rt := r.newRuntime(func(o *Options) { o.ProviderEnvDir = dir })
	spec := r.spec("LEGION-8", "LEGION-8", claim.RoleArchitect)

	loc, err := rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	r.daemon.awaitReady(t, spec.BootToken)
	shim := descendant(t, panePid(t, loc), "legion")
	omp := descendant(t, shim, "omp")

	ompEnv, shimEnv := procEnviron(t, omp), procEnviron(t, shim)
	if ompEnv["LEGION_TEST_PROVIDER_ENV"] != "stub-provider-value" {
		t.Errorf("OMP's LEGION_TEST_PROVIDER_ENV has %d bytes, want the resolved value", len(ompEnv["LEGION_TEST_PROVIDER_ENV"]))
	}
	if _, ok := ompEnv["LEGION_TEST_PROVIDER_SECRET"]; ok {
		t.Errorf("OMP's environment carries the secretsd key's name; it must carry the variable OMP reads")
	}
	if _, ok := shimEnv["LEGION_TEST_PROVIDER_ENV"]; ok {
		t.Errorf("the shim's own environment carries the provider key; only OMP's may")
	}
	for _, env := range []map[string]string{ompEnv, shimEnv} {
		for _, name := range []string{"SOPS_AGE_KEY_FILE", "SOPS_AGE_KEY", "SECRETSD_CONFIG"} {
			if _, ok := env[name]; ok {
				t.Errorf("a pane process carries %s", name)
			}
		}
		for name, value := range env {
			if value == ageIdentity {
				t.Errorf("a pane process's %s names the daemon's age identity", name)
			}
		}
	}
	if _, err := os.Stat(filepath.Join(ompEnv["XDG_CONFIG_HOME"], "sops", "age", "keys.txt")); !os.IsNotExist(err) {
		t.Errorf("an age identity is readable under the pane's XDG_CONFIG_HOME (stat: %v)", err)
	}
	flagged := false
	for _, argv := range r.recorded() {
		for _, word := range argv {
			if strings.Contains(word, "--provider-env-dir "+dir+" --") {
				flagged = true
			}
			if strings.Contains(word, "stub-provider-value") {
				t.Errorf("a provider key's value reached tmux's argv")
			}
		}
	}
	if !flagged {
		t.Errorf("no pane command carried --provider-env-dir %s", dir)
	}
}

// A Go pane must reach the Dispatch server its daemon is configured for. Without these two
// variables, OMP's Dispatch client reads the envoy.json of the pane's omp profile, which can name
// the operator's own Dispatch (a profile such as `legion` shared with the operator's sessions), and
// a scratch proof writes to that deployment instead.
func TestRealTmuxOMPGetsTheConfiguredDispatchURLAndTokenFile(t *testing.T) {
	ctx := testwait.Context(t)
	token := "dispatch-" + randomHex(t, 8)
	r := newRig(t, func(o *Options) {
		file, err := runtime.WriteDispatchTokenFile(o.StateDir, token)
		if err != nil {
			t.Fatalf("WriteDispatchTokenFile: %v", err)
		}
		o.DispatchURL = "http://127.0.0.1:18766"
		o.DispatchTokenFile = file
	})
	spec := r.spec("LEGION-9", "LEGION-9", claim.RoleArchitect)

	loc, err := r.rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	r.daemon.awaitReady(t, spec.BootToken)
	env := procEnviron(t, descendant(t, panePid(t, loc), "omp"))
	wantFile := filepath.Join(r.stateDir, "secrets", "dispatch-token")
	if env["DISPATCH_URL"] != "http://127.0.0.1:18766" {
		t.Errorf("OMP's DISPATCH_URL = %q, want the configured Dispatch URL", env["DISPATCH_URL"])
	}
	if env["DISPATCH_TOKEN_FILE"] != wantFile {
		t.Errorf("OMP's DISPATCH_TOKEN_FILE = %q, want %q", env["DISPATCH_TOKEN_FILE"], wantFile)
	}
	if _, ok := env["DISPATCH_TOKEN"]; ok {
		t.Errorf("OMP's environment carries DISPATCH_TOKEN; the token must stay in its file")
	}
	if info, err := os.Stat(wantFile); err != nil {
		t.Errorf("Dispatch token file: %v", err)
	} else if info.Mode().Perm() != 0o600 {
		t.Errorf("Dispatch token file mode %v, want 0600", info.Mode().Perm())
	}
	if got, _ := os.ReadFile(wantFile); string(got) != token {
		t.Errorf("Dispatch token file holds the wrong value")
	}
	for _, argv := range r.recorded() {
		for _, word := range argv {
			if strings.Contains(word, token) {
				t.Errorf("the Dispatch token reached tmux's argv")
			}
		}
	}
}

// A Go pane's bash tool must run this daemon's `legion`, not whichever `legion` the operator's PATH
// holds (a TypeScript CLI has no `handoff complete`): the launcher directory leads the pane's PATH.
// Its gh is the launcher directory's too, the `legion gh` wrapper, which runs the real gh the pane
// is told (LEGION_GH_PATH). The relay's hosts.yml links to the owner directory a command names:
// sjawhar's for `gh api repos/sjawhar/…`, the issue owner's default for a command naming none.
func TestRealTmuxPaneResolvesThisDaemonsLegionCLI(t *testing.T) {
	ctx := testwait.Context(t)
	realGH := filepath.Join(t.TempDir(), "gh")
	// The stand-in answers `legion gh`'s reads of a command's help (`[<command>] --help`) with the
	// real gh's help of that command, gh's own for none, saved beside the wrapper's own tests; the
	// shared public leak check's own read of a repository's visibility — the one call `legion gh`
	// hands gh unchecked, and the read the guard makes for every write that names a destination —
	// with a visibility; and every other run with the routed credential directory. It tells that
	// read by its argv, `api --hostname github.com repos/<slug> [--include] --jq .visibility`, as
	// the real gh would have to: `legion gh` runs gh from an allowlist of its caller's environment,
	// which holds no Legion variable naming the read. It reports `public` because that is the
	// answer which runs the whole guard over the call — a private or internal destination skips
	// the in-process rule pass — and because any other word is no visibility GitHub reports, which
	// refuses the call as a setup failure rather than letting this test read which gh ran.
	help, err := filepath.Abs(filepath.Join("..", "..", "..", "cmd", "legion", "testdata", "gh-help"))
	if err != nil {
		t.Fatal(err)
	}
	stub := "#!/bin/sh\nfor last; do :; done\n" +
		"if [ \"$last\" = --help ]; then\n" +
		"  path=$(printf '%s ' \"$@\" | sed -e 's/--help $//' -e 's/ $//' -e 's/ /_/g')\n" +
		"  exec cat '" + help + "'/\"${path:-gh}\".txt\nfi\n" +
		"case \" $* \" in\n\\ api\\ --hostname\\ github.com\\ *\\ --jq\\ .visibility\\ )\n  echo public\n  exit 0;;\nesac\n" +
		"printf 'real gh %s\\n' \"$LEGION_GH_ROUTED_DIR\"\n"
	if err := os.WriteFile(realGH, []byte(stub), 0o755); err != nil {
		t.Fatal(err)
	}
	// Every `legion gh` call passes the leak guard, and a guard that can resolve no shared public
	// leak check refuses the call. This pane stands for an operator's own machine, which under the
	// tmux runtime carries that check itself — Legion installs none there, the check arrives
	// through its own installer, and a machine without it refuses every public write. So the
	// check is put the way that installer puts it: its files under a data directory of the
	// machine's, on no PATH at all, and a pointer file naming the script under the machine's
	// configuration home, `<XDG_CONFIG_HOME>/public-leak-check/path`, which is the last of the
	// three places the guard looks (docs/deployment.md, resolveLeakCheck, leakguard's Resolve).
	// That configuration home is the daemon's own environment's, so the daemon reads the pointer
	// and no pane can: a pane's XDG_CONFIG_HOME is the daemon's home under the state directory.
	// The daemon's PUBLIC_LEAK_CHECK is emptied for the same reason the check is on no PATH —
	// each would answer before the pointer file, and a pod running these tests carries one — so
	// the pointer file is the only thing that can answer, and the pane's own
	// PUBLIC_LEAK_CHECK below reads that a real pane was told a check found that way.
	//
	// The pane is told nothing else of it: the daemon resolves it on its own machine and names
	// it for the pane (resolveLeakCheck, panePairs) — the pane's own PATH below is a decoy
	// directory and the test process's, and holds no check, so a pane that resolved for itself
	// would find none and every call would be refused. What this test reads besides that is
	// which `legion` and which gh the pane resolves, not what the guard refuses, which
	// cmd/legion's own tests read.
	if found, err := exec.LookPath(leakguardtest.CheckName); err == nil {
		t.Fatalf("this machine carries %s at %s, on the PATH the daemon is given: the daemon would resolve that one before the pointer file", leakguardtest.CheckName, found)
	}
	data := filepath.Join(t.TempDir(), ".local", "share", "public-leak-check")
	if err := os.MkdirAll(data, 0o700); err != nil {
		t.Fatal(err)
	}
	check := leakguardtest.Write(t, data, leakguardtest.Passes)
	config := t.TempDir()
	if err := os.MkdirAll(filepath.Join(config, "public-leak-check"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(config, "public-leak-check", "path"), []byte(check+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := newRig(t, func(o *Options) {
		o.GH = realGH
		o.Environ = append(slices.Clone(o.Environ), leakguard.CheckVar+"=", "XDG_CONFIG_HOME="+config)
	})
	if err := workerbin.Install(r.stateDir, r.legion, os.Getenv("PATH")); err != nil {
		t.Fatalf("workerbin.Install: %v", err)
	}
	decoy := t.TempDir()
	for _, name := range []string{"legion", "gh"} {
		if err := os.WriteFile(filepath.Join(decoy, name), []byte("#!/bin/sh\necho decoy-"+name+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	spec := r.spec("LEGION-10", "LEGION-10", claim.RoleArchitect)
	spec.Env["PATH"] = decoy + ":" + os.Getenv("PATH")

	loc, err := r.rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	r.daemon.awaitReady(t, spec.BootToken)
	env := procEnviron(t, descendant(t, panePid(t, loc), "omp"))
	bin := filepath.Join(r.stateDir, "bin")
	launcher := filepath.Join(bin, "legion")
	want := bin + ":" + spec.Env["PATH"]
	if env["PATH"] != want {
		t.Fatalf("OMP's PATH = %q, want %q", env["PATH"], want)
	}
	// The pane's own PUBLIC_LEAK_CHECK is the check the daemon resolved on its machine through
	// the pointer file, the route a real operator's box takes: the runtime told it, nothing of
	// the spec did, and neither the pane's PATH nor the daemon's holds a check of its own.
	if env[leakguard.CheckVar] != check {
		t.Fatalf("the pane's %s = %q, want the check the daemon resolved through its pointer file, %q", leakguard.CheckVar, env[leakguard.CheckVar], check)
	}
	// The agent's bash tool inherits OMP's environment: resolve and run `legion` and `gh` exactly
	// there, in a directory that is no clone of another owner's repository, as the agent's
	// workspace is not (this test's own directory is a clone of sjawhar's). PUBLIC_LEAK_CHECK is
	// copied with the rest because the guard resolves the shared check from the environment the
	// `legion gh` this shell starts was handed, and a call that resolves none is refused.
	shellEnv := make([]string, 0, 6)
	for _, name := range []string{"PATH", "HOME", "GH_CONFIG_DIR", "LEGION_GH_OWNERS_DIR", "LEGION_GH_PATH", "PUBLIC_LEAK_CHECK"} {
		shellEnv = append(shellEnv, name+"="+env[name])
	}
	out := paneShell(t, "legion and gh in the pane environment", t.TempDir(),
		"command -v legion; legion version; command -v gh; gh api repos/sjawhar/legion-smoke --jq .full_name; gh pr list", shellEnv)
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	root := runtime.GHConfigDir(r.stateDir, spec.Claim)
	if len(lines) != 5 || lines[0] != launcher || !strings.HasPrefix(lines[1], "legion ") || lines[2] != filepath.Join(bin, "gh") ||
		lines[3] != "real gh "+filepath.Join(root, "sjawhar") || lines[4] != "real gh "+filepath.Join(root, "acme") {
		t.Fatalf("pane legion and gh = %q, want the launcher %s printing the Go daemon's version, then the gh wrapper running the real gh in sjawhar's directory and then acme's", out, launcher)
	}
	if info, err := os.Stat(launcher); err != nil || info.Mode().Perm() != 0o700 {
		t.Fatalf("launcher stat = %v, %v; want mode 0700", info, err)
	}
	if _, err := os.Stat(filepath.Join(r.stateDir, "worker-bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the state directory holds a worker-bin (%v), want the launcher directory alone", err)
	}
}

// A pane's git is its launcher directory's git wrapper, which runs `legion git --after`. In the
// pane's own environment, which the agent's bash tool inherits, `command -v git` names that
// wrapper, and a commit in a new repository carries the pane's role and the session that Oh My
// Pi's shell adds (DISPATCH_HOST and DISPATCH_SESSION_ID). Install gets the pane's PATH, whose
// first git is the tests' compiled git, so a host whose own PATH leads with the image's git
// wrapper still gets a git wrapper here. The rig's spec gives the pane no git identity, so the
// shell adds one.
func TestRealTmuxAPanesGitWrapperTrailsACommit(t *testing.T) {
	ctx := testwait.Context(t)
	r := newRig(t)
	git := fixturegit.CompiledGit(t)
	spec := r.spec("LEGION-11", "LEGION-11", claim.RoleArchitect)
	spec.Env["PATH"] = filepath.Dir(git) + ":" + spec.Env["PATH"]
	if err := workerbin.Install(r.stateDir, r.legion, spec.Env["PATH"]); err != nil {
		t.Fatalf("workerbin.Install: %v", err)
	}
	loc, err := r.rt.Spawn(ctx, spec)
	if err != nil {
		t.Fatalf("Spawn: %v", err)
	}
	r.daemon.awaitReady(t, spec.BootToken)
	env := procEnviron(t, descendant(t, panePid(t, loc), "omp"))
	bin := filepath.Join(r.stateDir, "bin")
	if want := bin + ":" + spec.Env["PATH"]; env["PATH"] != want || env["LEGION_ROLE"] != "architect" {
		t.Fatalf("OMP's PATH = %q and LEGION_ROLE = %q, want %q and architect", env["PATH"], env["LEGION_ROLE"], want)
	}
	repo := filepath.Join(t.TempDir(), "repo")
	fixturegit.Isolated(t, t.TempDir()).Run(t.TempDir(), append([]string{git}, fixturegit.InitWorkTree(repo, "")[1:]...)...)
	session := "tmux-pane-" + randomHex(t, 4)
	shellEnv := make([]string, 0, 10)
	for _, name := range []string{"PATH", "HOME", "XDG_CONFIG_HOME", "LEGION_ROLE"} {
		shellEnv = append(shellEnv, name+"="+env[name])
	}
	shellEnv = append(shellEnv, "DISPATCH_HOST=omp", "DISPATCH_SESSION_ID="+session,
		"GIT_AUTHOR_NAME=Pane test", "GIT_AUTHOR_EMAIL=pane-test@example.invalid",
		"GIT_COMMITTER_NAME=Pane test", "GIT_COMMITTER_EMAIL=pane-test@example.invalid")
	out := paneShell(t, "git in the pane environment", repo, "command -v git && git commit --allow-empty -q -m pane && git log -1 --format=%B", shellEnv)
	got := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	want := []string{filepath.Join(bin, "git"), "pane", "", "Omp-Session: " + session, "Legion-Role: architect"}
	if !slices.Equal(got, want) {
		t.Fatalf("the pane's git and its commit = %q, want %q", got, want)
	}
}

// paneShell runs script under /bin/sh in dir with env alone, as the agent's bash tool runs a
// command in a pane, and answers what it printed. what names the call in a failure. The shell and
// every process it starts run in a process group of their own, which is killed once the test's
// waits give up (testwait.Context: the test binary's deadline less testwait's margin), so a call
// that never returns fails the test by name instead of holding the package until go test's alarm,
// which names nothing: one such call ran 17 minutes under load and was killed with no stack.
func paneShell(t *testing.T, what, dir, script string, env []string) []byte {
	t.Helper()
	ctx := testwait.Context(t)
	shell := exec.CommandContext(ctx, "/bin/sh", "-c", script)
	shell.Dir, shell.Env = dir, env
	shell.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	shell.Cancel = func() error { return syscall.Kill(-shell.Process.Pid, syscall.SIGKILL) }
	// A process that left the group and still holds the output pipe would keep the read open after
	// the kill; the wait for it ends here, once the test has already failed.
	shell.WaitDelay = 5 * time.Second
	started := time.Now()
	out, err := shell.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("%s did not return within %s, the test binary's deadline less testwait's margin, and its process group was killed: `%s` in %s printed %q", what, time.Since(started).Round(time.Millisecond), script, dir, out)
	}
	if err != nil {
		t.Fatalf("%s: %v: %s", what, err, out)
	}
	return out
}

// Releasing a claim lets go of everything the runtime watches for it, whether or not its process
// could be stopped: the daemon retires a worker whose agent reported its exit even when its pane
// could not be stopped, and ends a tree's root with a Release of no locator even when the root's
// exit Suspend failed. Either pane is then the orphan sweep's, never kept alive by the watch until
// it ends itself. A claim still known keeps its pane: an in-flight launch has no locator yet.
func TestRealTmuxAReleasedClaimsPaneIsTheSweeps(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	worker, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-5", claim.RoleTester))
	if err != nil {
		t.Fatalf("Spawn worker: %v", err)
	}
	root, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-3", claim.RoleArchitect))
	if err != nil {
		t.Fatalf("Spawn root: %v", err)
	}
	launching, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-6", claim.RolePlanner))
	if err != nil {
		t.Fatalf("Spawn launching: %v", err)
	}
	// Every pane lookup fails while the worker is released and the root suspended.
	run := r.rt.run
	r.rt.run = func(ctx context.Context, argv []string) (result, error) {
		if verb(argv) == "list-panes" && slices.Contains(argv, "-t") {
			return result{}, errors.New("tmux list-panes: server not answering")
		}
		return run(ctx, argv)
	}
	if err := r.rt.Release(ctx, runtime.Known{Claim: worker.Claim, Locator: &worker}); err == nil {
		t.Fatal("the worker's release succeeded with no pane lookup")
	}
	if err := r.rt.Suspend(ctx, root); err == nil {
		t.Fatal("the root's suspend succeeded with no pane lookup")
	}
	r.rt.run = run
	// The tree closes: its root is released with no locator, since its claim was suspended.
	if err := r.rt.Release(ctx, runtime.Known{Claim: root.Claim}); err != nil {
		t.Fatalf("Release of the suspended root: %v", err)
	}
	for _, loc := range []runtime.Locator{worker, root} {
		if obs := probe(t, r.rt, loc); obs.Kind != runtime.Alive {
			t.Fatalf("%s's pane is not running before the sweep: %+v", loc.Claim, obs)
		}
	}
	// Both claims are retired now; the launch is known with no locator.
	if err := r.rt.ReconcileOrphans(ctx, []runtime.Known{{Claim: launching.Claim}}, 0); err != nil {
		t.Fatalf("ReconcileOrphans: %v", err)
	}
	for _, loc := range []runtime.Locator{worker, root} {
		if obs := probe(t, r.rt, loc); obs.Kind != runtime.Gone {
			t.Errorf("%s's pane survived the sweep after its claim was released: %+v", loc.Claim, obs)
		}
	}
	if obs := probe(t, r.rt, launching); obs.Kind != runtime.Alive {
		t.Errorf("the in-flight launch's pane did not survive the sweep: %+v", obs)
	}
}

// A sweep reads the daemon's claims before it reconciles, so a claim released in between — its
// stop failed, and the daemon retired it anyway, as it does when an agent reports its exit — is
// still in that sweep's known set, with the locator of the pane its Release let go, and the sweep
// adopts the pane again. The watch it adopts is the known set's, though, not a hold: the first
// sweep whose known set no longer names the claim lets the pane go, and reaps it. A claim a sweep
// still names keeps its pane watched: a stop that failed and will be asked again.
func TestRealTmuxAPaneAStaleSweepAdoptedIsReapedByTheNextSweep(t *testing.T) {
	r := newRig(t)
	ctx := testwait.Context(t)
	worker, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-5", claim.RoleTester))
	if err != nil {
		t.Fatalf("Spawn worker: %v", err)
	}
	kept, err := r.rt.Spawn(ctx, r.spec("LEGION-3", "LEGION-6", claim.RoleReviewer))
	if err != nil {
		t.Fatalf("Spawn kept: %v", err)
	}
	staleKnown := []runtime.Known{{Claim: worker.Claim, Locator: &worker}, {Claim: kept.Claim, Locator: &kept}}
	run := r.rt.run
	r.rt.run = func(ctx context.Context, argv []string) (result, error) {
		if verb(argv) == "list-panes" && slices.Contains(argv, "-t") {
			return result{}, errors.New("tmux list-panes: server not answering")
		}
		return run(ctx, argv)
	}
	for _, loc := range []runtime.Locator{worker, kept} {
		if err := r.rt.Release(ctx, runtime.Known{Claim: loc.Claim, Locator: &loc}); err == nil {
			t.Fatalf("%s's release succeeded with no pane lookup", loc.Claim)
		}
	}
	r.rt.run = run
	if err := r.rt.ReconcileOrphans(ctx, staleKnown, 0); err != nil {
		t.Fatalf("the sweep that read the claims before the releases: %v", err)
	}
	// The worker's claim is retired now; the kept claim's stop failed, so the daemon still knows it.
	if err := r.rt.ReconcileOrphans(ctx, []runtime.Known{{Claim: kept.Claim, Locator: &kept}}, 0); err != nil {
		t.Fatalf("the next sweep: %v", err)
	}
	if obs := probe(t, r.rt, worker); obs.Kind != runtime.Gone {
		t.Errorf("the released pane survived the first sweep that no longer names its claim: %+v", obs)
	}
	if obs := probe(t, r.rt, kept); obs.Kind != runtime.Alive {
		t.Errorf("the pane of a claim the sweep still names did not survive: %+v", obs)
	}
}
