// Package testenvoy starts a real Envoy listener for a daemon test, as its own process, in place of
// the listener stand-in the daemon's other live proofs read their own publishes back from.
//
// The daemon's live-proof rig (packages/daemon/internal/daemon/RIG.md) runs it: the rig's sessions
// register with it, and what the rig's checks read of a session, a role or a stored message is
// that listener's own answer, which no stand-in's shape can stand for. Start runs the binary its
// caller names against a NATS server the caller names, as internal/intake's redelivery proof runs
// one. The rig names the listener production pins (PinnedBinary, pinned.go), built from the commit
// its image carries; this package's own tests, which hold the helper rather than any release, name
// this checkout's (`testbuild.EnvoyBinary(t, "./cmd/listener")`).
//
// It is an ordinary package rather than a _test.go file so every test package can import it; Go
// cannot share test-only code across packages. A package that builds the checkout's listener
// runs `testbuild.Main` and, where it takes the shared NATS server, `testnats.Main` from its own
// TestMain, since the binary it builds is removed by the first and the server emptied by the
// second.
package testenvoy

import (
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/sjawhar/legion/daemon/internal/testlog"
	"github.com/sjawhar/legion/daemon/internal/testnats"
	"github.com/sjawhar/legion/daemon/internal/testwait"
)

// readyTimeout bounds the wait for a started listener to report healthy: NATS connected, its
// stream reconciled and its durable bound. A listener that is not healthy by then has not been
// made ready by anything the test can wait longer for.
const readyTimeout = 60 * time.Second

// stopTimeout is how long a stopping listener has to answer SIGINT before it is killed.
const stopTimeout = 10 * time.Second

// runMarkEnv marks a process as one of a live proof's run, naming the run's scratch directory
// (scripts/e2e/lib/process-tree.sh's run_marks). The listener's environment is built here from
// nothing, so it carries the mark only when Start passes on the test process's own: with it, the
// run's teardown names the listener among the run's processes (marked_processes) and ends it.
const runMarkEnv = "LEGION_E2E_RUN"

// Options are what a test asks of the listener it starts. Every zero value leaves the helper's or
// the listener's own default.
type Options struct {
	// MachineID is ENVOY_MACHINE_ID, the machine this listener says it serves; "testenvoy" by
	// default.
	MachineID string
	// NATSSeedFile is NATS_NKEY_SEED_FILE: the file holding the nkey seed of the NATS user the
	// listener connects as, which a server with production's grants requires (the listener's own
	// user, holding core.ListenerHostPermissions). Empty connects with no credential.
	NATSSeedFile string
	// SessionAge is ENVOY_SESSION_MAX_AGE: how long the session bucket keeps a registration
	// record at all. Zero leaves the bucket's own maximum age.
	SessionAge time.Duration
}

// Listener is a running Envoy listener of one test: one process, started by Start and stopped by
// Stop or at the test's end.
type Listener struct {
	baseURL string
	output  *testlog.Buffer
	cmd     *exec.Cmd
	// exited is closed once the process has exited and its output is read to the end.
	exited chan struct{}

	// tokenFile is written on the first TokenFile call and named again after it.
	tokenFileOnce sync.Once
	tokenFile     string
}

// bearer is the token every call to a listener of this package carries (ENVOY_API_TOKEN), so no
// test reaches a listener that admits anyone.
const bearer = "testenvoy-listener-token"

// BaseURL is where the listener serves, with no trailing slash: what a daemon's `envoy_url` is
// set to.
func (l *Listener) BaseURL() string { return l.baseURL }

// Token is the bearer every call to it carries (`envoy_token_file`'s content).
func (l *Listener) Token() string { return bearer }

// TokenFile is a file holding the bearer, written once and named again for every later caller:
// the daemon reads the listener's token from a file (`envoy_token_file`), so a live proof names
// this path in its configuration rather than carrying the token through it.
func (l *Listener) TokenFile(t testing.TB) string {
	t.Helper()
	l.tokenFileOnce.Do(func() {
		path := filepath.Join(t.TempDir(), "envoy-token")
		if err := os.WriteFile(path, []byte(bearer), 0o600); err != nil {
			t.Fatalf("write the listener's token file: %v", err)
		}
		l.tokenFile = path
	})
	return l.tokenFile
}

// Output is everything the listener has written to its stdout and stderr so far, for a check that
// reads its own lines — a registration it accepted, a role it refused — and for the failure
// message of one that does not get what it waited for.
func (l *Listener) Output() string { return l.output.String() }

// Start runs the listener binary against the NATS at natsURL and returns once it reports healthy.
// It is stopped when t ends.
//
// The port is held open here, on an address of its own (testnats.ListenLoopback), and handed to
// the listener as a descriptor (ENVOY_LISTEN_FD), as internal/intake's proof does, so no other
// process of a loaded host takes the port between the kernel choosing it and the listener binding
// it.
func Start(t testing.TB, binary, natsURL string, options Options) *Listener {
	t.Helper()

	held, err := testnats.ListenLoopback()
	if err != nil {
		t.Fatalf("hold a loopback port for the listener: %v", err)
	}
	address := held.Addr().(*net.TCPAddr)
	host, port := address.IP.String(), strconv.Itoa(address.Port)

	machine := options.MachineID
	if machine == "" {
		machine = "testenvoy"
	}
	environment := []string{
		"PORT=" + port,
		"ENVOY_LISTEN_HOST=" + host,
		"ENVOY_LISTEN_FD=3",
		"ENVOY_MACHINE_ID=" + machine,
		"NATS_URLS=" + natsURL,
		"ENVOY_API_TOKEN=" + bearer,
	}
	if options.NATSSeedFile != "" {
		environment = append(environment, "NATS_NKEY_SEED_FILE="+options.NATSSeedFile)
	}
	if options.SessionAge > 0 {
		environment = append(environment, "ENVOY_SESSION_MAX_AGE="+options.SessionAge.String())
	}
	if run := os.Getenv(runMarkEnv); run != "" {
		environment = append(environment, runMarkEnv+"="+run)
	}

	listener := &Listener{
		baseURL: "http://" + net.JoinHostPort(host, port),
		output:  &testlog.Buffer{},
	}
	if err := listener.spawn(binary, environment, held.(*net.TCPListener)); err != nil {
		t.Fatalf("start the listener: %v", err)
	}
	t.Cleanup(func() { listener.Stop(t) })

	if err := listener.waitHealthy(); err != nil {
		t.Fatalf("%v\nlistener output:\n%s", err, listener.output.String())
	}
	return listener
}

// spawn starts the listener's process on held, the port's socket, which it hands the process as
// its descriptor and closes here.
func (l *Listener) spawn(binary string, environment []string, held *net.TCPListener) error {
	socket, err := held.File()
	_ = held.Close()
	if err != nil {
		return fmt.Errorf("take the held socket's descriptor: %w", err)
	}
	cmd := exec.Command(binary)
	cmd.Env = environment
	cmd.ExtraFiles = []*os.File{socket}
	cmd.Stdout, cmd.Stderr = l.output, l.output
	err = cmd.Start()
	_ = socket.Close()
	if err != nil {
		return err
	}
	l.cmd, l.exited = cmd, make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(l.exited)
	}()
	return nil
}

// Stop ends the listener before t does, for a check that drives what a daemon does while Envoy is
// not there at all, and is t's own cleanup. Stopping one that has already stopped changes nothing.
func (l *Listener) Stop(t testing.TB) {
	t.Helper()
	select {
	case <-l.exited:
		return
	default:
	}
	_ = l.cmd.Process.Signal(os.Interrupt)
	select {
	case <-l.exited:
	case <-time.After(stopTimeout):
		_ = l.cmd.Process.Kill()
		<-l.exited
		t.Errorf("the listener did not stop within %s of SIGINT:\n%s", stopTimeout, l.output.String())
	}
}

// waitHealthy returns once /healthz says healthy, and fails naming what it last read. A listener
// that exits while it is waited for is named as that, since nothing will make it healthy.
func (l *Listener) waitHealthy() error {
	client := &http.Client{Timeout: 5 * time.Second}
	var last string
	exited := false
	healthy := testwait.Holds(readyTimeout, 100*time.Millisecond, func() bool {
		select {
		case <-l.exited:
			exited = true
			return true
		default:
		}
		response, err := client.Get(l.baseURL + "/healthz")
		if err != nil {
			last = err.Error()
			return false
		}
		defer response.Body.Close()
		var health struct {
			Status string `json:"status"`
		}
		if err := json.NewDecoder(response.Body).Decode(&health); err != nil {
			last = err.Error()
			return false
		}
		last = health.Status
		return health.Status == "healthy"
	})
	switch {
	case exited:
		return fmt.Errorf("the listener exited before it was healthy")
	case !healthy:
		return fmt.Errorf("the listener was not healthy within %s; last read %q", readyTimeout, last)
	}
	return nil
}
