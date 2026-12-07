//go:build multiprocess

// As many secrets-broker processes on one Postgres as a row asks for, which is what the
// broker's Deployment runs once it carries more than one replica: two of them steadily, and
// three or four for the length of every roll. Every row here starts real cmd/cipherd binaries
// and drives them over real HTTP, because each thing it checks is a property of whole processes
// and of nothing a handler driven in-process can show: one refresh token redeemed against two
// of them at the same moment, one device code exchanged against two at the same moment, two
// processes migrating one empty database at the same moment, a retag one process is told to
// reread being enforced by the other within seconds, that fan-out spending no rate-limit token
// on the pod it reaches, and the reread rate each pod derives from the pods it counts — which
// is the one property here that two processes alone cannot show.
//
// One row takes a single process rather than a fleet, and says so: what a pod does between its
// SIGTERM and its exit — failing its health check while it goes on serving every other route,
// and finishing a request held in flight past the ten-second shutdown budget the broker used to
// have — is a property of one process and of a signal only a real one can be sent.
//
// TestAFixedSessionNameAcrossARollout starts its processes one at a time rather than as a pair,
// each with a configuration of its own, because what it drives is a rollout: two generations of
// the broker, whose configurations fix one session name for different entries, serving one
// database at once. Which process's configuration decides who holds that name is a property of
// processes that start and reserve in an order, which no single process can show.
//
// Its own build tag, and its own CI job, for the reason cmd/dispatch/multiprocess_test.go has
// its: a row here builds a binary, starts several processes, and waits for Postgres to settle
// a race between them, tens of seconds each, which go test's default per-package deadline in
// the unit lane cannot hold.
//
// Every process of a fleet carries one BROKER_PUBLIC_URL, and each test client is pinned to one
// process's real bound address while every URL it builds, signs and sends names that one public
// URL. That is not a shortcut: the broker authenticates against the URL it believes it is
// published at (api/server.go's authenticate, api/handlers_oauth.go's atPublicURL), so in
// production every pod carries its Service's URL and a load balancer picks the pod. A client per
// process, all naming the one public URL, is that load balancer — and it is the only shape in
// which a device code or a refresh token minted through one process can be presented to the
// other at all. See ciphertest.NewClient.

package main

//ci:reads packages/envoy/internal/cipher/store/migrations/* countMigrations globs ../../internal/cipher/store/migrations/*.up.sql

import (
	"context"
	"crypto/ecdsa"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"golang.org/x/oauth2"

	"github.com/sjawhar/envoy/internal/cipher/api"
	"github.com/sjawhar/envoy/internal/cipher/ciphertest"
	"github.com/sjawhar/envoy/internal/cipher/proof"
	"github.com/sjawhar/envoy/internal/cipher/secretstore/gcp"
	"github.com/sjawhar/envoy/internal/cipher/store/storetest"
	"github.com/sjawhar/envoy/internal/cipher/wire"
	"github.com/sjawhar/envoy/internal/cipherclient"
	"github.com/sjawhar/envoy/internal/oidc/oidctest"
	"github.com/sjawhar/envoy/internal/testwait"
)

const (
	// multiprocessPublicURL is the one BROKER_PUBLIC_URL both processes of a pair carry: their
	// Service's name in production, and here a name under the reserved .test domain, which
	// resolves nowhere, so a client that ever reached the network for it would fail loudly
	// instead of quietly talking to a host nobody chose.
	multiprocessPublicURL = "http://broker.test"
	// multiprocessPerson owns the fixture secret and is every machine login's person: the same
	// one on both processes, since the database they share is what knows them.
	multiprocessPerson = "ada@example.com"
	// multiprocessSecret is the agent-tier secret multiprocessPerson owns, which their own
	// sessions are granted without any approval — enough to prove a session enrolled through one
	// process is served by the other.
	multiprocessSecret      = "AUTO_READ_TOKEN"
	multiprocessSecretSlug  = "auto-read-token"
	multiprocessSecretValue = "auto-read-token-v1"
	// multiprocessNewOwner is who a retag narrows multiprocessSecret to: a person no session
	// here is, so once the retag is in force the owner's own session is "another person's
	// session" to the policy and is answered with an approval request to this person rather
	// than a grant (internal/cipher/policy's own table).
	multiprocessNewOwner = "grace@example.com"
)

// memorySecretsJSON is the secret store every broker here is started over: the memory store's file
// (BROKER_MEMORY_SECRETS_FILE) holding the one agent-tier secret, owned by owner. A row that
// retags the secret writes this same function's output with another owner, so what it writes
// differs from what the processes booted on in the owner tag and nothing else — which is what a
// retag in the real store is.
//
// Its prefix is main_test.go's own constant, the one productionEnv starts every broker here with:
// the policy loader refuses a secret under another prefix, a refusal that would show up as nothing
// but this one secret never being served, so the fixture and the configuration name one value
// rather than two that must agree.
func memorySecretsJSON(owner string) string {
	return `{"secrets": [
		{"name": "` + testSecretsPrefix + multiprocessSecretSlug + `", "tags": {"owner": "` + owner + `", "tier": "agent"}, "value": "` + multiprocessSecretValue + `"}
	]}`
}

// writeMemorySecrets writes the store's content to path, as a write to the real store would land:
// the brokers read the file again on every list and every describe, so this is the only kind of
// "the store changed" these rows can stage.
func writeMemorySecrets(t *testing.T, path, owner string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(memorySecretsJSON(owner)), 0o600); err != nil {
		t.Fatalf("write the memory secrets file %s: %v", path, err)
	}
}

// storeReads is how many times a process has read the secret store since it started: the
// read="list" and read="describe" samples of broker_policy_store_reads_total on its own metrics
// port, the one its "broker metrics listening" line names. That counter is the observable for
// "this process read the store", where the broker logs no line for a read whose secrets it
// serves. A row takes it before and after what it drives; the difference is the reads that drove.
func storeReads(t *testing.T, process *brokerProcess) int {
	t.Helper()
	reads := scrapeMetric(t, process.MetricsAddr(t), "broker_policy_store_reads_total")
	return int(reads[`read="list"`] + reads[`read="describe"`])
}

// storeReadsPerPod is storeReads for every process of the fleet, index-matched with
// fleet.Processes, read in one pass so that the counts a row does its arithmetic on are of one
// moment rather than of as many moments as there are pods.
func storeReadsPerPod(t *testing.T, fleet *brokerFleet) []int {
	t.Helper()
	reads := make([]int, len(fleet.Processes))
	for i, process := range fleet.Processes {
		reads[i] = storeReads(t, process)
	}
	return reads
}

// readsSince is how many reads each pod took between two such passes.
func readsSince(before, after []int) []int {
	reads := make([]int, len(after))
	for i := range after {
		reads[i] = after[i] - before[i]
	}
	return reads
}

// readEverywhere reports whether every pod has read the store at least once since before.
func readEverywhere(before, after []int) bool {
	for i := range after {
		if after[i] <= before[i] {
			return false
		}
	}
	return true
}

// newBrokerClient is a ciphertest.Client for a process this file started, presenting uiToken on
// the routes Dispatch's server calls. The binary under test takes its own listed caller's token
// and its own DPoP signer; ciphertest supplies neither, for the reasons its own fields give.
func newBrokerClient(t *testing.T, publicURL, addr, uiToken string) *ciphertest.Client {
	t.Helper()
	client := ciphertest.NewClient(t, publicURL, addr)
	client.UIToken = uiToken
	client.DPoP = cipherclient.NewDPoPTransport
	return client
}

// listedCaller is what makes a broker this file starts take a caller on the routes Dispatch's
// server calls: Env, which has it trust a local issuer standing in for the cluster's and list
// apiAccount as the caller "dispatch", and Token, that account's own token from that issuer.
type listedCaller struct {
	Env   []string
	Token string
}

// newListedCaller starts the issuer a listedCaller names, which lives as long as t.
func newListedCaller(t *testing.T) listedCaller {
	t.Helper()
	issuer := oidctest.New(t)
	key := issuer.PublishKey(t, "signing-key")
	return listedCaller{
		Env: []string{
			"BROKER_K8S_OIDC_ISSUER=" + issuer.URL(),
			"BROKER_K8S_OIDC_AUDIENCE=" + enrolmentAudience,
			"BROKER_API_ACCOUNTS=dispatch=" + apiAccount,
		},
		Token: accountToken(t, issuer, key, apiAccount),
	}
}

// brokerFleet is the cmd/cipherd processes of one Deployment: as many as a row asks for, serving
// one database, one memory secrets file and one BROKER_PUBLIC_URL, with a client pinned to each.
//
// The count is a row's own input rather than the two this file was fixed at, because what each
// pod derives from the pods it counts — its share of the fleet's reread budget, which the rows
// at the end measure — is a property of the fleet's size and of nothing two processes alone can
// show. Every rolling deploy of two replicas counts three pods, and sometimes four.
type brokerFleet struct {
	// DatabaseURL is the DSN every process was started with, which a row connects to directly
	// to read a table no broker route exposes.
	DatabaseURL string
	// MemorySecretsFile is the memory store's file, which every process reads again on every
	// call, so rewriting it is the write the reread row needs the store to have taken.
	MemorySecretsFile string
	// Processes and Clients are index-matched: Clients[i] drives Processes[i] and nothing else.
	// Start appends to both and Stop drops one of each, so a row that adds a pod or stops one
	// reads the fleet that is serving now rather than keeping a count of its own.
	Processes []*brokerProcess
	Clients   []*ciphertest.Client

	// binary, caller and env are what it takes to bring one more process up alongside the rest:
	// the broker to start, the one issuer and listed caller every process of this fleet trusts,
	// and whatever else the row configured all of them with.
	binary string
	caller listedCaller
	env    []string
}

// startBrokerPair starts two brokers from binary on a database of this test's own — a whole
// database rather than a schema, because the Postgres channel the reread fan-out listens on and
// the advisory lock the migration takes are both database-wide (storetest.DatabaseURL) — and
// returns once both have logged the address they bound. Neither process drains: nothing a row
// sharing this pair leaves in flight when it ends, so a drain would only make every row's
// cleanup wait out a budget it has no use for.
func startBrokerPair(t *testing.T, binary string) *brokerFleet {
	t.Helper()
	return startBrokerFleet(t, binary, make([]time.Duration, 2))
}

// startBrokerFleet starts one broker per entry of drains, each with that entry as its
// BROKER_DRAIN_SECONDS and all of them with env besides whatever every process of this file
// gets, on one database of this test's own, and returns once every one has logged the address
// it bound.
//
// No start waits for its own listening line: every process is launched before any has migrated,
// which is the state the migration row is about and which a staggered start would hide.
func startBrokerFleet(t *testing.T, binary string, drains []time.Duration, env ...string) *brokerFleet {
	t.Helper()
	fleet := &brokerFleet{
		DatabaseURL:       storetest.DatabaseURL(t),
		MemorySecretsFile: filepath.Join(t.TempDir(), "memory-secrets.json"),
		binary:            binary,
		// One issuer and one listed caller for every process, as every pod of a Deployment
		// trusts the one cluster's issuer and lists the one Dispatch.
		caller: newListedCaller(t),
		env:    env,
	}
	writeMemorySecrets(t, fleet.MemorySecretsFile, multiprocessPerson)
	for _, drain := range drains {
		fleet.Processes = append(fleet.Processes, fleet.launch(t, drain))
	}
	for _, process := range fleet.Processes {
		process.AwaitListening(t)
		fleet.Clients = append(fleet.Clients, newBrokerClient(t, multiprocessPublicURL, process.Addr, fleet.caller.Token))
	}
	return fleet
}

// launch starts one more process of the fleet and returns before it has bound, as every start
// here does.
func (f *brokerFleet) launch(t *testing.T, drain time.Duration) *brokerProcess {
	t.Helper()
	return startBroker(t, brokerOptions{
		Binary:             f.binary,
		NoWaitForListening: true,
		Env: append(append([]string{
			// These rows log machines in through the device grant, so the page a person
			// types the code into is named; it is optional and off by default.
			"BROKER_MACHINE_LOGIN_URL=" + testMachineLoginURL,
			"BROKER_DATABASE_URL=" + f.DatabaseURL,
			"BROKER_LISTEN_ADDR=127.0.0.1:0",
			"BROKER_PUBLIC_URL=" + multiprocessPublicURL,
			"BROKER_SECRETS_STORE=memory",
			"BROKER_MEMORY_SECRETS_FILE=" + f.MemorySecretsFile,
			"BROKER_DRAIN_SECONDS=" + strconv.Itoa(int(drain/time.Second)),
		}, f.caller.Env...), f.env...),
	})
}

// Start adds one more pod to a fleet that is already serving, as a rolling deploy's surge pod
// joins the two replicas it rolls, and answers its index. It drains for no time, like every
// process startBrokerPair starts, and it waits for its own listening line, which a start into
// an already-migrated database only has to bind for.
func (f *brokerFleet) Start(t *testing.T) int {
	t.Helper()
	process := f.launch(t, 0)
	process.AwaitListening(t)
	f.Processes = append(f.Processes, process)
	f.Clients = append(f.Clients, newBrokerClient(t, multiprocessPublicURL, process.Addr, f.caller.Token))
	return len(f.Processes) - 1
}

// Stop stops the fleet's process i the way a deploy stops a pod — SIGTERM, then its exit — and
// drops it and its client, so every later step of a row reads the processes still serving. Its
// broker_serving row stays behind and ages out, which is how its peers come to count one pod
// fewer (enroll.ServingClock's NotServingAfter) rather than at once.
func (f *brokerFleet) Stop(t *testing.T, i int) {
	t.Helper()
	process := f.Processes[i]
	process.Terminate(t)
	if err := process.AwaitExit(t); err != nil {
		t.Fatalf("the broker at %s exited with %v after its SIGTERM; want 0:\n%s", process.Addr, err, process.Log())
	}
	f.Processes = slices.Delete(f.Processes, i, i+1)
	f.Clients = slices.Delete(f.Clients, i, i+1)
}

// fastSweep is the BROKER_SWEEP_SECONDS the rows that watch the replica count move start their
// processes with. A pod counts the fleet at each beat of its serving clock, which beats once a
// sweep, and a stopped pod's row stops counting three sweeps after its last beat
// (leasetime.NotServingSweeps), so one second makes the whole settling of a stopped pod about four
// seconds where the default five would make it twenty. It changes nothing else about these
// brokers: the default lease is far longer than the shortest one a sweep this short allows.
const fastSweep = "BROKER_SWEEP_SECONDS=1"

// awaitRereadRate waits for process to log the reread rate it derives at replicas pods and
// answers that line, which is this process's own rate and not a figure read off a constant. The
// count a pod uses is the one its own last beat counted, so a change of the fleet reaches every
// pod within the stopped pod's ageing out (leasetime.NotServingSweeps) and one more beat.
func awaitRereadRate(t *testing.T, process *brokerProcess, replicas int) rereadRateLine {
	t.Helper()
	return testwait.Until(t, fmt.Sprintf("the broker at %s to log the reread rate it derives from %d pods", process.Addr, replicas),
		func() (rereadRateLine, bool) {
			rate, ok := rereadRateIn(process.Log())
			return rate, ok && rate.Replicas == replicas
		})
}

// backstopReloads is how many whole-namespace policy loads process has taken so far: the
// read="list" sample of broker_policy_store_reads_total on its own metrics port (storeReads).
// After its boot's own, each is the five-minute backstop behind the fan-out (policyRefresh),
// which reads every secret's tags again for its own reasons; a reread, the fan-out's included,
// is a read="describe" and moves nothing here.
func backstopReloads(t *testing.T, process *brokerProcess) int {
	t.Helper()
	return int(scrapeMetric(t, process.MetricsAddr(t), "broker_policy_store_reads_total")[`read="list"`])
}

// requireNoBackstopReload fails t once process has taken more whole-namespace loads than before
// (backstopReloads). A row that waits for what the fan-out did to a peer asks it on every turn
// of the wait: the backstop does what the fan-out does and more, so once it has run, what the
// peer serves no longer says that the fan-out reached it. It is what tells the fan-out's work
// from the backstop's, which no span of the test's could: a span says only that the backstop
// was probably not due yet.
func requireNoBackstopReload(t *testing.T, process *brokerProcess, before int, waitingFor string) {
	t.Helper()
	if reloads := backstopReloads(t, process); reloads > before {
		t.Fatalf("the process at %s took %d whole-namespace policy loads, %d before, while this row waited for %s: its backstop reload ran, which narrows the secret as the fan-out does, so the row can no longer say the fan-out reached it:\n%s",
			process.Addr, reloads, before, waitingFor, process.Log())
	}
}

// awaitFleetRereadRate waits for every process of the fleet to count the whole fleet, logs the
// rate each of them derived, and answers the one rate they must all have derived: each pod
// sizes its own bucket from its own count, and the budget those buckets share is the fleet's,
// so two pods spending against two different figures would be spending against a budget
// neither of them has.
func awaitFleetRereadRate(t *testing.T, fleet *brokerFleet) time.Duration {
	t.Helper()
	replicas := len(fleet.Processes)
	var every time.Duration
	for i, process := range fleet.Processes {
		rate := awaitRereadRate(t, process, replicas)
		t.Logf("the pod at %s derived its reread rate from %d pods: one every %s, burst %d",
			process.Addr, rate.Replicas, rate.Every, rate.Burst)
		if i == 0 {
			every = rate.Every
			continue
		}
		if rate.Every != every {
			t.Fatalf("the pod at %s refills its shared reread bucket one every %s and the pod at %s one every %s; every pod of a %d-pod fleet derives one rate from one count",
				process.Addr, rate.Every, fleet.Processes[0].Addr, every, replicas)
		}
	}
	return every
}

// spendBound is the most rereads a caller sends looking for a refusal. It is well past the
// burst of either reread bucket (ten shared, thirty per address), so a pod that refuses none of
// them is refusing at no rate at all rather than merely at a slower one.
const spendBound = 60

// rereadCaller asks one process for rereads of the fixture secret and reads what it answered,
// the Retry-After of a refusal included. ciphertest.Client answers a status and a body alone,
// and the Retry-After is the one thing in a refusal that says WHICH of the two reread buckets
// refused it: the shared bucket's rate and the per-address bucket's are always a factor of two
// apart (api.RereadLimitFor), so the header names the bucket. The route takes no credential at
// all (api's routes_table: public) and spends both buckets before it reads one, so this sends
// none and reads the 202 every caller with no proof is answered.
type rereadCaller struct {
	addr string
	url  string
	http *http.Client
}

// newRereadCaller drives process. Its connections are kept alive between calls, as a real
// caller's are, so what the row measures is the bucket and not a handshake per request.
func newRereadCaller(t *testing.T, process *brokerProcess) *rereadCaller {
	t.Helper()
	transport := &http.Transport{}
	t.Cleanup(transport.CloseIdleConnections)
	return &rereadCaller{
		addr: process.Addr,
		url:  "http://" + process.Addr + "/v1/secrets/" + multiprocessSecret + "/reread",
		http: &http.Client{Transport: transport, Timeout: 10 * time.Second},
	}
}

// send asks for one reread and answers the status and the Retry-After a refusal carried, zero
// for an answer that is not a refusal. Any status but 202 and 429 fails the row: a reread the
// broker refused for another reason says nothing about either bucket.
func (c *rereadCaller) send(t *testing.T) (status, retryAfter int) {
	t.Helper()
	resp, err := c.http.Post(c.url, "application/json", nil)
	if err != nil {
		t.Fatalf("POST %s: %v", c.url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read the answer to POST %s: %v", c.url, err)
	}
	if resp.StatusCode == http.StatusAccepted {
		return resp.StatusCode, 0
	}
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("POST %s = %d %s; want 202 or the 429 a spent reread bucket answers", c.url, resp.StatusCode, body)
	}
	if code := errorCode(t, string(body)); code != "RATE_LIMITED" {
		t.Fatalf("the pod at %s refused a reread with %s; want RATE_LIMITED", c.addr, body)
	}
	after, err := strconv.Atoi(resp.Header.Get("Retry-After"))
	if err != nil {
		t.Fatalf("the pod at %s refused a reread with Retry-After: %q, which is no number of seconds: %v",
			c.addr, resp.Header.Get("Retry-After"), err)
	}
	return resp.StatusCode, after
}

// spend asks for rereads until one is refused, and answers how many were accepted first and the
// Retry-After that refusal carried.
func (c *rereadCaller) spend(t *testing.T) (accepted, retryAfter int) {
	t.Helper()
	for sent := range spendBound {
		if status, after := c.send(t); status == http.StatusTooManyRequests {
			return sent, after
		}
	}
	t.Fatalf("the pod at %s served %d rereads one after another and refused none; want a bucket of its own to run out", c.addr, spendBound)
	return 0, 0
}

// warm asks each process for its health, so that a race run straight after measures the two
// processes' own handling of one record and not one client's TCP handshake: a client that has
// already talked to its process holds an idle keep-alive connection its next request reuses,
// while one that has not would spend a round trip opening a connection before its request was
// even sent. It is a request through the client, not a bare GET at the address, so the
// connection it leaves idle is the one every later step of the row goes out on.
func (f *brokerFleet) warm(t *testing.T) {
	t.Helper()
	for _, client := range f.Clients {
		if status, body := client.Req(t, http.MethodGet, "/healthz", nil, nil); status != http.StatusOK {
			t.Fatalf("GET /healthz at %s = %d: %s", client.Addr, status, body)
		}
	}
}

// database connects to the DSN the fleet's processes were started with, so a row can read a
// table no broker route exposes. A row reads such a row through a connection of its own rather
// than through a broker, because what it is checking is the state of the one database the
// processes share, not what any of them is willing to say about it.
func (f *brokerFleet) database(t *testing.T) *pgx.Conn {
	t.Helper()
	return connectToBroker(t, f.DatabaseURL)
}

// countRows runs a counting query on the brokers' own database and answers what it counted.
func countRows(t *testing.T, conn *pgx.Conn, query string, args ...any) int {
	t.Helper()
	var n int
	if err := conn.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

// countMigrations is how many migrations the binary embeds, counted from the directory it embeds
// (internal/cipher/store's `//go:embed all:migrations`) rather than written down here, so a
// migration added without touching this file still has to show up in the table a row reads.
func countMigrations(t *testing.T) int {
	t.Helper()
	const dir = "../../internal/cipher/store/migrations"
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("count the migrations under %s: %d files, %v", dir, len(files), err)
	}
	return len(files)
}

// soloBroker is one cmd/cipherd process on a database of its own, with a client pinned to it. The
// row about what a pod does between its SIGTERM and its exit takes one of these rather than the
// shared pair: there is no second process in what it checks, and a row that stops a process must
// not leave the pair every other row shares half stopped.
type soloBroker struct {
	Process     *brokerProcess
	Client      *ciphertest.Client
	DatabaseURL string
}

// startSoloBroker starts one broker from binary with drain as its BROKER_DRAIN_SECONDS, on a
// database and a memory secrets file of its own, and returns once it has logged the address it
// bound.
//
// Its BROKER_PUBLIC_URL is dev-broker.sh's derive-from-bind convention (http://127.0.0.1:0,
// which main resolves from the real bound address), so the one address its client dials is also
// the URL every proof that client signs names. The pair's shared public URL stands for a load
// balancer in front of two pods, and there is no second pod here to stand in front of.
func startSoloBroker(t *testing.T, binary string, drain time.Duration) *soloBroker {
	t.Helper()
	solo := &soloBroker{DatabaseURL: storetest.DatabaseURL(t)}
	memorySecretsFile := filepath.Join(t.TempDir(), "memory-secrets.json")
	writeMemorySecrets(t, memorySecretsFile, multiprocessPerson)
	caller := newListedCaller(t)
	solo.Process = startBroker(t, brokerOptions{
		Binary: binary,
		Env: append([]string{
			// As the pair's: this row logs a machine in through the device grant.
			"BROKER_MACHINE_LOGIN_URL=" + testMachineLoginURL,
			"BROKER_DATABASE_URL=" + solo.DatabaseURL,
			"BROKER_LISTEN_ADDR=127.0.0.1:0",
			"BROKER_PUBLIC_URL=http://127.0.0.1:0",
			"BROKER_SECRETS_STORE=memory",
			"BROKER_MEMORY_SECRETS_FILE=" + memorySecretsFile,
			"BROKER_DRAIN_SECONDS=" + strconv.Itoa(int(drain/time.Second)),
		}, caller.Env...),
	})
	solo.Client = newBrokerClient(t, "http://"+solo.Process.Addr, solo.Process.Addr, caller.Token)
	return solo
}

// mustRequest GETs path at addr over a connection of its own and answers the status and the body.
// A transport per call, never a client's idle keep-alive connection: what a drain is about is
// whether the listener is still ACCEPTING, which only a connection opened after the signal can
// show. Its one bound is the test binary's deadline (testwait.Context): a broker the machine's
// load slows is waited for, and one that never answers fails the row when the test gives up, with
// the error naming the request. Every caller asserts what the broker ANSWERED, so a request that
// never reached it at all is the row's failure rather than its observation.
func mustRequest(t *testing.T, addr, path string) (int, string) {
	t.Helper()
	target := "http://" + addr + path
	request, err := http.NewRequestWithContext(testwait.Context(t), http.MethodGet, target, nil)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	transport := &http.Transport{DisableKeepAlives: true}
	defer transport.CloseIdleConnections()
	resp, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	return resp.StatusCode, string(body)
}

// errorCode is the code an error answer names ({"code", "error"}, api/server.go's writeError),
// for a row that pins which refusal it got rather than only its status.
func errorCode(t *testing.T, body string) string {
	t.Helper()
	var answer struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(body), &answer); err != nil {
		t.Fatalf("read the error code out of %s: %v", body, err)
	}
	return answer.Code
}

// tokenAnswer is what one process answered a racing OAuth step with: the token pair it issued, or
// the error it refused with.
type tokenAnswer struct {
	token *oauth2.Token
	err   error
}

// describeRefusal renders what a racing step was refused with, for the line that records the
// loser's answer without pinning it: the broker's own status and body when the broker answered at
// all, and the error itself when nothing did.
func describeRefusal(err error) string {
	var retrieve *oauth2.RetrieveError
	if errors.As(err, &retrieve) {
		return fmt.Sprintf("%d %s", retrieve.Response.StatusCode, retrieve.Body)
	}
	return err.Error()
}

// releaseAnswer is what a broker answered one release of a grant's values: its status and its
// body, or the error that kept any answer from arriving.
type releaseAnswer struct {
	status int
	body   []byte
	err    error
}

// releaseValues is ciphertest.Client's GrantValues for a goroutine of a row's own: POST
// /v1/grants/{id}/values with the session's proof, on ctx, over a connection of its own to the
// client's process. It answers what happened rather than failing a test, since only the test's
// own goroutine may end it, and the release's answer, whatever it is, is what the row reads.
func releaseValues(ctx context.Context, client *ciphertest.Client, key *ecdsa.PrivateKey, enrollmentID, grantID string) releaseAnswer {
	target := client.PublicURL + "/v1/grants/" + grantID + "/values"
	signed, err := proof.Sign(key, enrollmentID, http.MethodPost, target, time.Now())
	if err != nil {
		return releaseAnswer{err: err}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, nil)
	if err != nil {
		return releaseAnswer{err: err}
	}
	request.Header.Set("Proof", signed)
	// As ciphertest.NewClient's transport: the connection goes to the client's process whatever
	// host the public URL names.
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, client.Addr)
		},
	}
	defer transport.CloseIdleConnections()
	resp, err := (&http.Client{Transport: transport}).Do(request)
	if err != nil {
		return releaseAnswer{err: err}
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return releaseAnswer{status: resp.StatusCode, body: body, err: err}
}

// race runs step against each process of the fleet at the same moment: every goroutine is
// parked on the barrier before any of them is released, so no process is given a head start.
func race[T any](fleet *brokerFleet, step func(client *ciphertest.Client) T) []T {
	answers := make([]T, len(fleet.Processes))
	var ready, done sync.WaitGroup
	start := make(chan struct{})
	for i, client := range fleet.Clients {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			answers[i] = step(client)
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	return answers
}

// TestTwoBrokers drives real broker processes on one database. Most of its rows share one pair,
// because what each of them races is a record of its own; the rows that cannot share say why and
// start what they need. Two processes migrating a database neither has migrated yet take a pair
// of their own on a fresh database; the reread row retags the pair's shared secret store and
// leaves it retagged, which only the reread rate-limit row after it reads, and that row reads
// the buckets rather than the tags; and the two drain rows each take processes and a database of
// their own. What a pod derives from the pods it counts is in none of them: a pair is two pods
// for ever, so TestABrokerFleetDerivesItsRereadRate drives that at fleets of its own. The binary
// is built once for every row here.
func TestTwoBrokers(t *testing.T) {
	// Not parallel: it holds code to an upper bound on a measured time, which the load of the package's parallel tests could push past (its draining row must see both observations and send the second SIGTERM inside the broker's 120 s drain, and hold a request in flight past oldShutdownBudget inside it).
	binary := buildBroker(t)
	pair := startBrokerPair(t, binary)
	conn := pair.database(t)

	// Two processes redeeming one refresh token at the same moment. What the loser is told
	// depends on the grace window oauthstore gives a rotated token (its refreshGrace, five
	// minutes), which exists so a client whose refresh answer was lost in transit can present the
	// token it still holds again: the second redemption lands inside that window, so it is read
	// as that retry rather than as a reuse. Nothing here pins the loser's answer — the row logs
	// it — and nothing here pins the grace either. What it does pin is what must hold whatever
	// the window is: the machine login survives, no process answers a refresh with a 5xx, and the
	// family is left with exactly one branch.
	//
	// Observed on this machine, every run: there is no loser — both processes answered 200 with a
	// token pair of their own, the second redemption read as the retry the grace exists for, and
	// its rotation ended the branch the first had started.
	t.Run("1_TwoConcurrentRefreshesOfOneRefreshToken", func(t *testing.T) {
		const host = "two-brokers-refresh"
		machineKey := ciphertest.NewSigningKey(t)
		authorization := pair.Clients[0].DeviceLogin(t, machineKey, multiprocessPerson, host)
		credentialID := pair.Clients[0].ApproveMachineLogin(t, multiprocessPerson, authorization.UserCode)
		token, err := pair.Clients[0].DeviceToken(t, machineKey, authorization)
		if err != nil {
			t.Fatalf("exchange %s's device code: %s", host, describeRefusal(err))
		}
		if token.RefreshToken == "" {
			t.Fatalf("the exchange for %s answered no refresh token, so there is nothing to race", host)
		}

		pair.warm(t)
		answers := race(pair, func(client *ciphertest.Client) tokenAnswer {
			refreshed, err := client.Refresh(t, machineKey, token)
			return tokenAnswer{token: refreshed, err: err}
		})
		for i, answer := range answers {
			if answer.err == nil {
				t.Logf("the process at %s answered the refresh with a token pair", pair.Clients[i].Addr)
				continue
			}
			var retrieve *oauth2.RetrieveError
			if !errors.As(answer.err, &retrieve) {
				t.Fatalf("refresh against %s: %v; want the broker's own answer, not a failure to reach it",
					pair.Clients[i].Addr, answer.err)
			}
			t.Logf("the process at %s refused the refresh with %s", pair.Clients[i].Addr, describeRefusal(answer.err))
			if retrieve.Response.StatusCode >= http.StatusInternalServerError {
				t.Errorf("refresh against %s = %s; a refresh two processes redeem at once must never be a server error",
					pair.Clients[i].Addr, describeRefusal(answer.err))
			}
		}

		// The machine login is still live: its credential still enrolls a session, and that
		// session is served — enrolled through one process, its request decided by the other, its
		// values released by the first.
		enrollmentID, sessionKey := pair.Clients[1].EnrollSession(t, machineKey, credentialID, host+"-session")
		grantID := pair.Clients[0].RequestAgentSecret(t, sessionKey, enrollmentID, "the refresh race left the login live", multiprocessSecret)
		if values := pair.Clients[1].GrantValues(t, sessionKey, enrollmentID, grantID); values[multiprocessSecret] != multiprocessSecretValue {
			t.Fatalf("the grant released %v, want %s=%s", values, multiprocessSecret, multiprocessSecretValue)
		}

		// One live row for the family. A rotated token stays active through its grace so the
		// retry above can present it, so "live" is the branch tip: active and never rotated. Two
		// of those would be two branches, which is what reuse detection could never tell apart
		// again.
		live := countRows(t, conn, `select count(*) from oauth_refresh_tokens
			where credential_id::text = $1 and active and grace_until is null`, credentialID)
		if live != 1 {
			t.Fatalf("the family of credential %s holds %d live refresh tokens, want exactly 1", credentialID, live)
		}
	})

	// Two processes exchanging one approved device code at the same moment. Exactly one of them
	// issues the token pair; the other is refused, and what it is refused with is logged rather
	// than pinned, because which refusal it is depends on how the two transactions interleave.
	// Observed on this machine, every run: the loser is answered 400 invalid_grant — the winner's
	// transaction had already committed, so the library found no live device code to read at all.
	// The other outcome the code names is a 500 server_error (oauth/provider.go's Token: any
	// error from hooks.Before but ErrLoginEnded), which is what the loser gets when both read the
	// device code before either commits; it is a known finding this issue does not fix. So this
	// row asserts that exactly one process won, never what the loser said — and that the record
	// is left with the one launcher credential its approval minted, never a second one some
	// losing exchange also issued.
	t.Run("2_TwoConcurrentDeviceCodeExchanges", func(t *testing.T) {
		const host = "two-brokers-device"
		machineKey := ciphertest.NewSigningKey(t)
		authorization := pair.Clients[0].DeviceLogin(t, machineKey, multiprocessPerson, host)
		credentialID := pair.Clients[0].ApproveMachineLogin(t, multiprocessPerson, authorization.UserCode)

		pair.warm(t)
		answers := race(pair, func(client *ciphertest.Client) tokenAnswer {
			token, err := client.DeviceToken(t, machineKey, authorization)
			return tokenAnswer{token: token, err: err}
		})
		won := 0
		for i, answer := range answers {
			if answer.err != nil {
				t.Logf("the process at %s refused the exchange with %s", pair.Clients[i].Addr, describeRefusal(answer.err))
				continue
			}
			won++
			t.Logf("the process at %s answered the exchange with a token pair", pair.Clients[i].Addr)
			if answer.token.AccessToken == "" || answer.token.RefreshToken == "" {
				t.Errorf("the exchange won at %s answered access token %t, refresh token %t; want both",
					pair.Clients[i].Addr, answer.token.AccessToken != "", answer.token.RefreshToken != "")
			}
			if got, _ := answer.token.Extra("credential_id").(string); got != credentialID {
				t.Errorf("the exchange won at %s named credential %q, want the approved %s", pair.Clients[i].Addr, got, credentialID)
			}
		}
		if won != 1 {
			t.Fatalf("%d of the two processes exchanged the one device code, want exactly 1", won)
		}

		credentials := countRows(t, conn, `select count(*) from launcher_credentials
			where record_id = (select record_id from launcher_credentials where id::text = $1)`, credentialID)
		if credentials != 1 {
			t.Fatalf("the machine login's record holds %d launcher credentials, want the 1 its approval minted", credentials)
		}
	})

	// Two processes migrating one database at the same moment. It takes a database of its own,
	// unmigrated: store.Migrate serializes on a database-wide advisory lock, so a pair sharing
	// the pair above's already-migrated database would race over nothing.
	//
	// The loser's wait on pg_advisory_xact_lock is unbounded by design — store.go takes it with
	// no timeout, and main.go migrates before it binds — so this row does not try to bound that
	// wait or to say which process wins. It waits for both to come up (startBrokerPair's own
	// AwaitListening, which fails if either never logs "broker listening"), asks both for their
	// health, and then reads what the two of them left in the schema table.
	//
	// What it reads there is the COMPLETE set: as many rows as the binary embeds migrations.
	// Asserting that each version appears once would assert nothing at all — version is that
	// table's primary key — and a count of its own would pass on a half-applied schema, which is
	// the outcome a race between two migrators could actually leave and the one a broker would
	// then serve requests against.
	t.Run("3_TwoProcessesMigratingAtOnce", func(t *testing.T) {
		fresh := startBrokerPair(t, binary)
		for i, process := range fresh.Processes {
			if process.Addr == "" {
				t.Fatalf("process %d never logged the address it bound:\n%s", i, process.Log())
			}
			requireHealthy(t, process.Addr)
		}

		freshConn := fresh.database(t)
		embedded := countMigrations(t)
		versions := countRows(t, freshConn, `select count(*) from broker_schema_migrations`)
		if versions != embedded {
			t.Fatalf("two brokers booted together on an empty database and broker_schema_migrations holds %d rows, want the %d migrations the binary embeds",
				versions, embedded)
		}
	})

	// A reread told to one process takes effect on the other. This is what the fan-out is for: a
	// retag that narrows who may have a secret must be in force across the whole Deployment
	// within seconds, rather than at each pod's own five-minute reload (policyRefresh in
	// main.go). One POST rereads the pod it reached and, once that pod has merged the tags it
	// read (its 200 here), tells every other pod serving the same database to do the same, over
	// Postgres LISTEN/NOTIFY (internal/cipher/reread).
	//
	// The row is the production story with its control placed before the act: the store is
	// retagged, a fresh session is STILL granted the secret by B, and only then is A told to
	// reread. So the one step that can account for B's answer changing is the notification —
	// not the write, which both processes could see at any moment and neither reads until
	// something makes it.
	//
	// The wait for B has no span of its own. The five-minute reload that is the fan-out's
	// documented backstop would narrow the secret on B too, so every turn of the wait also reads
	// B's whole-namespace loads (requireNoBackstopReload), and one taken while it waits fails the
	// row: a pass here is the notification and nothing else.
	//
	// Every ask comes from a session enrolled for the first time. requests.Machine.Create hands
	// a still-live grant back for an exact name-set match against the SAME enrollment before it
	// evaluates the policy at all, so a second ask from one enrollment would repeat the first
	// answer whatever the policy now says — forever.
	t.Run("4_ARereadOnOneProcessNarrowsTheSecretOnTheOther", func(t *testing.T) {
		const host = "two-brokers-reread"
		// A is the process the reread is sent to; B is the one that must learn of it without
		// the test ever telling it anything.
		a, b := pair.Clients[0], pair.Clients[1]
		machineKey := ciphertest.NewSigningKey(t)
		authorization := b.DeviceLogin(t, machineKey, multiprocessPerson, host)
		credentialID := b.ApproveMachineLogin(t, multiprocessPerson, authorization.UserCode)
		if _, err := b.DeviceToken(t, machineKey, authorization); err != nil {
			t.Fatalf("exchange %s's device code: %s", host, describeRefusal(err))
		}
		asks := 0
		ask := func() ciphertest.AgentSecretAnswer {
			asks++
			enrollmentID, sessionKey := b.EnrollSession(t, machineKey, credentialID, fmt.Sprintf("%s-session-%d", host, asks))
			return b.AskForAgentSecret(t, sessionKey, enrollmentID, "the reread fan-out row", multiprocessSecret)
		}

		if baseline := ask(); baseline.State != "granted" {
			t.Fatalf("before the retag, B (%s) answered a session of %s's own owner %d %s; want it granted at once",
				b.Addr, multiprocessSecret, baseline.Status, baseline.Body)
		}

		writeMemorySecrets(t, pair.MemorySecretsFile, multiprocessNewOwner)

		if control := ask(); control.State != "granted" {
			t.Fatalf("with the store retagged but nothing reread, B (%s) already answered %d %s; want it still granted — a write to the store changes what a pod serves only once something makes that pod read it again",
				b.Addr, control.Status, control.Body)
		}

		// A's reread is a session's, so its answer says what A now serves: one enrolled on A,
		// under the machine login B approved, since the two share one database.
		backstops := backstopReloads(t, pair.Processes[1])
		rereaderID, rereaderKey := a.EnrollSession(t, machineKey, credentialID, host+"-rereader")
		path := "/v1/secrets/" + multiprocessSecret + "/reread"
		signed, err := proof.Sign(rereaderKey, rereaderID, http.MethodPost, a.PublicURL+path, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		status, body := a.Req(t, http.MethodPost, path, map[string]string{"Proof": signed}, nil)
		var reread struct {
			Served bool `json:"served"`
		}
		if status != http.StatusOK || json.Unmarshal(body, &reread) != nil || !reread.Served {
			t.Fatalf("a session's POST /v1/secrets/%s/reread at A (%s) = %d %s; want 200 with the retagged secret still served, a reread that merged what it read and so fans out",
				multiprocessSecret, a.Addr, status, body)
		}
		rereadAt := time.Now()

		// Polled by asking again, which is the only observable there is: either B grants a
		// fresh session the secret at once or it does not. Every turn is two real requests to
		// B and a read of its whole-namespace loads.
		answer := testwait.Until(t, fmt.Sprintf("B (%s) to stop granting %s to a freshly enrolled session once A (%s) reread it", b.Addr, multiprocessSecret, a.Addr),
			func() (ciphertest.AgentSecretAnswer, bool) {
				answer := ask()
				requireNoBackstopReload(t, pair.Processes[1], backstops, "B to stop granting "+multiprocessSecret)
				return answer, answer.State != "granted"
			})
		t.Logf("B (%s) stopped granting %s %s after A was told to reread it, on ask %d: %d %s",
			b.Addr, multiprocessSecret, time.Since(rereadAt).Round(time.Millisecond), asks, answer.Status, answer.Body)

		// What B answers instead is pinned, not merely "something other than granted": the
		// secret is now another person's agent-tier secret, so the policy turns the ask into an
		// approval request to that person and releases nothing (internal/cipher/policy).
		if answer.Status != http.StatusOK || answer.State != "pending" || answer.GrantID != nil ||
			answer.Approver == nil || *answer.Approver != multiprocessNewOwner {
			t.Fatalf("once the retag had reached B (%s) it answered %d %s; want 200 with state pending, no grant, and %s to approve",
				b.Addr, answer.Status, answer.Body, multiprocessNewOwner)
		}
	})

	// The fan-out spends no rate-limit token on the pod it reaches. Every reread takes the
	// policy's writer lock for one store read, so the public route is capped broker-wide as well
	// as per address. Each pod divides its store's whole fleet budget by the pods it counts
	// (api.RereadOverallFor), which at the two this pair runs is a burst of ten with one back
	// every second, since one accepted reread costs a store read on every pod — the sizing
	// TestABrokerFleetDerivesItsRereadRate's first row measures. That arithmetic holds only if a
	// reread another pod's notification drives takes nothing from the receiving pod's bucket:
	// otherwise one caller hammering one pod would refuse every other pod's callers too, and the
	// fleet would spend twice what the figure says.
	//
	// So the row empties A's broker-wide bucket with a burst — which is also a burst of
	// notifications at B — waits until B has reread the secret for every one of them, and then
	// asks B for a reread of its own, which must be answered 202 straight away. A answers a reread
	// with no proof before it runs it, and sends the notification only once it has, so without
	// that wait B could answer before a single notification had reached it, and the row would pass
	// whatever a notification costs B.
	//
	// The burst is bounded well below the per-address bucket's own burst (thirty, one back every
	// two seconds at two pods, of which the row above spent one), so the 429 this row stops on
	// can only be the broker-wide bucket's. The two buckets are refused with the same body, and
	// nothing in the answer would otherwise tell them apart.
	t.Run("5_ANotificationSpendsNoRereadTokenOnTheReceivingPod", func(t *testing.T) {
		const burstBound = 20
		a, b := pair.Clients[0], pair.Clients[1]
		path := "/v1/secrets/" + multiprocessSecret + "/reread"
		// Every reread A accepts makes B read the store once, when A's notification of it
		// reaches B (peerReread).
		bReads := storeReads(t, pair.Processes[1])
		var status int
		var body []byte
		sent := 0
		for sent < burstBound && status != http.StatusTooManyRequests {
			status, body = a.Req(t, http.MethodPost, path, nil, nil)
			sent++
			if status != http.StatusAccepted && status != http.StatusTooManyRequests {
				t.Fatalf("reread %d at A (%s) = %d %s; want 202 until a bucket runs out", sent, a.Addr, status, body)
			}
		}
		if status != http.StatusTooManyRequests {
			t.Fatalf("%d rereads at A (%s) and it still answered %d %s; want the broker-wide bucket to refuse one",
				sent, a.Addr, status, body)
		}
		if code := errorCode(t, string(body)); code != "RATE_LIMITED" {
			t.Fatalf("A (%s) refused reread %d with %s; want RATE_LIMITED", a.Addr, sent, body)
		}
		refusal := string(body)
		t.Logf("A (%s) served %d rereads and refused the next: %s", a.Addr, sent-1, refusal)

		testwait.Until(t, fmt.Sprintf("B (%s) to read the store once for each of the %d notifications A (%s) sent it", b.Addr, sent-1, a.Addr),
			func() (int, bool) {
				reads := storeReads(t, pair.Processes[1]) - bReads
				return reads, reads >= sent-1
			})
		if status, body := b.Req(t, http.MethodPost, path, nil, nil); status != http.StatusAccepted {
			t.Fatalf("A (%s) refused its own next reread with %s, and B (%s) then answered a reread of its own %d %s; want 202 — the %d notifications B took from A must have spent nothing of B's bucket",
				a.Addr, refusal, b.Addr, status, body, sent-1)
		}
	})

	// What a pod does between its SIGTERM and its exit: it fails its health check at once while
	// it goes on serving every other route for the whole drain, and it finishes a request that
	// is still in flight long past the ten-second shutdown budget the broker used to have.
	//
	// One process, and a database of its own: nothing here is about two pods, and a row that
	// stops a process must not stop one the rows above share. The request held in flight is a
	// real release of a grant's values blocked where the broker's own code takes a row lock —
	// requests.Machine's auditGrantUsed takes the grant's row `for share` before it records the
	// use — so a transaction of the test's own holding that row `for update` stops a genuine
	// request inside the handler, with nothing faked and nothing sleeping in the broker.
	//
	// It is a release and not a refresh because of the bound each route works within. POST
	// /v1/oauth/token works for at most wire.OAuthDeadline, 8 seconds, which is below the old
	// shutdown budget, so a refresh held past that budget is ended by its own route, with a 500,
	// before the shutdown has anything left to finish. POST /v1/grants/{id}/values works for at
	// most wire.ReleaseDeadline, 25 seconds, which outlasts the whole hold.
	t.Run("6_ADrainingProcessFailsReadinessAndServesOn", func(t *testing.T) {
		const (
			// drain is this broker's BROKER_DRAIN_SECONDS, the longest config.Load accepts. Once
			// both observations are in, the row ends the drain with a second SIGTERM and requires
			// the broker's log to say that signal ended it. The drain's own clock still runs: a
			// stall of two minutes before the second signal ends the drain first, and the row then
			// fails by name rather than reading the shutdown as the drain.
			drain = 120 * time.Second
			// oldShutdownBudget is what main.go's shutdownTimeout was before it became the
			// write timeout: the figure this row exists to outlive.
			oldShutdownBudget = 10 * time.Second
			// holdFor is how long the blocked release stays held once the broker has logged that
			// its shutdown began: past oldShutdownBudget, counted from inside the shutdown, by a
			// margin no scheduling hiccup closes.
			holdFor = 12 * time.Second
			// releaseMargin is what the row allows the held release beside holdFor: the steps
			// from its start to the shutdown's beginning, and its commit and answer once the row
			// lets it go.
			releaseMargin = 5 * time.Second
			host          = "draining-broker"
			// secondSignalEndedTheDrain is the line boot.go's stop logs when a second signal,
			// and not the drain's clock, ends the drain.
			secondSignalEndedTheDrain = "broker: a second signal ended the drain early"
		)
		// The release's own route must outlast the hold: a route whose bound ends first ends the
		// held request with a failure of the broker's own before the row lets it go, as
		// wire.OAuthDeadline ends a refresh held this long with a 500.
		if holdFor+releaseMargin >= wire.ReleaseDeadline {
			t.Fatalf("the row holds its release %s into the shutdown, with %s beside that, and POST /v1/grants/{id}/values works for at most %s (wire.ReleaseDeadline); want holdFor and releaseMargin below that bound, which otherwise ends the release before the hold does",
				holdFor, releaseMargin, wire.ReleaseDeadline)
		}
		solo := startSoloBroker(t, binary, drain)
		// A row that fails before its first SIGTERM leaves that signal to startBroker's cleanup,
		// which would begin a two-minute drain, past its stopGrace: the broker is killed here, once
		// the row has its verdict.
		t.Cleanup(func() { _ = solo.Process.Cmd.Process.Kill() })
		machineKey := ciphertest.NewSigningKey(t)
		authorization := solo.Client.DeviceLogin(t, machineKey, multiprocessPerson, host)
		credentialID := solo.Client.ApproveMachineLogin(t, multiprocessPerson, authorization.UserCode)
		if _, err := solo.Client.DeviceToken(t, machineKey, authorization); err != nil {
			t.Fatalf("exchange %s's device code: %s", host, describeRefusal(err))
		}
		// The grant the held request releases: the machine login's session asks for the secret
		// its own person owns, which the policy grants at once.
		enrollmentID, sessionKey := solo.Client.EnrollSession(t, machineKey, credentialID, host+"-session")
		grantID := solo.Client.RequestAgentSecret(t, sessionKey, enrollmentID, "the draining broker's held release", multiprocessSecret)

		ctx := context.Background()
		holder, err := connectToBroker(t, solo.DatabaseURL).Begin(ctx)
		if err != nil {
			t.Fatalf("open the transaction that holds the grant's row: %v", err)
		}
		defer func() { _ = holder.Rollback(ctx) }()
		// Exactly one row, which is the only one there is to block on: the ask above made this
		// session's single grant, and a lock that found none would leave the release below
		// running straight through instead of waiting.
		locked, err := holder.Exec(ctx, `select 1 from grants where id=$1 for update`, grantID)
		if err != nil || locked.RowsAffected() != 1 {
			t.Fatalf("lock grant %s's row: %d rows locked, %v", grantID, locked.RowsAffected(), err)
		}
		watch := connectToBroker(t, solo.DatabaseURL)

		// Sent on a goroutine of its own, which must not end the test: releaseValues answers what
		// the broker said, or the error that kept it from saying anything, and the row reads that
		// below. Its context is made here, on the test's own goroutine.
		releaseCtx := testwait.Context(t)
		released := make(chan releaseAnswer, 1)
		releaseSent := time.Now()
		go func() { released <- releaseValues(releaseCtx, solo.Client, sessionKey, enrollmentID, grantID) }()
		// The release is really waiting on that row, not merely sent: without this the row
		// could not say anything was in flight at the signal at all, and a sleep in its place
		// would say it without knowing it.
		storetest.AwaitLockWaiters(t, watch, holder, 1)

		signalled := solo.Process.Terminate(t)

		// Inside the drain, readiness fails. Polled because the signal handler flips the flag on
		// a goroutine of its own; every turn is a real request on a connection of its own.
		var healthBody string
		health := testwait.Until(t, fmt.Sprintf("GET /healthz at %s to stop answering 200 once the SIGTERM began its drain", solo.Process.Addr),
			func() (int, bool) {
				var status int
				status, healthBody = mustRequest(t, solo.Process.Addr, "/healthz")
				return status, status != http.StatusOK
			})
		if health != http.StatusServiceUnavailable || errorCode(t, healthBody) != "SHUTTING_DOWN" {
			t.Fatalf("GET /healthz at %s after the SIGTERM = %d %s; want 503 SHUTTING_DOWN",
				solo.Process.Addr, health, healthBody)
		}
		// …and in the same breath a connection opened after that signal still gets a whole
		// answer out of a route that is not the health check. The pair is the claim: the pod
		// takes itself out of its Service's endpoints while it goes on serving the traffic the
		// kubelet is still routing to it.
		if status, body := mustRequest(t, solo.Process.Addr, "/v1/settings"); status != http.StatusOK {
			t.Fatalf("GET /v1/settings at %s, %s into its drain, = %d %s; want 200 — a draining broker serves every route but its health check",
				solo.Process.Addr, time.Since(signalled).Round(time.Millisecond), status, body)
		}
		// The drain ends here, on the row's word: a second SIGTERM, which the watchdog at the top
		// of main hands to the drain. Readiness failing above shows the first signal was taken,
		// so the two cannot merge into one pending signal. The broker logs a line only when this
		// signal, and not its clock, ends the drain, so finding that line says both answers above
		// came inside the drain.
		if err := solo.Process.Cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Fatalf("send the broker at %s its second SIGTERM: %v", solo.Process.Addr, err)
		}
		solo.Process.AwaitRecord(t, "broker shutting down", nil)
		shutdownBegan := time.Now()
		if len(recordsWith(solo.Process.Log(), secondSignalEndedTheDrain, nil)) == 0 {
			t.Fatalf("the broker at %s began its shutdown without logging %q: the second SIGTERM, which the row sent once GET /healthz had answered 503 and GET /v1/settings 200, did not end its %s drain:\n%s",
				solo.Process.Addr, secondSignalEndedTheDrain, drain, solo.Process.Log())
		}

		// This wait IS the experiment, and it is the only bare sleep in this row: the claim is
		// about a request still in flight when the old ten-second shutdown budget would have run
		// out, so the length of the wait is the thing under test rather than a stand-in for some
		// observable the row could have waited on instead.
		time.Sleep(time.Until(shutdownBegan.Add(holdFor)))
		if err := holder.Rollback(ctx); err != nil {
			t.Fatalf("let go of grant %s's row: %v", grantID, err)
		}

		answer := testwait.Receive(t, "the release held in flight across the drain to be answered", released)
		answered := time.Since(releaseSent)
		if answer.err != nil {
			t.Fatalf("the release held in flight across the drain got no answer (%v); want the broker to finish it:\n%s",
				answer.err, solo.Process.Log())
		}
		var release struct {
			Values map[string]string `json:"values"`
		}
		if answer.status != http.StatusOK || json.Unmarshal(answer.body, &release) != nil || release.Values[multiprocessSecret] != multiprocessSecretValue {
			t.Fatalf("the release held in flight across the drain was answered %d %s; want 200 releasing %s=%s, the broker finishing it:\n%s",
				answer.status, answer.body, multiprocessSecret, multiprocessSecretValue, solo.Process.Log())
		}
		if err := solo.Process.AwaitExit(t); err != nil {
			t.Fatalf("the broker exited with %v after draining; want 0:\n%s", err, solo.Process.Log())
		}
		t.Logf("the broker exited 0 %s after its first SIGTERM and %s after its shutdown began, having finished the release it was holding, which it answered %s after it was sent, inside its route's %s",
			time.Since(signalled).Round(time.Millisecond), time.Since(shutdownBegan).Round(time.Millisecond), answered.Round(time.Millisecond), wire.ReleaseDeadline)
		// The shutdown's own record says whether it finished that request inside its budget: stop
		// logs "broker: shutdown" with the error when srv.Shutdown's budget runs out first
		// (boot.go). The old ten-second budget runs out while the request is still held, and logs
		// so. Neither the answer nor the exit shows it: closing the store waits for the request's
		// connection only until the request commits, and the answer it writes after that races the
		// process's exit.
		if gaveUp := recordsWith(solo.Process.Log(), "broker: shutdown", nil); len(gaveUp) != 0 {
			t.Fatalf("the broker's shutdown gave up on the request it held (%v), which it held %s into the shutdown; want a shutdown budget that outlasts the old %s:\n%s",
				gaveUp[0]["error"], holdFor, oldShutdownBudget, solo.Process.Log())
		}

		// The control: the same binary, with the drain set to zero and nothing in flight, stopped
		// by one SIGTERM. It must log that it began a drain of 0s and exit cleanly with no second
		// signal. That shows BROKER_DRAIN_SECONDS reaches stop, so the drain the row ended above
		// came from the setting and not from its 5 s default (config.Load).
		control := startSoloBroker(t, binary, 0)
		if status, body := mustRequest(t, control.Process.Addr, "/v1/settings"); status != http.StatusOK {
			t.Fatalf("GET /v1/settings at the control broker %s before its signal = %d %s; want 200",
				control.Process.Addr, status, body)
		}
		controlSignalled := control.Process.Terminate(t)
		draining := control.Process.AwaitRecord(t, "broker draining", nil)
		if draining["drain"] != "0s" {
			t.Fatalf("the control broker at %s, with BROKER_DRAIN_SECONDS=0, began a drain of %v; want 0s:\n%s",
				control.Process.Addr, draining["drain"], control.Process.Log())
		}
		if err := control.Process.AwaitExit(t); err != nil {
			t.Fatalf("the control broker exited with %v after its SIGTERM; want 0:\n%s", err, control.Process.Log())
		}
		// Exited closes once cmd.Wait has drained the output pipe, so this is the whole log.
		if controlLog := control.Process.Log(); len(recordsWith(controlLog, "broker shutting down", nil)) == 0 {
			t.Fatalf("the control broker at %s exited without logging its shutdown:\n%s", control.Process.Addr, controlLog)
		}
		t.Logf("the control broker exited 0 %s after its one SIGTERM, having begun a drain of 0s",
			time.Since(controlSignalled).Round(time.Millisecond))
	})

	// A pod that is stopping still takes the other pods' rereads. The drain exists because new
	// requests are still routed to a pod for a while after its SIGTERM, so for that whole window
	// it is one of the pods "serving the same database" that a reread has to reach: a retag that
	// narrows who may have a secret must be in force there too, or the one pod the load balancer
	// is still choosing goes on releasing the secret under the old tags.
	//
	// Its control is row 4: the same two processes, the same fixture and the same call, with
	// neither of them signalled, put the retag on the peer within milliseconds. What this row
	// changes is the signal, and nothing else.
	t.Run("7_ADrainingPodStillTakesAPeersReread", func(t *testing.T) {
		// drain is long enough to hold the whole observation inside the window in which the pod
		// is still being sent traffic, which is what the row is about.
		const drain = 30 * time.Second
		stopping := startBrokerFleet(t, binary, []time.Duration{0, drain})
		serving, draining := stopping.Processes[0], stopping.Processes[1]

		signalled := draining.Terminate(t)
		testwait.Until(t, fmt.Sprintf("GET /healthz at the signalled process %s to answer 503 SHUTTING_DOWN", draining.Addr),
			func() (string, bool) {
				status, body := mustRequest(t, draining.Addr, "/healthz")
				return fmt.Sprintf("%d %s", status, body), status == http.StatusServiceUnavailable && errorCode(t, body) == "SHUTTING_DOWN"
			})
		if status, body := mustRequest(t, draining.Addr, "/v1/settings"); status != http.StatusOK {
			t.Fatalf("GET /v1/settings at the draining process %s = %d %s; the row is about a pod that is still serving, and this one is not",
				draining.Addr, status, body)
		}

		backstops := backstopReloads(t, draining)
		before := [2]int{storeReads(t, serving), storeReads(t, draining)}
		status, body := stopping.Clients[0].Req(t, http.MethodPost, "/v1/secrets/"+multiprocessSecret+"/reread", nil, nil)
		if status != http.StatusAccepted {
			t.Fatalf("POST /v1/secrets/%s/reread at %s = %d %s; want the 202 whose reread fans out",
				multiprocessSecret, stopping.Clients[0].Addr, status, body)
		}
		// A pod is still being sent requests for the whole of its drain, so a retag that narrows
		// who may have the secret is unenforced on a draining pod that misses the fan-out until
		// it stops accepting. The reading names both pods' reads since the call, so a wait that
		// gives up says whether the process that served it read the store at all.
		testwait.Until(t, fmt.Sprintf("the draining process %s to reread %s on the fan-out of %s's reread", draining.Addr, multiprocessSecret, stopping.Clients[0].Addr),
			func() (string, bool) {
				servingReads, drainingReads := storeReads(t, serving), storeReads(t, draining)
				requireNoBackstopReload(t, draining, backstops, "its peer's fan-out of "+multiprocessSecret)
				return fmt.Sprintf("the serving process read the store %d times since the call, the draining one %d", servingReads-before[0], drainingReads-before[1]),
					drainingReads != before[1]
			})
		t.Logf("the draining process %s reread %s %s after its SIGTERM, told by %s",
			draining.Addr, multiprocessSecret, time.Since(signalled).Round(time.Millisecond), stopping.Clients[0].Addr)
	})
}

// TestABrokerFleetDerivesItsRereadRate drives the one property of a broker fleet that two
// processes alone cannot show: the share of the fleet's reread budget each pod derives from the
// pods it counts, and what an accepted reread then costs the secret store. Every row starts a
// fleet and a database of its own at the replica count it is about — the two pods the Deployment
// runs, the three every roll of them passes through, or the four a clean roll counts — because a
// pair is two pods for ever and each of these sizings is a function of the count. The binary is
// built once for every row here.
func TestABrokerFleetDerivesItsRereadRate(t *testing.T) {
	t.Parallel()
	binary := buildBroker(t)

	// What the fleet spends of the secret store, measured rather than asserted from the
	// constants alone. Every accepted reread now costs the fleet one store read per pod — its
	// own, plus the one the fan-out drives on each peer — where before the fan-out existed it
	// cost exactly one. Halving the broker-wide bucket therefore does not hold the fleet's
	// metadata traffic where one pod's was: with N pods the fleet's accepted rereads are N ×
	// the per-pod rate and each costs N store reads, so the store sees N² × that rate however
	// the bucket is sized by halving. This row measures the per-reread cost against two, three
	// and four real processes and then does that arithmetic on the rate each of them derived.
	//
	// That rate is read from each process's own "broker reread rate" line rather than from a
	// constant of the package under test, because the rate a pod serves at is the one it
	// derived from the pods it counted and nothing a test can look up: at three pods it is one
	// reread per 2.25 s, which no constant holds. Every pod of one fleet must have derived the
	// same rate from the same count, and the row fails if two of them disagree.
	//
	// The budget it holds them to is the one the issue states: "two pods together cannot send
	// more metadata traffic than one pod was allowed to". One pod was allowed four rereads a
	// second against a store where a reread is one read (secretstore.DefaultRereadBudget, Every
	// 250ms), and one a second against Google Secret Manager (gcp.RereadBudget), where
	// gcp.RereadBudget's own comment turns that figure into the 120 metadata reads a
	// minute the public route may spend of the project's shared 600. Those two figures are the
	// product budget — the share of someone else's quota this route is allowed — not an
	// implementation detail, which is why they are written here rather than read from the
	// package whose sizing is under test.
	t.Run("1_TheFleetsStoreTrafficStaysInsideWhatOnePodWasAllowed", func(t *testing.T) {
		const (
			onePodRereadsPerSecond    = 4.0
			onePodGCPRereadsPerSecond = 1.0
		)
		// Two pods is what the Deployment runs, four is the most a clean roll of them counts
		// (api.MaxSupportedReplicas), and three is what every roll passes through.
		for _, replicas := range []int{api.MinReplicas, 3, api.MaxSupportedReplicas} {
			t.Run(fmt.Sprintf("%dPods", replicas), func(t *testing.T) {
				fleet := startBrokerFleet(t, binary, make([]time.Duration, replicas), fastSweep)
				every := awaitFleetRereadRate(t, fleet)
				before := storeReadsPerPod(t, fleet)

				status, body := fleet.Clients[0].Req(t, http.MethodPost, "/v1/secrets/"+multiprocessSecret+"/reread", nil, nil)
				if status != http.StatusAccepted {
					t.Fatalf("POST /v1/secrets/%s/reread at %s = %d %s; want the 202 that spends a token of the broker-wide bucket and whose reread fans out",
						multiprocessSecret, fleet.Clients[0].Addr, status, body)
				}
				// The counts this row does its arithmetic on are the ones the wait ends on,
				// read once each and not again: re-reading them afterwards lets a read that
				// straggled in between count too, and a fleet cost above one read per pod would
				// fail the assertion below and say the sizing was wrong when it was right. The
				// peers' reads arrive over LISTEN/NOTIFY and not on the request's own goroutine.
				since := testwait.Until(t, fmt.Sprintf("each of the %d processes to read the store after one accepted reread at %s — the fan-out is what makes a reread cost the fleet more than one read", replicas, fleet.Clients[0].Addr),
					func() ([]int, bool) {
						after := storeReadsPerPod(t, fleet)
						return readsSince(before, after), readEverywhere(before, after)
					})
				// Exactly one read per pod, named pod by pod rather than summed: a pod that
				// read twice is a defect of the fan-out, and feeding a sum larger than the
				// replica count into the arithmetic below would report it as an overspent
				// budget — a sizing failure the sizing did not cause.
				reads := 0
				for i, pod := range since {
					if pod != 1 {
						t.Fatalf("one accepted reread at %s made the pod at %s read the secret store %d times; want exactly one on every pod — its own on the pod that served the call, and the fan-out's on each peer",
							fleet.Clients[0].Addr, fleet.Processes[i].Addr, pod)
					}
					reads += pod
				}
				t.Logf("one accepted reread at %s cost the %d-pod fleet %d reads of the secret store", fleet.Clients[0].Addr, replicas, reads)

				for _, bucket := range []struct {
					name   string
					every  time.Duration
					onePod float64
				}{
					{"the shared reread bucket every pod logged", every, onePodRereadsPerSecond},
					// The Secret Manager rate is derived here rather than read off a process,
					// because no broker this file starts can mount that bucket: config.Load
					// demands a Secret Manager prefix and BROKER_SECRETS_KMS_KEY_NAME beside
					// gcp-secret-manager and refuses the BROKER_SECRETS_KMS_KEY_ARN productionEnv
					// starts every broker here with. That the live Secret Manager buckets really
					// follow the count — one reread per 9 s at three pods, and the per-address
					// bucket with them — is proven where a sizing can be mounted without a
					// process, in internal/cipher/api's reread_replicas_test.go. What this row
					// adds to that arithmetic is the one thing only real processes can measure:
					// what a single accepted reread costs the fleet.
					{"the Secret Manager bucket api.RereadOverallFor derives", api.RereadOverallFor(gcp.RereadBudget, replicas).Every, onePodGCPRereadsPerSecond},
				} {
					perPod := float64(time.Second) / float64(bucket.every)
					fleetReads := float64(replicas) * perPod * float64(reads)
					if fleetReads > bucket.onePod {
						t.Errorf("%s refills one every %s, which lets each of %d pods accept %.2f rereads a second, and one accepted reread costs the fleet %d store reads, so the fleet reads the store %.2f times a second; one pod alone was allowed %.2f. Sizing this bucket by the replica count holds the fleet's HTTP rereads where one pod's were, not its store traffic, which the fan-out multiplies by the replica count a second time.",
							bucket.name, bucket.every, replicas, perPod, reads, fleetReads, bucket.onePod)
					}
				}
			})
		}
	})

	// What a pod accepts once its burst is spent is the rate it derived, and not a rate written
	// down anywhere. At three pods the shared bucket refills one reread every 2.25 s, so a
	// twenty-second window carries eight of them; at the two-pod rate the same window would
	// carry twenty, which no rounding of the other could be read as. The row measures the live
	// bucket rather than the log line: it asks one pod for rereads as fast as a caller could
	// and counts what it accepted.
	//
	// Which bucket refused the rest is read off the refusal itself. Both reread buckets answer
	// with the same body, and the Retry-After is the only thing that tells them apart: three
	// seconds for the shared bucket at three pods (2.25 s rounded up) against five for the
	// per-address one (4.5 s). The shared bucket is the binding one for the whole row by
	// arithmetic rather than by hope — the per-address bucket starts at a burst of 30 and gains
	// one every 4.5 s while the shared one starts at 10 and gains one every 2.25 s, so the
	// shared bucket has handed out fewer tokens for the first 90 seconds, and this row takes
	// about 25.
	t.Run("2_AtThreePodsAPodAcceptsRereadsAtTheRateItDerived", func(t *testing.T) {
		const (
			replicas = 3
			// window is the span the accepted rereads are counted over: long enough that the
			// three-pod rate and the two-pod rate are eight apart rather than one apart.
			window = 20 * time.Second
			// askEvery is how often the window's caller asks. It is a fiftieth of the 2.25 s a
			// token takes to appear, so the count is quantised by far less than the one reread
			// the bound below allows for, and it is not a flood.
			askEvery = 50 * time.Millisecond
			// sharedRetryAfter is what the shared bucket's refusal carries at three pods, and
			// the per-address bucket's own 4.5 s would carry 5 (ratelimit.RetryAfterSeconds).
			sharedRetryAfter = 3
		)
		fleet := startBrokerFleet(t, binary, make([]time.Duration, replicas), fastSweep)
		every := awaitFleetRereadRate(t, fleet)
		caller := newRereadCaller(t, fleet.Processes[0])

		burst, retryAfter := caller.spend(t)
		if retryAfter != sharedRetryAfter {
			t.Fatalf("the pod at %s refused the reread after its burst with Retry-After: %d; want %d, the %s of the shared bucket a %d-pod fleet derives — another figure is another bucket refusing, and the window below would then measure that one",
				caller.addr, retryAfter, sharedRetryAfter, every, replicas)
		}
		t.Logf("the pod at %s accepted %d rereads of its burst and refused the next with Retry-After: %d", caller.addr, burst, retryAfter)

		started := time.Now()
		accepted := 0
		for time.Since(started) < window {
			time.Sleep(askEvery)
			status, retryAfter := caller.send(t)
			if status == http.StatusAccepted {
				accepted++
				continue
			}
			if retryAfter != sharedRetryAfter {
				t.Fatalf("%s into the window the pod at %s refused a reread with Retry-After: %d; want %d — the row counts what the shared bucket of a %d-pod fleet accepts, and another bucket refusing would be counting something else",
					time.Since(started).Round(time.Millisecond), caller.addr, retryAfter, sharedRetryAfter, replicas)
			}
		}
		measured := time.Since(started)
		want := int(measured / every)
		atTwoPods := int(measured / api.DefaultRereadOverallLimit.Every)
		if accepted < want-1 || accepted > want+1 {
			t.Fatalf("with its burst spent, the pod at %s accepted %d rereads in %s; want %d ± 1, which is one every %s, the rate it derived from %d pods. The rate two pods get would have carried %d.",
				caller.addr, accepted, measured.Round(time.Millisecond), want, every, replicas, atTwoPods)
		}
		t.Logf("with its burst spent, the pod at %s accepted %d rereads in %s: one every %s, the %d-pod rate, where two pods would have carried %d",
			caller.addr, accepted, measured.Round(time.Millisecond), every, replicas, atTwoPods)
	})

	// The refusal a caller is given follows the pods the broker counts, up and back down again.
	// A rolling deploy of two replicas counts three pods for the length of the roll — the surge
	// pod serves while the pod it replaces drains — so both counts are states production is
	// really in, and a caller refused during a roll is told to come back in three seconds
	// rather than in one.
	//
	// Each value is observed once, at the count it belongs to, by spending the shared bucket
	// and reading the refusal: three at three pods, one at two.
	//
	// Coming back down is not immediate, and the row waits out what the design states rather
	// than a figure of its own: the stopped pod's row has to age past its not_serving_after
	// (leasetime.NotServingSweeps sweeps) and each surviving pod has to beat once more. At
	// BROKER_SWEEP_SECONDS=1 that is about four seconds, and the wait ends on the surviving
	// pods' own log lines rather than on a clock.
	t.Run("3_TheRereadRefusalFollowsThePodCountUpAndBackDown", func(t *testing.T) {
		const (
			// atThreePods is 2.25 s rounded up, and atTwoPods the one second
			// api.DefaultRereadOverallLimit, the default store's sizing at two pods, refills at.
			atThreePods = 3
			atTwoPods   = 1
		)
		fleet := startBrokerFleet(t, binary, make([]time.Duration, api.MinReplicas), fastSweep)
		caller := newRereadCaller(t, fleet.Processes[0])

		surge := fleet.Start(t)
		awaitFleetRereadRate(t, fleet)
		if burst, retryAfter := caller.spend(t); retryAfter != atThreePods {
			t.Fatalf("with a third pod serving beside the two, the pod at %s served %d rereads and refused the next with Retry-After: %d; want %d",
				caller.addr, burst, retryAfter, atThreePods)
		}
		t.Logf("with a third pod serving, the pod at %s refused a reread with Retry-After: %d", caller.addr, atThreePods)

		stopped := fleet.Processes[surge].Addr
		fleet.Stop(t, surge)
		stoppedAt := time.Now()
		awaitFleetRereadRate(t, fleet)
		t.Logf("the two pods left counted the fleet again %s after the pod at %s was stopped",
			time.Since(stoppedAt).Round(time.Millisecond), stopped)
		if burst, retryAfter := caller.spend(t); retryAfter != atTwoPods {
			t.Fatalf("once the stopped pod had aged out of the count, the pod at %s served %d rereads and refused the next with Retry-After: %d; want %d",
				caller.addr, burst, retryAfter, atTwoPods)
		}
		t.Logf("once the third pod had aged out of the count, the pod at %s refused a reread with Retry-After: %d", caller.addr, atTwoPods)
	})
}

// The rollout's cast: three accounts listed in both generations' configurations for one project
// and one person, which differ in nothing but which of them the configuration fixes rolloutSession
// for. The old configuration fixes it for oldEntryAccount's entry and the new one re-points it to
// newEntryAccount's; podAccount's entry fixes no name in either, so it is the stranger that asks
// for the name and the caller of an exchange that has nothing to do with it.
const (
	oldEntryAccount = "system:serviceaccount:example-ns:example-daemon"
	newEntryAccount = "system:serviceaccount:example-ns:example-scheduler"
	rolloutSession  = "example-daemon-session"
	// oldEntryPrincipal and newEntryPrincipal are who those entries' pods write as, which is
	// what oauth_session_bindings records as a name's holder (exchange's accountPrincipal).
	oldEntryPrincipal = "account:" + oldEntryAccount
	newEntryPrincipal = "account:" + newEntryAccount
	// takeoverWarning is what a broker logs once an exchange has taken a fixed name from the
	// principal holding it, the one line that says a name moved; leftWarning is what it logs when
	// the first exchange it serves finds a name its configuration fixes held by another principal,
	// and leaves it with that holder (oauth's exchangeGrant and reserveSessions).
	takeoverWarning = "broker: the token exchange took a session name the configuration fixes from its holder"
	leftWarning     = "broker: the token exchange left a session name the configuration fixes with its holder until the entry claims it"
)

// rolloutAccounts is BROKER_EXCHANGE_ACCOUNTS for one generation of the rollout: the three
// accounts, with rolloutSession fixed for fixer's entry and for no other.
func rolloutAccounts(fixer string) string {
	entries := make([]string, 0, 3)
	for _, account := range []string{oldEntryAccount, newEntryAccount, podAccount} {
		entry := account + "=" + project + "=" + person
		if account == fixer {
			entry += "=" + rolloutSession
		}
		entries = append(entries, entry)
	}
	return strings.Join(entries, " ")
}

// rolloutRegistrars is BROKER_POD_REGISTRARS for both generations of the rollout:
// registrarAccount, which registers each pod that asks for a name its entry at the serving
// process does not fix, listed as the registrar of each of the three accounts' pods, since a
// row's exchange may be any of the three's. oldEntryAccount is registrarAccount's own account, so
// that entry pairs an account with itself, as the entry of a daemon registering the sibling pods
// of its own account does; a registrar's token bound to no pod is refused no pod of its account.
func rolloutRegistrars() string {
	entries := make([]string, 0, 3)
	for _, account := range []string{oldEntryAccount, newEntryAccount, podAccount} {
		entries = append(entries, registrarAccount+"="+account)
	}
	return strings.Join(entries, " ")
}

// rolloutBroker is one process of the rollout: what its messages call it, the account its
// configuration fixes rolloutSession for, the process whose log a row reads, and a client of that
// process's own address.
type rolloutBroker struct {
	name    string
	fixer   string
	process *brokerProcess
	client  *liveBroker
}

// TestAFixedSessionNameAcrossARollout drives a rollout that re-points a fixed session name, on
// real broker processes and one database: the configuration of the process serving a claim
// decides who the name is for, so no process reserving its own configuration's names at its first
// exchange takes a name from another principal. Its rows run in order and each starts from the
// database the one before it left: a stranger asks for the name before its entry ever has, two
// processes of the old generation then serve that entry by turns, the rollout comes next, and
// last what the two generations do to each other until the last old-configuration process stops.
// Every process is started with no drain, since nothing is in flight when one is stopped.
func TestAFixedSessionNameAcrossARollout(t *testing.T) {
	t.Parallel()
	binary := buildBroker(t)
	databaseURL := storetest.URL(t)
	conn := connectToBroker(t, databaseURL)
	cluster, github := oidctest.New(t), oidctest.New(t)
	clusterKey := cluster.PublishKey(t, "cluster-key")
	github.PublishKey(t, "github-key")
	key := proofKey(t)

	// start starts a process of the generation whose configuration fixes rolloutSession for
	// fixer, on the one database, living as long as t: exchangeEnv with that generation's
	// accounts, and the registrar listed for each of them, in place of its own, a later value of
	// a variable being the one a process gets, as startBroker's own Env takes precedence over
	// productionEnv.
	start := func(t *testing.T, name, fixer string) rolloutBroker {
		t.Helper()
		process := startBroker(t, brokerOptions{Binary: binary, Env: append(exchangeEnv(t, databaseURL, cluster, github, longAccessSeconds),
			"BROKER_EXCHANGE_ACCOUNTS="+rolloutAccounts(fixer), "BROKER_POD_REGISTRARS="+rolloutRegistrars())})
		return rolloutBroker{name: fmt.Sprintf("%s (%s)", name, process.Addr), fixer: fixer, process: process, client: newLiveBroker(process.Addr, key)}
	}
	// exchange is a pod of account exchanging its projected token at broker for a token under
	// session, each pod a fresh one, as each replica of a Deployment's is. A pod whose entry at
	// that process fixes no name is registered for the one it asks for first, as its deployment's
	// daemon registers it: what every row here is about is who a fixed name belongs to, so no row
	// may turn on a registration the deployment would have made.
	registrarToken := accountToken(t, cluster, clusterKey, registrarAccount)
	pods := 0
	exchange := func(t *testing.T, broker rolloutBroker, account, session string) (int, map[string]any) {
		t.Helper()
		pods++
		uid := fmt.Sprintf("rollout-pod-%d", pods)
		if account != broker.fixer {
			broker.client.registered(t, mintPodToken(t, cluster, clusterKey, account, enrolmentAudience, uid), session, registrarToken)
		}
		return broker.client.exchange(t, exchangeForm(mintPodToken(t, cluster, clusterKey, account, exchangeAudience, uid), session))
	}
	refusedTheName := func(status int, body map[string]any) bool {
		description, _ := body["error_description"].(string)
		return status == http.StatusBadRequest && body["error"] == "invalid_grant" && body["access_token"] == nil &&
			strings.Contains(description, "The session name '"+rolloutSession+"' belongs to another identity")
	}

	old := start(t, "the old-configuration process", oldEntryAccount)

	// Reserving takes no name from another principal any more, so it is worth showing that it
	// still does the one thing it is there for: the first exchange this database ever sees is a
	// stranger's, asking for the name the process's configuration fixes for an entry none of
	// whose pods has exchanged, and the reservation that exchange makes first is all that can
	// refuse it.
	t.Run("1_AStrangerIsRefusedAFixedNameItsEntryHasNeverClaimed", func(t *testing.T) {
		status, body := exchange(t, old, podAccount, rolloutSession)
		if !refusedTheName(status, body) {
			t.Fatalf("%s answered the first exchange it served, a pod of %s asking for %s, which its configuration fixes for %s, whose pods have never exchanged, %d %v; want 400 invalid_grant naming the name another identity's",
				old.name, podAccount, rolloutSession, oldEntryAccount, status, body)
		}
		if holder, fixed := sessionHolder(t, conn, rolloutSession); holder != oldEntryPrincipal || !fixed {
			t.Fatalf("after the stranger was refused, %s is held by %q (the configuration's hold: %t); want %s, held for as long as the configuration fixes it",
				rolloutSession, holder, fixed, oldEntryPrincipal)
		}
	})

	// The no-thrash property, which taking the name at the claim must not cost: two processes of
	// one generation, both fixing the name for one entry, serve that entry's exchanges by turns,
	// the second process's first exchange among them. The name never moves, and neither process
	// logs that it took it.
	t.Run("2_TwoProcessesOfOneGenerationNeverTakeTheNameFromEachOther", func(t *testing.T) {
		twin := start(t, "a second old-configuration process", oldEntryAccount)
		for turn, broker := range []rolloutBroker{old, twin, old, twin} {
			status, body := exchange(t, broker, oldEntryAccount, rolloutSession)
			if status != http.StatusOK || body["access_token"] == nil {
				t.Fatalf("turn %d: %s answered a pod of %s asking for %s, which its configuration fixes for that account, %d %v; want 200 with an access token",
					turn+1, broker.name, oldEntryAccount, rolloutSession, status, body)
			}
			if holder, fixed := sessionHolder(t, conn, rolloutSession); holder != oldEntryPrincipal || !fixed {
				t.Fatalf("turn %d: after %s served it, %s is held by %q (the configuration's hold: %t); want %s throughout",
					turn+1, broker.name, rolloutSession, holder, fixed, oldEntryPrincipal)
			}
		}
		for _, broker := range []rolloutBroker{old, twin} {
			awaitLogCaughtUp(t, broker.process)
			if took := recordsWith(broker.process.Log(), takeoverWarning, nil); len(took) != 0 {
				t.Errorf("%s logged that it took a fixed name from its holder, where both processes fix it for the one entry they served: %v",
					broker.name, took)
			}
		}
	})

	// The rollout. A process of the new configuration starts and serves the entry that
	// configuration re-points the name to, which takes it from the old entry and says so. Then a
	// process of the old configuration starts and serves an exchange of its own, as one restarted
	// mid-rollout would; its first exchange reserves its configuration's names, which once took
	// this one back and left the new entry refused its own name until a process restarted. After
	// it, the new entry still has the name and the old one, no longer fixed for it, does not.
	t.Run("3_AnOldProcessStartedMidRolloutLeavesTheNameWithTheNewEntry", func(t *testing.T) {
		next := start(t, "the new-configuration process", newEntryAccount)
		status, body := exchange(t, next, newEntryAccount, rolloutSession)
		if status != http.StatusOK || body["access_token"] == nil {
			t.Fatalf("%s answered a pod of %s asking for %s, which its configuration re-points to that account, %d %v; want 200 with an access token",
				next.name, newEntryAccount, rolloutSession, status, body)
		}
		if holder, fixed := sessionHolder(t, conn, rolloutSession); holder != newEntryPrincipal || !fixed {
			t.Fatalf("after %s served the re-pointed entry, %s is held by %q (the configuration's hold: %t); want %s",
				next.name, rolloutSession, holder, fixed, newEntryPrincipal)
		}
		// The take is logged, naming both principals. This is also what makes the absence of the
		// line anywhere else in this test mean something: it is the line a take logs.
		next.process.Await(t, takeoverWarning)
		if took := recordsWith(next.process.Log(), takeoverWarning, nil); len(took) != 1 ||
			!carries(took[0], map[string]any{"from": oldEntryPrincipal, "to": newEntryPrincipal}) {
			t.Fatalf("%s logged %d takeovers %v; want exactly one, from %s to %s", next.name, len(took), took, oldEntryPrincipal, newEntryPrincipal)
		}

		restarted := start(t, "an old-configuration process restarted mid-rollout", oldEntryAccount)
		if status, body := exchange(t, restarted, podAccount, "example-worker-session"); status != http.StatusOK || body["access_token"] == nil {
			t.Fatalf("%s answered the first exchange it served, a pod of %s under a name of its own, %d %v; want 200 — that first exchange is when it reserves, and one it refused would say nothing about what reserving did",
				restarted.name, podAccount, status, body)
		}
		if holder, fixed := sessionHolder(t, conn, rolloutSession); holder != newEntryPrincipal || !fixed {
			t.Errorf("after %s served its first exchange, %s is held by %q (the configuration's hold: %t); want it still %s's: reserving at an old-configuration process takes no name another principal holds",
				restarted.name, rolloutSession, holder, fixed, newEntryPrincipal)
		}
		if status, body := exchange(t, next, newEntryAccount, rolloutSession); status != http.StatusOK || body["access_token"] == nil {
			t.Errorf("after %s started and served, %s answered a pod of %s asking for %s, which its configuration fixes for that account, %d %v; want 200 — the entry a configuration fixes a name for is never refused its own name by a process started with another",
				restarted.name, next.name, newEntryAccount, rolloutSession, status, body)
		}
		if status, body := exchange(t, next, oldEntryAccount, rolloutSession); !refusedTheName(status, body) {
			t.Errorf("after %s started and served, %s answered a pod of %s, for which its configuration fixes no name, asking for %s, %d %v; want 400 invalid_grant naming the name another identity's",
				restarted.name, next.name, oldEntryAccount, rolloutSession, status, body)
		}
		awaitLogCaughtUp(t, restarted.process)
		log := restarted.process.Log()
		if took := recordsWith(log, takeoverWarning, nil); len(took) != 0 {
			t.Errorf("%s logged that it took a fixed name from its holder: %v", restarted.name, took)
		}
		if left := recordsWith(log, leftWarning, nil); len(left) != 1 ||
			!carries(left[0], map[string]any{"holder": newEntryPrincipal, "entry": oldEntryPrincipal}) {
			t.Errorf("%s logged %d names left with their holder %v; want exactly one, %s left with %s until %s claims it",
				restarted.name, len(left), left, rolloutSession, newEntryPrincipal, oldEntryPrincipal)
		}
	})

	// What the rollout does while both generations are still live, as they are until the last
	// old-configuration process stops: each configuration says the name is its own entry's, and
	// each process acts on its own. The old entry exchanging at the old-configuration process that
	// survived the rows above takes the name back, and that process logs the take; the new entry
	// exchanging at a new-configuration process takes it again and logs it the same way; and so on
	// by turns, neither entry refused at any of them. While the old entry holds the name, a
	// new-configuration process answers it 200 for the name too, although its configuration fixes
	// nothing for that entry: a claim by the holder is the holder's whichever process serves it,
	// and the serving process's configuration decides only who may take the name from a holder.
	// It is bounded by the rollout: once no old-configuration process serves, the new entry's next
	// exchange takes the name for the last time, it stays with the new entry, and the old entry is
	// refused it.
	t.Run("4_UntilTheLastOldProcessStopsTheEntriesTakeTheNameByTurnsAndItsHolderIsAnsweredOnEveryProcess", func(t *testing.T) {
		claim := func(broker rolloutBroker, account, why string) {
			t.Helper()
			if status, body := exchange(t, broker, account, rolloutSession); status != http.StatusOK || body["access_token"] == nil {
				t.Fatalf("%s answered a pod of %s asking for %s, %s, %d %v; want 200 with an access token",
					broker.name, account, rolloutSession, why, status, body)
			}
		}
		requireHolder := func(after, want string) {
			t.Helper()
			if holder, fixed := sessionHolder(t, conn, rolloutSession); holder != want || !fixed {
				t.Fatalf("after %s, %s is held by %q (the configuration's hold: %t); want %s, held for as long as a configuration fixes it",
					after, rolloutSession, holder, fixed, want)
			}
		}
		// requireTakes fails unless broker has logged exactly want takes in all, the last moving
		// the name from from to to. It counts once broker's log has caught up (awaitLogCaughtUp),
		// so a count that must not have grown still reads every take logged so far, and a take
		// logged where none was expected shows up at this count.
		requireTakes := func(broker rolloutBroker, want int, from, to string) {
			t.Helper()
			awaitLogCaughtUp(t, broker.process)
			took := recordsWith(broker.process.Log(), takeoverWarning, nil)
			if len(took) != want || want > 0 &&
				!carries(took[want-1], map[string]any{"from": from, "to": to}) {
				t.Fatalf("%s logged %d takeovers %v; want %d, the last from %s to %s", broker.name, len(took), took, want, from, to)
			}
		}

		// The surviving old-configuration process is the first row's, which has taken nothing
		// yet. The new-configuration process of this row reserves at its first exchange, the new
		// entry's own on the name the last row left that entry holding, so it starts the turns
		// from a fleet at rest: it takes nothing and leaves nothing with another holder.
		next := start(t, "a new-configuration process", newEntryAccount)
		claim(next, newEntryAccount, "which its configuration fixes for that account and that account already holds")
		requireHolder(next.name+" served the new entry's first exchange there", newEntryPrincipal)
		requireTakes(old, 0, "", "")
		requireTakes(next, 0, "", "")
		if left := recordsWith(next.process.Log(), leftWarning, nil); len(left) != 0 {
			t.Fatalf("%s logged names left with another holder at its first exchange, the new entry's own on a name the new entry holds: %v",
				next.name, left)
		}

		const turns = 3
		for turn := 1; turn <= turns; turn++ {
			claim(old, oldEntryAccount, fmt.Sprintf("turn %d: which its configuration fixes for that account and %s holds", turn, newEntryAccount))
			requireHolder(fmt.Sprintf("turn %d: the old entry exchanged at %s", turn, old.name), oldEntryPrincipal)
			requireTakes(old, turn, newEntryPrincipal, oldEntryPrincipal)

			// The part a reader will not expect: the old entry, which this process's
			// configuration fixes nothing for, is answered the name because it holds it.
			claim(next, oldEntryAccount, fmt.Sprintf("turn %d: which its configuration fixes for %s, not for that account, but which that account holds", turn, newEntryAccount))
			requireHolder(fmt.Sprintf("turn %d: the old entry exchanged at %s", turn, next.name), oldEntryPrincipal)
			requireTakes(next, turn-1, oldEntryPrincipal, newEntryPrincipal)

			// The bound: on the last turn the old-configuration process stops while the old
			// entry holds the name, which stopping does not move; the new entry's next exchange
			// is what takes it, for the last time.
			if turn == turns {
				old.process.Terminate(t)
				if err := old.process.AwaitExit(t); err != nil {
					t.Fatalf("%s exited with %v after its SIGTERM; want 0:\n%s", old.name, err, old.process.Log())
				}
				requireHolder(old.name+" stopped", oldEntryPrincipal)
			}

			claim(next, newEntryAccount, fmt.Sprintf("turn %d: which its configuration fixes for that account and %s holds", turn, oldEntryAccount))
			requireHolder(fmt.Sprintf("turn %d: the new entry exchanged at %s", turn, next.name), newEntryPrincipal)
			requireTakes(next, turn, oldEntryPrincipal, newEntryPrincipal)
		}

		// No old-configuration process serves any more: the name stays with the new entry, the
		// old entry is refused it, and nothing takes it again.
		if status, body := exchange(t, next, oldEntryAccount, rolloutSession); !refusedTheName(status, body) {
			t.Fatalf("with no old-configuration process serving, %s answered a pod of %s, for which its configuration fixes no name, asking for %s, %d %v; want 400 invalid_grant naming the name another identity's",
				next.name, oldEntryAccount, rolloutSession, status, body)
		}
		requireHolder(next.name+" refused the old entry", newEntryPrincipal)
		claim(next, newEntryAccount, "which its configuration fixes for that account and that account holds")
		requireHolder("the new entry exchanged again at "+next.name, newEntryPrincipal)
		requireTakes(next, turns, oldEntryPrincipal, newEntryPrincipal)
	})
}
