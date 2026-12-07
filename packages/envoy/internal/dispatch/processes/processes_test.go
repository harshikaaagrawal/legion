package processes

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/clock"
	"github.com/sjawhar/envoy/internal/clock/clocktest"
	"github.com/sjawhar/envoy/internal/dispatch/auth"
	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/dispatch/store/storetest"
	"github.com/sjawhar/envoy/internal/testwait"
)

// TestMain runs the package's tests storetest.DefaultParallel at a time (SetDefaultParallel), under
// storetest.MainEager.
func TestMain(m *testing.M) {
	storetest.SetDefaultParallel()
	os.Exit(storetest.MainEager(m))
}

// fingerprints is the fingerprint list a process holding setting (DISPATCH_SIGNING_KEY's form)
// registers with.
func fingerprints(t *testing.T, setting string) []string {
	t.Helper()
	keys, err := auth.ParseSigningKeys(setting)
	if err != nil {
		t.Fatalf("parse %q: %v", setting, err)
	}
	return keys.Fingerprints()
}

// setInterval sets one of the package's intervals for the test and puts it back after.
func setInterval(t *testing.T, interval *time.Duration, value time.Duration) {
	t.Helper()
	previous := *interval
	*interval = value
	t.Cleanup(func() { *interval = previous })
}

// quickRegistry shortens the heartbeat to 100ms and the live window to a second for the test, so
// Register's wait beside a refusing peer (LiveWindow and one HeartbeatInterval) takes about a
// second, and a peer registered in the test heartbeats ten times a window.
func quickRegistry(t *testing.T) {
	t.Helper()
	setInterval(t, &HeartbeatInterval, 100*time.Millisecond)
	setInterval(t, &LiveWindow, time.Second)
}

// instanceHolding is what a process holding setting registers, its registry's timers on clk, or on
// the real clock where clk is nil.
func instanceHolding(t *testing.T, commit, setting string, clk clock.Clock) Instance {
	t.Helper()
	return Instance{Commit: commit, DashboardBuild: "build-" + commit, SigningKeys: fingerprints(t, setting), Clock: clk}
}

// register registers a process holding setting and deregisters it when the test ends, unless the
// test has.
func register(t *testing.T, database *store.Store, commit, setting string) (*Registration, error) {
	t.Helper()
	return registerInstance(t, database, instanceHolding(t, commit, setting, nil))
}

// registerInstance registers instance and deregisters it when the test ends, unless the test has.
// Of t it calls Cleanup alone, so it may run off the test goroutine (startRegister).
func registerInstance(t *testing.T, database *store.Store, instance Instance) (*Registration, error) {
	registration, err := Register(context.Background(), database.Pool, instance)
	if err == nil {
		t.Cleanup(func() { _ = registration.Deregister(context.Background()) })
	}
	return registration, err
}

// registered is what one Register returned.
type registered struct {
	registration *Registration
	err          error
}

// startRegister runs Register for a process holding setting on a goroutine of its own, its
// registry's timers on fake, and sends what Register returned on results. A process it admits is
// deregistered when the test ends.
func startRegister(t *testing.T, database *store.Store, fake *clocktest.Fake, commit, setting string, results chan<- registered) {
	t.Helper()
	instance := instanceHolding(t, commit, setting, fake)
	go func() {
		registration, err := registerInstance(t, database, instance)
		results <- registered{registration, err}
	}()
}

// awaitTry waits until the Register that sends on results has either returned, which it reports
// with what Register returned, or armed the timer of its next try on fake. beside is how many
// timers on fake are not that Register's: the heartbeats of registrations already admitted on it,
// each of which keeps one tick armed. Register arms a timer of its own only between a refused try
// and the next, so more than beside armed while it has not returned is its next try waiting on
// fake. Register starts the heartbeat of a process it admits before it returns, and that tick can
// be read as a next try just before what Register returned is sent; the move the caller then makes
// fires that tick alone, and the next read finds what Register returned.
func awaitTry(t *testing.T, fake *clocktest.Fake, beside int, results <-chan registered) (registered, bool) {
	t.Helper()
	var got registered
	returned := false
	testwait.Until(t, "Register to return, or to arm its next try on the fake clock", func() (string, bool) {
		select {
		case got = <-results:
			returned = true
			return "Register returned", true
		default:
		}
		armed := fake.Armed()
		return fmt.Sprintf("Register has not returned, and %d timers are armed on the fake beside %d heartbeats: %v",
			len(armed)-beside, beside, armed), len(armed) > beside
	})
	return got, returned
}

// driveRegister moves fake one HeartbeatInterval at a time, each move once the Register that sends
// on results has armed its next try there (awaitTry, whose beside this is), until that Register
// returns, and returns what it returned. The fake moves only here, and Register's wait runs on it
// alone, so a refusing peer that is live by the database's now() stays live through the wait
// however far the fake moves, and the wait ends at its give-up without the test waiting for it.
func driveRegister(t *testing.T, fake *clocktest.Fake, beside int, results <-chan registered) registered {
	t.Helper()
	for {
		if got, returned := awaitTry(t, fake, beside, results); returned {
			return got
		}
		fake.Advance(HeartbeatInterval)
	}
}

// mustRegister is register for a process that must be accepted.
func mustRegister(t *testing.T, database *store.Store, commit, setting string) *Registration {
	t.Helper()
	return mustRegisterHolding(t, database, commit, setting, nil)
}

// mustRegisterHolding is mustRegister with the registry's timers on clk, or on the real clock where
// clk is nil (instanceHolding).
func mustRegisterHolding(t *testing.T, database *store.Store, commit, setting string, clk clock.Clock) *Registration {
	t.Helper()
	registration, err := registerInstance(t, database, instanceHolding(t, commit, setting, clk))
	if err != nil {
		t.Fatalf("register a process holding %q: %v", setting, err)
	}
	return registration
}

// ageHeartbeat sets the row's heartbeat to age before the database's now(), the clock the
// registry measures by.
func ageHeartbeat(t *testing.T, database *store.Store, id string, age time.Duration) {
	t.Helper()
	tag, err := database.Pool.Exec(context.Background(),
		`update server_processes set heartbeat_at = now() - make_interval(secs => $2) where instance = $1`, id, age.Seconds())
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("age process %s's heartbeat by %v: %v (%d rows)", id, age, err, tag.RowsAffected())
	}
}

// liveIDs is the instance id of every live process.
func liveIDs(t *testing.T, database *store.Store) []string {
	t.Helper()
	live, err := Live(context.Background(), database.Pool)
	if err != nil {
		t.Fatalf("read the live processes: %v", err)
	}
	ids := make([]string, 0, len(live))
	for _, p := range live {
		ids = append(ids, p.ID)
	}
	return ids
}

// rowExists reports whether the registry holds a row for id, live or not.
func rowExists(t *testing.T, database *store.Store, id string) bool {
	t.Helper()
	var exists bool
	if err := database.Pool.QueryRow(context.Background(),
		`select exists (select 1 from server_processes where instance = $1)`, id).Scan(&exists); err != nil {
		t.Fatalf("read process %s's row: %v", id, err)
	}
	return exists
}

// A registered process is live and reads back as it registered: its build, its dashboard and its
// key fingerprints, current first.
func TestRegisterRecordsTheProcessAsLive(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K1 K0")

	live, err := Live(context.Background(), database.Pool)
	if err != nil {
		t.Fatalf("read the live processes: %v", err)
	}
	if len(live) != 1 {
		t.Fatalf("live processes = %+v, want the one registered", live)
	}
	got := live[0]
	if got.ID != registration.ID || got.Commit != "c1" || got.DashboardBuild != "build-c1" ||
		!slices.Equal(got.SigningKeys, fingerprints(t, "K1 K0")) {
		t.Errorf("live process = %+v, want id %s, commit c1, dashboard build-c1 and the fingerprints of K1 then K0", got, registration.ID)
	}
	if got.StartedAt.IsZero() || got.HeartbeatAt.Before(got.StartedAt) {
		t.Errorf("live process started %v with heartbeat %v, want both set by the database", got.StartedAt, got.HeartbeatAt)
	}
}

// liveProcess is id's row as Live reads it.
func liveProcess(t *testing.T, database *store.Store, id string) Process {
	t.Helper()
	live, err := Live(context.Background(), database.Pool)
	if err != nil {
		t.Fatalf("read the live processes: %v", err)
	}
	for _, p := range live {
		if p.ID == id {
			return p
		}
	}
	t.Fatalf("process %s is not live; live = %+v", id, live)
	return Process{}
}

// The fleet columns - the schema version and creatable version the process's documents read and
// write, its embedder's identity, whether it stores files in a bucket and whether it reads the
// excerpts a document owes from the document's owed row - read back as the process registered
// them, and again after a heartbeat writes a pruned row back.
func TestTheFleetColumnsRoundTripThroughRegisterAndLive(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	database := storetest.Open(t)
	registration, err := Register(context.Background(), database.Pool, Instance{
		Commit: "c1", DashboardBuild: "build-c1", SigningKeys: fingerprints(t, "K0"),
		SchemaVersion: 3, SchemaCreatable: 2, EmbedderIdentity: "azure:example.openai.azure.com/embed", FileStore: true,
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { _ = registration.Deregister(context.Background()) })
	want := func(what string, got Process) {
		t.Helper()
		if got.SchemaVersion != 3 || got.SchemaCreatable != 2 || got.EmbedderIdentity != "azure:example.openai.azure.com/embed" ||
			!got.FileStore || !got.ExcerptsOwedByDocument || got.PredatesFleetColumns() {
			t.Errorf("%s = %+v, want schema version 3, creatable 2, the Azure identity, a file store and excerpts owed by document", what, got)
		}
	}
	want("the registered row", liveProcess(t, database, registration.ID))

	underRegistryLock(t, database, func(tx pgx.Tx) { prunedRow(t, tx, registration.ID) })
	waitForLive(t, database, registration.ID, "a process whose row was pruned")
	want("the row written again after a prune", liveProcess(t, database, registration.ID))
}

// A refresh writes the schema numbers the process serves now into its row, where every process's
// socket admission reads them, and a row written again after a prune carries the refreshed numbers
// rather than the ones the process registered with. A refresh to the numbers it last wrote writes
// nothing: the process's own record of its row is what it compares with, not the row.
func TestARefreshWritesTheSchemaNumbersTheProcessServesNow(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	database := storetest.Open(t)
	ctx := context.Background()
	registration, err := Register(ctx, database.Pool, Instance{
		Commit: "c1", SigningKeys: fingerprints(t, "K0"), SchemaVersion: 3, SchemaCreatable: 3,
	})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { _ = registration.Deregister(context.Background()) })
	numbers := func(what string, version, creatable int) {
		t.Helper()
		if got := liveProcess(t, database, registration.ID); got.SchemaVersion != version || got.SchemaCreatable != creatable {
			t.Errorf("%s holds schema version %d and creatable %d, want %d and %d", what, got.SchemaVersion, got.SchemaCreatable, version, creatable)
		}
	}

	if err := registration.RefreshSchema(ctx, func() (int, int) { return 4, 3 }); err != nil {
		t.Fatalf("refresh the schema numbers: %v", err)
	}
	numbers("the row after a refresh to version 4", 4, 3)

	underRegistryLock(t, database, func(tx pgx.Tx) { prunedRow(t, tx, registration.ID) })
	waitForLive(t, database, registration.ID, "a process whose row was pruned after a refresh")
	numbers("the row written again after a prune", 4, 3)

	// A refresh to the numbers it last wrote writes nothing, so a row changed behind the
	// registration keeps what it was changed to.
	underRegistryLock(t, database, func(tx pgx.Tx) {
		if _, err := tx.Exec(ctx, `update server_processes set schema_version = 9 where instance = $1`, registration.ID); err != nil {
			t.Fatalf("change the row behind the registration: %v", err)
		}
	})
	if err := registration.RefreshSchema(ctx, func() (int, int) { return 4, 3 }); err != nil {
		t.Fatalf("refresh the schema numbers again: %v", err)
	}
	numbers("the row a refresh to the numbers it last wrote leaves alone", 9, 3)
}

// A row written by a build that predates the fleet columns carries none of them, so each holds its
// default: it reads as a process that predates them, with no schema numbers, no embedder identity,
// no file store and no owed row of a document's excerpts.
func TestARowAtTheDefaultsPredatesTheFleetColumns(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	var id string
	// A build that predates the fleet columns predates the owner lock protocol too: its row reads 0.
	if err := database.Pool.QueryRow(context.Background(), `
		insert into server_processes (instance, commit, dashboard_build, signing_keys)
		values (gen_random_uuid(), 'c0', 'build-c0', $1)
		returning instance::text`, fingerprints(t, "K0")).Scan(&id); err != nil {
		t.Fatalf("insert a row as a build that predates the fleet columns writes it: %v", err)
	}
	got := liveProcess(t, database, id)
	if !got.PredatesFleetColumns() || got.SchemaVersion != 0 || got.SchemaCreatable != 0 || got.EmbedderIdentity != "" || got.FileStore ||
		got.ExcerptsOwedByDocument {
		t.Errorf("a row at the defaults = %+v, want one that predates the fleet columns: 0, 0, no identity, no file store, no excerpts owed by document", got)
	}
}

// ExcerptsOwedByRow answers whether a live process's build reads a document's owed excerpts from
// its refs rows alone: one whose row a build before migration 20261205112557 wrote, which names no
// excerpts_owed_by_document and so holds null. A process of this build, which registers
// ExcerptsOwedByDocument, leaves it false, and so does a row of the release before whose heartbeat
// has lapsed; a live row of the release before makes it true.
//
// Negative control: with selectExcerptsOwedByRow reading excerpts_owed_by_document = false rather
// than is not true, the release before's live row, which holds null, is not counted and the answer
// stays false; with it reading no heartbeat, the lapsed row makes it true.
func TestExcerptsOwedByRowIsTrueOnlyWhileAProcessOfABuildBeforeTheOwedRowIsLive(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	registration, err := Register(ctx, database.Pool, Instance{
		Commit: "this-build", SigningKeys: fingerprints(t, "K0"), SchemaVersion: 3, SchemaCreatable: 3,
	})
	if err != nil {
		t.Fatalf("register a process of this build: %v", err)
	}
	t.Cleanup(func() { _ = registration.Deregister(context.Background()) })
	requireByRow := func(fleet string, want bool) {
		t.Helper()
		byRow, err := ExcerptsOwedByRow(ctx, database.Pool)
		if err != nil {
			t.Fatalf("read whether %s owes excerpts by row: %v", fleet, err)
		}
		if byRow != want {
			t.Errorf("ExcerptsOwedByRow with %s = %t, want %t", fleet, byRow, want)
		}
	}
	// insertReleaseBefore writes a row as the release before's registration writes it, with no
	// excerpts_owed_by_document, its heartbeat age before the database's now().
	insertReleaseBefore := func(age time.Duration) {
		t.Helper()
		if _, err := database.Pool.Exec(ctx, `
			insert into server_processes (instance, commit, signing_keys, schema_version, schema_creatable, owner_lock_protocol, heartbeat_at)
			values (gen_random_uuid(), 'the-release-before', $1, 3, 3, $2, now() - make_interval(secs => $3))`,
			fingerprints(t, "K0"), store.OwnerLockProtocol, age.Seconds()); err != nil {
			t.Fatalf("insert a row as the release before writes it: %v", err)
		}
	}
	requireByRow("a process of this build alone", false)
	insertReleaseBefore(time.Hour)
	requireByRow("a process of this build and a lapsed row of the release before", false)
	insertReleaseBefore(0)
	requireByRow("a live row of the release before as well", true)
}

// Live is measured on the database's clock: a heartbeat 14 seconds before the database's now() is
// live, one 16 seconds before it is not, whatever this process's clock says.
func TestLiveCountsAHeartbeatWithinFifteenSecondsOfTheDatabaseClock(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, time.Hour)
	database := storetest.Open(t)
	fresh := mustRegister(t, database, "c1", "K0")
	stale := mustRegister(t, database, "c1", "K0")
	ageHeartbeat(t, database, fresh.ID, 14*time.Second)
	ageHeartbeat(t, database, stale.ID, 16*time.Second)

	if got := liveIDs(t, database); !slices.Equal(got, []string{fresh.ID}) {
		t.Errorf("live = %v, want only the process whose heartbeat is 14 s old (%s), not the 16 s one (%s)", got, fresh.ID, stale.ID)
	}
}

// The heartbeat keeps a registered process live: a row the database dates past the live window
// is live again within a heartbeat, since no live process disagrees with its key set.
func TestTheHeartbeatKeepsARegisteredProcessLive(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 100*time.Millisecond)
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K0")
	ageHeartbeat(t, database, registration.ID, time.Hour)

	deadline := time.Now().Add(10 * time.Second)
	for !slices.Contains(liveIDs(t, database), registration.ID) {
		if time.Now().After(deadline) {
			t.Fatal("a registered process aged past the live window was not live again within 10 s of heartbeats")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Deregister deletes the row and stops the heartbeat, so the process is neither live nor written
// again.
func TestDeregisterDeletesTheRow(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K0")
	if err := registration.Deregister(context.Background()); err != nil {
		t.Fatalf("deregister: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if rowExists(t, database, registration.ID) {
		t.Error("the deregistered process's row is still in the registry")
	}
	if got := liveIDs(t, database); len(got) != 0 {
		t.Errorf("live = %v after the only process deregistered, want none", got)
	}
}

// The prune loop deletes the rows whose heartbeat the database dates more than ten minutes ago,
// and keeps every newer one, live or not.
func TestPruneRemovesRowsOlderThanTenMinutesAndKeepsNewerOnes(t *testing.T) {
	// Not parallel: it writes the package variables HeartbeatInterval and PruneInterval
	// (setInterval), which every registration's heartbeat and every prune loop read.
	setInterval(t, &HeartbeatInterval, time.Hour)
	setInterval(t, &PruneInterval, 200*time.Millisecond)
	database := storetest.Open(t)
	leases := storetest.Leases(t, database.Pool)
	old := mustRegister(t, database, "c1", "K0")
	recent := mustRegister(t, database, "c1", "K0")
	live := mustRegister(t, database, "c1", "K0")
	ageHeartbeat(t, database, old.ID, 10*time.Minute+time.Second)
	ageHeartbeat(t, database, recent.ID, 9*time.Minute)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunPrune(ctx, database.Pool, leases)
	}()
	defer func() {
		cancel()
		<-done
	}()
	deadline := time.Now().Add(10 * time.Second)
	for rowExists(t, database, old.ID) {
		if time.Now().After(deadline) {
			t.Fatal("the prune loop did not delete a row whose heartbeat is ten minutes and a second old within 10 s")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !rowExists(t, database, recent.ID) {
		t.Error("the prune loop deleted a row whose heartbeat is nine minutes old")
	}
	if !rowExists(t, database, live.ID) {
		t.Error("the prune loop deleted a live process's row")
	}
}

// A live process refuses a newcomer whose key set does not share its own both ways, each way on
// its own, and the refusal records nothing and says what to do. Key sets that overlap with the
// current keys swapped, which is the middle of a rotation, are accepted, and so is a key set no
// live process shares when the only other row is a process gone. A peer that refuses heartbeats
// throughout, so its refusal stands through Register's wait for it to lapse. That wait runs on a
// fake clock which each row moves one try at a time (driveRegister), so a refusal costs the row
// Register's tries and no span of its own.
func TestRegisterRefusesAKeySetALivePeerDoesNotShare(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name, peer, mine string
		stale            bool
		refused          bool
		says             string
	}{
		{name: "the peer's current key is not one of mine", peer: "K0 K1", mine: "K1", refused: true,
			says: "signs its cookies with a key this process does not hold"},
		{name: "my current key is not one of the peer's", peer: "K0", mine: "K1 K0", refused: true,
			says: "does not hold the key this process would sign its cookies with"},
		{name: "keys of their own", peer: "K0", mine: "K9", refused: true,
			says: "signs its cookies with a key this process does not hold"},
		{name: "the rotation's middle: K1 K0 beside K0 K1", peer: "K1 K0", mine: "K0 K1"},
		{name: "one key set", peer: "K0", mine: "K0"},
		{name: "another key, but the peer is gone", peer: "K0", mine: "K9", stale: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			database := storetest.Open(t)
			// A gone process does not heartbeat back into Live: its heartbeat ticks on a clock
			// nothing moves. A live one heartbeats on the real clock every HeartbeatInterval, so it
			// stays live by the database's now() however long the row takes.
			var peerClock clock.Clock
			if c.stale {
				peerClock = clocktest.New(time.Now())
			}
			peer := mustRegisterHolding(t, database, "c1", c.peer, peerClock)
			if c.stale {
				ageHeartbeat(t, database, peer.ID, LiveWindow+time.Second)
			}
			fake := clocktest.New(time.Now())
			results := make(chan registered, 1)
			startRegister(t, database, fake, "c2", c.mine, results)
			got := driveRegister(t, fake, 0, results)
			registration, err := got.registration, got.err
			if !c.refused {
				if err != nil {
					t.Fatalf("a process holding %q beside a peer holding %q was refused: %v", c.mine, c.peer, err)
				}
				if !rowExists(t, database, registration.ID) {
					t.Errorf("the accepted process has no row")
				}
				return
			}
			if !errors.Is(err, ErrKeySetMismatch) {
				t.Fatalf("a process holding %q beside a live peer holding %q registered with %v, want ErrKeySetMismatch", c.mine, c.peer, err)
			}
			for _, part := range []string{peer.ID, "commit c1", c.says, "DISPATCH_SIGNING_KEY", "add the new key second"} {
				if !strings.Contains(err.Error(), part) {
					t.Errorf("the refusal %q does not say %q", err, part)
				}
			}
			var rows int
			if err := database.Pool.QueryRow(context.Background(), `select count(*) from server_processes`).Scan(&rows); err != nil {
				t.Fatalf("count the registry's rows: %v", err)
			}
			if rows != 1 {
				t.Errorf("the registry holds %d rows after the refusal, want the peer's alone", rows)
			}
		})
	}
}

// Two processes with keys of their own booting at once are serialised: the second reads the
// first's row and is refused, so exactly one of them registers; the first's heartbeat keeps it
// live through the second's wait. Both are held at their first read of the registry by a lock
// this test takes on the table, and released together, which is the moment two reads without the
// registry's own lock would both find the registry empty.
func TestTwoRegistrationsAtOnceWithKeysOfTheirOwnAreSerialised(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	gate, err := database.Pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("open the transaction holding the registry: %v", err)
	}
	t.Cleanup(func() { _ = gate.Rollback(context.Background()) })
	if _, err := gate.Exec(context.Background(), `lock table server_processes in access exclusive mode`); err != nil {
		t.Fatalf("hold the registry: %v", err)
	}

	fake := clocktest.New(time.Now())
	pending := make(chan registered, 2)
	for _, setting := range []string{"K0", "K1"} {
		startRegister(t, database, fake, "c1", setting, pending)
	}
	storetest.WaitForLockWaiters(t, gate, 2)
	if err := gate.Rollback(context.Background()); err != nil {
		t.Fatalf("release the registry: %v", err)
	}
	// Neither registration can return a refusal before the fake passes Register's give-up, so
	// the first to return is one the registry admitted, or one that failed. The other is moved
	// through its tries beside the admitted one's heartbeat, which ticks on the same fake: each
	// move fires its tick too, and that beat keeps the admitted row live.
	first := testwait.Receive(t, "the first of the two registrations to return", pending)
	beside := 0
	if first.err == nil {
		beside = 1
	}
	results := []error{first.err, driveRegister(t, fake, beside, pending).err}

	refused := 0
	for _, err := range results {
		switch {
		case err == nil:
		case errors.Is(err, ErrKeySetMismatch):
			refused++
		default:
			t.Fatalf("a registration failed with %v, want acceptance or ErrKeySetMismatch", err)
		}
	}
	if refused != 1 {
		t.Errorf("%d of two registrations with keys of their own were refused, want exactly one: %v", refused, results)
	}
	if got := liveIDs(t, database); len(got) != 1 {
		t.Errorf("live = %v, want the one registration accepted", got)
	}
}

// A process killed without deregistering leaves a row that counts as live until LiveWindow after
// its last heartbeat, and a newcomer whose key set it does not share - a dev sign-in server
// restarted after a kill, whose key is minted per process - is refused beside it at first.
// Register waits for the row to lapse instead of refusing at once, and admits the newcomer then.
// The row ages with Register's clock, a fake the test moves one try at a time, so by the
// database's now() it lapses exactly when that clock has reached LiveWindow since the row's last
// beat: after one HeartbeatInterval, where a wait that gave up too soon would already have
// refused, and before Register's give-up, LiveWindow and one HeartbeatInterval after the first
// refusal.
func TestARefusalBesideARowThatStopsHeartbeatingIsAdmittedOnceTheRowLapses(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	var dead string
	underRegistryLock(t, database, func(tx pgx.Tx) { dead = livePeer(t, tx, "K9") })

	fake := clocktest.New(time.Now())
	// The row was written at the database's now() just before, so its last beat stands where
	// Register's clock starts.
	lastBeat := fake.Now()
	// admittedBeside reads whether the registry holds a row beside the dead one. A refused try
	// records nothing, and a try that admits writes its row before Register starts the admitted
	// process's heartbeat, whose first tick awaitTry can read as a next try armed: so a try after
	// which Register armed another, with the dead row alone in the registry, was refused.
	admittedBeside := func() bool {
		t.Helper()
		var rows int
		if err := database.Pool.QueryRow(context.Background(),
			`select count(*) from server_processes where instance <> $1`, dead).Scan(&rows); err != nil {
			t.Fatalf("count the registry's rows beside the dead one: %v", err)
		}
		return rows > 0
	}
	results := make(chan registered, 1)
	startRegister(t, database, fake, "c2", "K0", results)
	if got, returned := awaitTry(t, fake, 0, results); returned {
		t.Fatalf("a process beside a row still live returned %v from its first try; want it refused, and waiting for the row to lapse", got.err)
	}
	if admittedBeside() {
		t.Fatalf("a process beside a row still live was admitted at its first try; want it refused, and waiting for the row to lapse")
	}
	refused := 1
	var got registered
	for {
		// The row stops heartbeating, and ages as Register's clock moves: it is dated, by the
		// database's now(), as far back as the fake will stand past the row's last beat once the
		// move below is made. It is dated before the move, since the move fires Register's next try
		// at once, so that try reads the row at the age it has on Register's clock: live while
		// that clock is short of LiveWindow, and lapsed from the try at LiveWindow on.
		ageHeartbeat(t, database, dead, fake.Now().Add(HeartbeatInterval).Sub(lastBeat))
		fake.Advance(HeartbeatInterval)
		next, returned := awaitTry(t, fake, 0, results)
		if returned {
			got = next
			break
		}
		if !admittedBeside() {
			refused++
		}
	}
	registration, err := got.registration, got.err
	if err != nil {
		t.Fatalf("a process beside a row that stopped heartbeating was refused: %v", err)
	}
	// The row stays live until Register's clock reaches LiveWindow, which is what makes a wait
	// that gives up one HeartbeatInterval after the first refusal refuse here: a row that lapsed
	// by the second try would admit the newcomer whatever the give-up.
	if refused < 2 {
		t.Errorf("Register's tries beside the dead row were refused %d times before it was admitted, want the first and at least one after it, while Register's clock was short of LiveWindow (%v) since the row's last beat",
			refused, LiveWindow)
	}
	if got := liveIDs(t, database); !slices.Equal(got, []string{registration.ID}) {
		t.Errorf("live = %v, want the admitted process %s alone, the dead row %s lapsed", got, registration.ID, dead)
	}
}

// Beside a peer that keeps heartbeating, Register's wait ends in the refusal: the peer's row stays
// live past LiveWindow and one HeartbeatInterval after the first refusal, and nothing is recorded.
func TestARefusalBesideAPeerThatKeepsHeartbeatingStandsAfterTheWait(t *testing.T) {
	// Not parallel: it writes the package variables HeartbeatInterval and LiveWindow
	// (quickRegistry), which every registration reads.
	quickRegistry(t)
	database := storetest.Open(t)
	peer := mustRegister(t, database, "c1", "K9")

	started := time.Now()
	_, err := register(t, database, "c2", "K0")
	waited := time.Since(started)
	if !errors.Is(err, ErrKeySetMismatch) || !strings.Contains(err.Error(), peer.ID) {
		t.Fatalf("a process beside a heartbeating peer with another key registered with %v, want ErrKeySetMismatch naming %s", err, peer.ID)
	}
	if bound := LiveWindow + HeartbeatInterval; waited < bound {
		t.Errorf("refused %v after Register began, want once it waited %v for the peer to lapse", waited, bound)
	}
	if got := liveIDs(t, database); !slices.Equal(got, []string{peer.ID}) {
		t.Errorf("live = %v after the refusal, want the peer %s alone", got, peer.ID)
	}
}

// Register's wait ends with its context: a process stopped (SIGTERM) while it waits for a refusing
// peer to lapse stops then, registered nowhere, not once the wait is over.
func TestRegistersWaitEndsWithItsContext(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 100*time.Millisecond)
	database := storetest.Open(t)
	peer := mustRegister(t, database, "c1", "K9")

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	_, err := Register(ctx, database.Pool, Instance{Commit: "c2", SigningKeys: fingerprints(t, "K0")})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Register beside a refusing peer, its context ended, returned %v; want the context's error", err)
	}
	if waited := time.Since(started); waited > LiveWindow/2 {
		t.Errorf("Register returned %v after it began, want soon after its context ended at 300ms", waited)
	}
	if got := liveIDs(t, database); !slices.Equal(got, []string{peer.ID}) {
		t.Errorf("live = %v, want the peer %s alone", got, peer.ID)
	}
}

// underRegistryLock runs change in one transaction holding the registry's lock, so no heartbeat
// lands between its statements: a row aged and a peer added there are what the next heartbeat
// finds together.
func underRegistryLock(t *testing.T, database *store.Store, change func(tx pgx.Tx)) {
	t.Helper()
	tx, err := database.Pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("open the transaction holding the registry's lock: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(context.Background(), `select pg_advisory_xact_lock($1)`, registryLock); err != nil {
		t.Fatalf("take the registry's lock: %v", err)
	}
	change(tx)
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("commit the registry change: %v", err)
	}
}

// lapse dates the row's heartbeat past the live window, as a process frozen or cut from the
// database for that long leaves it.
func lapse(t *testing.T, tx pgx.Tx, id string) {
	t.Helper()
	tag, err := tx.Exec(context.Background(),
		`update server_processes set heartbeat_at = now() - make_interval(secs => $2) where instance = $1`,
		id, (LiveWindow + time.Second).Seconds())
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("lapse process %s's heartbeat: %v (%d rows)", id, err, tag.RowsAffected())
	}
}

// prunedRow deletes the row, as the prune loop does once its heartbeat is PruneAge old.
func prunedRow(t *testing.T, tx pgx.Tx, id string) {
	t.Helper()
	tag, err := tx.Exec(context.Background(), `delete from server_processes where instance = $1`, id)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("delete process %s's row: %v (%d rows)", id, err, tag.RowsAffected())
	}
}

// livePeer writes the row of a live process holding setting straight into the registry, past
// Register's check, as a process registered while ours had dropped out of Live leaves it: with
// this build's owner lock protocol, as Register writes it.
func livePeer(t *testing.T, tx pgx.Tx, setting string) string {
	t.Helper()
	var id string
	if err := tx.QueryRow(context.Background(), `
		insert into server_processes (instance, commit, dashboard_build, signing_keys, owner_lock_protocol)
		values (gen_random_uuid(), 'c9', 'build-c9', $1, $2)
		returning instance::text`, fingerprints(t, setting), store.OwnerLockProtocol).Scan(&id); err != nil {
		t.Fatalf("add a live peer holding %q: %v", setting, err)
	}
	return id
}

// waitForLive waits up to 10 s of heartbeats for id to be live again.
func waitForLive(t *testing.T, database *store.Store, id, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !slices.Contains(liveIDs(t, database), id) {
		if time.Now().After(deadline) {
			t.Fatalf("%s was not live again within 10 s of heartbeats", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// requireNotLost fails when the registration's heartbeat has reported a refusal.
func requireNotLost(t *testing.T, registration *Registration, what string) {
	t.Helper()
	select {
	case err := <-registration.Lost():
		t.Fatalf("%s reported a refusal: %v", what, err)
	default:
	}
}

// requireRefusal waits up to 10 s for the registration's heartbeat to report a refusal naming the
// peer and the rotation advice, then requires that, a few heartbeats later, nothing made the
// process live again.
func requireRefusal(t *testing.T, database *store.Store, registration *Registration, peer, what string) {
	t.Helper()
	var refusal error
	select {
	case refusal = <-registration.Lost():
	case <-time.After(10 * time.Second):
		t.Fatalf("%s reported no refusal within 10 s of heartbeats; live = %v", what, liveIDs(t, database))
	}
	if !errors.Is(refusal, ErrKeySetMismatch) {
		t.Fatalf("%s reported %v, want ErrKeySetMismatch", what, refusal)
	}
	for _, part := range []string{peer, "commit c9", "DISPATCH_SIGNING_KEY", "add the new key second"} {
		if !strings.Contains(refusal.Error(), part) {
			t.Errorf("the refusal %q does not say %q", refusal, part)
		}
	}
	time.Sleep(5 * HeartbeatInterval)
	if got := liveIDs(t, database); slices.Contains(got, registration.ID) || !slices.Equal(got, []string{peer}) {
		t.Errorf("live = %v after %s was refused, want the peer %s alone", got, what, peer)
	}
}

// A process whose heartbeat lapsed beside a process registered meanwhile with a key set it does
// not share is refused by its next heartbeat, which reports it (Lost) and records nothing; beside a
// process that shares its keys it rejoins, and its row is the one it registered.
func TestALapsedHeartbeatChecksTheKeysAgainBeforeTheProcessCountsAsLive(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	for _, c := range []struct {
		name, peer string
		refused    bool
	}{
		{name: "beside a peer with a key of its own", peer: "K9", refused: true},
		{name: "beside a peer that does not hold my current key", peer: "K0", refused: true},
		{name: "beside a peer with the same key set", peer: "K1 K0"},
		{name: "beside a peer in the rotation's middle", peer: "K0 K1"},
	} {
		t.Run(c.name, func(t *testing.T) {
			database := storetest.Open(t)
			registration := mustRegister(t, database, "c1", "K1 K0")
			var peer string
			underRegistryLock(t, database, func(tx pgx.Tx) {
				lapse(t, tx, registration.ID)
				peer = livePeer(t, tx, c.peer)
			})
			if c.refused {
				requireRefusal(t, database, registration, peer, "a lapsed process beside a peer holding "+c.peer)
				if !rowExists(t, database, registration.ID) {
					t.Error("the refused process's lapsed row is gone; the refusal must record nothing")
				}
				return
			}
			waitForLive(t, database, registration.ID, "a lapsed process beside a peer holding "+c.peer)
			requireNotLost(t, registration, "a lapsed process beside a peer holding "+c.peer)
			live, err := Live(context.Background(), database.Pool)
			if err != nil {
				t.Fatalf("read the live processes: %v", err)
			}
			for _, p := range live {
				if p.ID == registration.ID && (p.Commit != "c1" || !slices.Equal(p.SigningKeys, fingerprints(t, "K1 K0"))) {
					t.Errorf("the rejoined row = %+v, want commit c1 and the fingerprints of K1 then K0", p)
				}
			}
		})
	}
}

// A process whose row was pruned is written again by its next heartbeat, as it registered, when no
// live process disagrees with its key set; beside one that does, the heartbeat reports the refusal
// and writes nothing.
func TestAPrunedRowIsWrittenAgainUnlessALivePeerDoesNotShareTheKeys(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	t.Run("no live peer disagrees", func(t *testing.T) {
		database := storetest.Open(t)
		registration := mustRegister(t, database, "c1", "K1 K0")
		underRegistryLock(t, database, func(tx pgx.Tx) {
			prunedRow(t, tx, registration.ID)
			livePeer(t, tx, "K0 K1")
		})
		waitForLive(t, database, registration.ID, "a process whose row was pruned")
		requireNotLost(t, registration, "a process whose row was pruned")
		live, err := Live(context.Background(), database.Pool)
		if err != nil {
			t.Fatalf("read the live processes: %v", err)
		}
		for _, p := range live {
			if p.ID == registration.ID && (p.Commit != "c1" || p.DashboardBuild != "build-c1" ||
				!slices.Equal(p.SigningKeys, fingerprints(t, "K1 K0"))) {
				t.Errorf("the row written again = %+v, want commit c1, dashboard build-c1 and the fingerprints of K1 then K0", p)
			}
		}
	})
	t.Run("a live peer does not share the keys", func(t *testing.T) {
		database := storetest.Open(t)
		registration := mustRegister(t, database, "c1", "K1 K0")
		var peer string
		underRegistryLock(t, database, func(tx pgx.Tx) {
			prunedRow(t, tx, registration.ID)
			peer = livePeer(t, tx, "K9")
		})
		requireRefusal(t, database, registration, peer, "a process whose row was pruned, beside a peer with a key of its own")
		if rowExists(t, database, registration.ID) {
			t.Error("the refused process's row was written again")
		}
	})
}

// A live row's heartbeat stamps it and checks nothing: the keys were checked when the process
// registered, and every process registered since checked its own against them. A peer that
// disagrees, written past Register's check, refuses nothing while this process's row stays live.
func TestALiveRowsHeartbeatChecksNoPeer(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K1 K0")
	underRegistryLock(t, database, func(tx pgx.Tx) { livePeer(t, tx, "K9") })

	heartbeat := func() time.Time {
		var at time.Time
		if err := database.Pool.QueryRow(context.Background(),
			`select heartbeat_at from server_processes where instance = $1`, registration.ID).Scan(&at); err != nil {
			t.Fatalf("read process %s's heartbeat: %v", registration.ID, err)
		}
		return at
	}
	// Three heartbeats stamped after the peer was written.
	last := heartbeat()
	deadline := time.Now().Add(10 * time.Second)
	for stamped := 0; stamped < 3; {
		if time.Now().After(deadline) {
			t.Fatalf("the live process's heartbeat stamped its row %d times in 10 s, want 3", stamped)
		}
		if at := heartbeat(); at.After(last) {
			last = at
			stamped++
		}
		time.Sleep(10 * time.Millisecond)
	}
	requireNotLost(t, registration, "a live process beside a disagreeing peer")
}

// A schema refresh and a heartbeat that has to rejoin, running at once, both finish. The two
// want the same two things: the registry pool's one connection and the registration's lock.
// renew takes the connection for its transaction and then the lock to read the instance it
// rejoins with, so a refresh that held the lock while it waited for the connection would wait
// on the heartbeat that waits on it, and neither would move until the refresh's own context ran
// out - with the heartbeat sitting on the registry's advisory lock all the while, so every
// other process misses a beat.
//
// The interleaving is arranged, not raced for: the refresh is held inside the function that
// reads the numbers, which it calls under the lock, and the heartbeat is started and given the
// pool's connection before the refresh is let go.
func TestARefreshAndALapsedHeartbeatAtOnceBothFinish(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, time.Hour)
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K0")
	// The heartbeat's own goroutine is stopped, so the two runs below are the only callers of
	// the registry's pool and the test drives renew itself. Deregister stops it again, which
	// costs nothing, and closes the pool.
	registration.stop()
	<-registration.stopped
	// A row still live is stamped and nothing else is read: the heartbeat reads the instance
	// only where its row dropped out of Live and it has to rejoin (renew).
	ageHeartbeat(t, database, registration.ID, LiveWindow+time.Second)

	// Each call is bounded, so the pair that waits on each other ends rather than hanging the
	// test; the bound is far above what either takes.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	reading, release := make(chan struct{}), make(chan struct{})
	refreshed := make(chan error, 1)
	go func() {
		refreshed <- registration.RefreshSchema(ctx, func() (int, int) {
			close(reading)
			<-release
			return 7, 7
		})
	}()
	<-reading
	renewed := make(chan error, 1)
	go func() {
		refusal, err := registration.renew(ctx)
		renewed <- errors.Join(refusal, err)
	}()
	// What the heartbeat holds before it asks for the other: the pool's one connection, which
	// it takes for its transaction. Where the refresh already holds it, this reads so at once,
	// which is the order that cannot deadlock.
	waitForConnectionHeld(t, registration)
	close(release)

	started := time.Now()
	bound := time.NewTimer(time.Second)
	defer bound.Stop()
	for _, run := range []struct {
		name   string
		result <-chan error
	}{{"the refresh", refreshed}, {"the heartbeat", renewed}} {
		select {
		case err := <-run.result:
			if err != nil {
				t.Fatalf("%s run beside the other: %v", run.name, err)
			}
		case <-bound.C:
			t.Fatalf("%s had not finished a second after the two were let go (%v): the refresh and the heartbeat take the registry's connection and the registration's lock in two orders",
				run.name, time.Since(started))
		}
	}
	if got := liveProcess(t, database, registration.ID); got.SchemaVersion != 7 || got.SchemaCreatable != 7 {
		t.Errorf("the row after both ran holds schema version %d and creatable %d, want 7 and 7", got.SchemaVersion, got.SchemaCreatable)
	}
}

// waitForConnectionHeld waits until the registry's pool has its one connection out, which is
// what renew holds from the moment its transaction begins.
func waitForConnectionHeld(t *testing.T, registration *Registration) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for registration.pool.Stat().AcquiredConns() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the registry's one connection was taken by neither run within five seconds")
		}
		time.Sleep(time.Millisecond)
	}
}

// A process registers at this build's owner lock protocol (store.OwnerLockProtocol), which no
// Instance carries, so neither a registration that names nothing but its build and keys nor the
// heartbeat that writes its pruned row again is an earlier build's arrival: the row reads 1, no
// earlier build's mark is stamped (owner_lock_legacy_mark), and the owner lock's fleet read
// (public.owner_lock_fleet) finds no earlier build in the fleet. A row at the column's default, 0,
// would fire owner_lock_legacy_registration and put every owner lock of the database beside an
// earlier build for store.OwnerLockMarkWindow (migration 20261115200014).
func TestARegistrationOfThisBuildMarksNoEarlierBuild(t *testing.T) {
	// Not parallel: it writes the package variable HeartbeatInterval (setInterval), which every
	// registration's heartbeat reads.
	setInterval(t, &HeartbeatInterval, 50*time.Millisecond)
	database := storetest.Open(t)
	registration, err := Register(context.Background(), database.Pool, Instance{Commit: "c1", SigningKeys: fingerprints(t, "K0")})
	if err != nil {
		t.Fatalf("register: %v", err)
	}
	t.Cleanup(func() { _ = registration.Deregister(context.Background()) })
	noEarlierBuild := func(what string) {
		t.Helper()
		var protocol int
		var marked, legacy bool
		if err := database.Pool.QueryRow(context.Background(), `
			select (select owner_lock_protocol from server_processes where instance = $1),
				exists (select from owner_lock_legacy_mark),
				public.owner_lock_fleet($2, $3)`,
			registration.ID, store.OwnerLockLegacyWindow.Seconds(), store.OwnerLockMarkWindow.Seconds(),
		).Scan(&protocol, &marked, &legacy); err != nil {
			t.Fatalf("read %s's owner lock protocol and the owner lock's fleet: %v", what, err)
		}
		if protocol != store.OwnerLockProtocol || marked || legacy {
			t.Errorf("%s: owner_lock_protocol %d, an earlier build's mark stamped %v, an earlier build in the owner lock's fleet %v; want %d, no mark and no earlier build",
				what, protocol, marked, legacy, store.OwnerLockProtocol)
		}
	}
	noEarlierBuild("the registered row")

	underRegistryLock(t, database, func(tx pgx.Tx) { prunedRow(t, tx, registration.ID) })
	waitForLive(t, database, registration.ID, "a process whose row was pruned")
	requireNotLost(t, registration, "a process whose row was pruned")
	noEarlierBuild("the row written again after a prune")
}

// The owner lock counts a row of an earlier build in the fleet for store.OwnerLockLegacyWindow
// after its last heartbeat, which its documents state as until the row is pruned: the two are one
// duration, declared in two packages only because the store cannot import this one.
func TestTheOwnerLockLegacyWindowIsThePruneAge(t *testing.T) {
	t.Parallel()
	if store.OwnerLockLegacyWindow != PruneAge {
		t.Errorf("store.OwnerLockLegacyWindow is %s and PruneAge %s; want them equal, so a row of an earlier build counts in the owner lock's fleet until it is pruned",
			store.OwnerLockLegacyWindow, PruneAge)
	}
}

// A process registers at this build's Legion state intake (LegionStateIntake), which no Instance
// carries, so a fleet of this build alone holds no earlier one. A row of a build before it names
// no legion_state_intake and reads the column's default, 0: EarlierLegionIntake counts it while its
// heartbeat is within store.OwnerLockLegacyWindow of the database's now(), the window the owner
// lock counts an earlier build's row in, and not once its heartbeat is older.
func TestEarlierLegionIntakeCountsARowOfAnEarlierBuildUntilItIsPruned(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K0")
	earlier := func(what string) bool {
		t.Helper()
		found, err := EarlierLegionIntake(context.Background(), database.Pool)
		if err != nil {
			t.Fatalf("%s: read the fleet's Legion intakes: %v", what, err)
		}
		return found
	}
	var intake int
	if err := database.Pool.QueryRow(context.Background(),
		`select legion_state_intake from server_processes where instance = $1`, registration.ID).Scan(&intake); err != nil {
		t.Fatalf("read the registered row's Legion state intake: %v", err)
	}
	if intake != LegionStateIntake {
		t.Errorf("the registered row's legion_state_intake is %d, want this build's %d", intake, LegionStateIntake)
	}
	if earlier("a fleet of this build alone") {
		t.Error("a fleet of this build alone holds an earlier Legion intake, want none")
	}

	// A process of the build before this one: it writes the owner lock protocol, and no Legion
	// state intake.
	var id string
	if err := database.Pool.QueryRow(context.Background(), `
		insert into server_processes (instance, commit, dashboard_build, signing_keys, owner_lock_protocol)
		values (gen_random_uuid(), 'c0', 'build-c0', $1, 1)
		returning instance::text`, fingerprints(t, "K0")).Scan(&id); err != nil {
		t.Fatalf("insert a row as the build before this one writes it: %v", err)
	}
	if !earlier("a live row of an earlier build") {
		t.Error("a live row of an earlier build is not an earlier Legion intake, want it to be")
	}
	ageHeartbeat(t, database, id, store.OwnerLockLegacyWindow-time.Minute)
	if !earlier("a row of an earlier build that stopped heartbeating inside the window") {
		t.Errorf("a row of an earlier build silent for %s is not an earlier Legion intake, want it counted until %s", store.OwnerLockLegacyWindow-time.Minute, store.OwnerLockLegacyWindow)
	}
	ageHeartbeat(t, database, id, store.OwnerLockLegacyWindow+time.Minute)
	if earlier("a row of an earlier build silent past the window") {
		t.Errorf("a row of an earlier build silent for %s is an earlier Legion intake, want none past %s", store.OwnerLockLegacyWindow+time.Minute, store.OwnerLockLegacyWindow)
	}
}

// A process registers at this build's reading of the keyword table's issue versions
// (KeywordSpecVectors), which no Instance carries, so a fleet of this build alone holds no earlier
// one. A row of a build before it names no keyword_spec_vectors and reads the column's default, 0:
// EarlierKeywordSpecVectors counts it while its heartbeat is within store.OwnerLockLegacyWindow of
// the database's now(), the window the owner lock counts an earlier build's row in, and not once
// its heartbeat is older.
func TestEarlierKeywordSpecVectorsCountsARowOfAnEarlierBuildUntilItIsPruned(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	registration := mustRegister(t, database, "c1", "K0")
	earlier := func(what string) bool {
		t.Helper()
		found, err := EarlierKeywordSpecVectors(context.Background(), database.Pool)
		if err != nil {
			t.Fatalf("%s: read the fleet's readings of the keyword versions: %v", what, err)
		}
		return found
	}
	var vectors int
	if err := database.Pool.QueryRow(context.Background(),
		`select keyword_spec_vectors from server_processes where instance = $1`, registration.ID).Scan(&vectors); err != nil {
		t.Fatalf("read the registered row's keyword_spec_vectors: %v", err)
	}
	if vectors != KeywordSpecVectors {
		t.Errorf("the registered row's keyword_spec_vectors is %d, want this build's %d", vectors, KeywordSpecVectors)
	}
	if earlier("a fleet of this build alone") {
		t.Error("a fleet of this build alone holds a build that reads no narrowed keyword version, want none")
	}

	// A process of the build before this one: it writes the owner lock protocol and the Legion
	// state intake, and no keyword_spec_vectors.
	var id string
	if err := database.Pool.QueryRow(context.Background(), `
		insert into server_processes (instance, commit, dashboard_build, signing_keys, owner_lock_protocol, legion_state_intake)
		values (gen_random_uuid(), 'c0', 'build-c0', $1, 1, 1)
		returning instance::text`, fingerprints(t, "K0")).Scan(&id); err != nil {
		t.Fatalf("insert a row as the build before this one writes it: %v", err)
	}
	if !earlier("a live row of an earlier build") {
		t.Error("a live row of an earlier build does not count as one that reads no narrowed keyword version, want it to")
	}
	ageHeartbeat(t, database, id, store.OwnerLockLegacyWindow-time.Minute)
	if !earlier("a row of an earlier build that stopped heartbeating inside the window") {
		t.Errorf("a row of an earlier build silent for %s does not count, want it counted until %s", store.OwnerLockLegacyWindow-time.Minute, store.OwnerLockLegacyWindow)
	}
	ageHeartbeat(t, database, id, store.OwnerLockLegacyWindow+time.Minute)
	if earlier("a row of an earlier build silent past the window") {
		t.Errorf("a row of an earlier build silent for %s counts, want none past %s", store.OwnerLockLegacyWindow+time.Minute, store.OwnerLockLegacyWindow)
	}
}

// Live reads each row's keyword_spec_vectors: KeywordSpecVectors for a process this build
// registered, and 0, the column's default, for a row of a build before it. NarrowingKeywordVersions
// names the live processes at KeywordSpecVectors alone: neither the live row of the earlier build
// nor a row at KeywordSpecVectors whose heartbeat is older than LiveWindow.
func TestNarrowingKeywordVersionsNamesTheLiveProcessesOfThisBuild(t *testing.T) {
	t.Parallel()
	database := storetest.Open(t)
	ctx := context.Background()
	registration := mustRegister(t, database, "c1", "K0")
	insert := func(what string, vectors int) string {
		t.Helper()
		var id string
		if err := database.Pool.QueryRow(ctx, `
			insert into server_processes (instance, commit, dashboard_build, signing_keys, owner_lock_protocol, legion_state_intake, keyword_spec_vectors)
			values (gen_random_uuid(), 'c0', 'build-c0', $1, 1, 1, $2)
			returning instance::text`, fingerprints(t, "K0"), vectors).Scan(&id); err != nil {
			t.Fatalf("insert %s: %v", what, err)
		}
		return id
	}
	earlier := insert("a row of a build before this one, at keyword_spec_vectors 0", 0)
	lapsed := insert("a row of this build", KeywordSpecVectors)
	ageHeartbeat(t, database, lapsed, LiveWindow+time.Second)

	if got := liveProcess(t, database, registration.ID).KeywordSpecVectors; got != KeywordSpecVectors {
		t.Errorf("the registered process reads keyword_spec_vectors %d, want this build's %d", got, KeywordSpecVectors)
	}
	if got := liveProcess(t, database, earlier).KeywordSpecVectors; got != 0 {
		t.Errorf("the row of the earlier build reads keyword_spec_vectors %d, want the default 0", got)
	}
	narrowing, err := NarrowingKeywordVersions(ctx, database.Pool)
	if err != nil {
		t.Fatalf("read the live processes that narrow keyword versions: %v", err)
	}
	var ids []string
	for _, process := range narrowing {
		ids = append(ids, process.ID)
	}
	if !slices.Equal(ids, []string{registration.ID}) {
		t.Errorf("NarrowingKeywordVersions = %v, want only the registered process %s: not the earlier build's %s, nor %s, silent past LiveWindow",
			ids, registration.ID, earlier, lapsed)
	}
}
