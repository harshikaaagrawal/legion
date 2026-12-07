package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sjawhar/envoy/internal/dispatch/store"
	"github.com/sjawhar/envoy/internal/testwait"
)

// waitsForIssueOwnerLock reports whether the backend pid waits for issue's owner lock: pg_locks
// holds its request of that lock's two keys (issueOwnerLockKey), not granted.
func waitsForIssueOwnerLock(t *testing.T, database *store.Store, issue string, pid uint32) bool {
	t.Helper()
	var waiting bool
	if err := database.Pool.QueryRow(context.Background(), `
		select exists (select 1 from pg_locks l where l.pid = $3 and not l.granted and `+issueOwnerLockKey+`)
	`, store.IssueOwner(issue).LockKey(), int64(store.OwnerLockNamespace), int64(pid)).Scan(&waiting); err != nil {
		t.Fatalf("read whether backend %d waits for %s's owner lock: %v", pid, issue, err)
	}
	return waiting
}

// Two role-holder writes of one issue overlap, and the one that waited for the issue's owner lock
// records its pair after the one that held it, in both tables. The second write's transaction
// begins first, so its now() is the earlier, and it queues for the owner lock, which the test
// holds at session level on a backend of its own: pg_locks shows it waiting. The first write then
// begins on that backend and takes the owner lock at once, with the second still queued, since
// Postgres grants an advisory lock to a session that already holds it whoever waits for it; it
// records its pair and commits, and the second write still waits. The test then lets go of the
// lock, and the second write takes it and stores the first pair and its own. A write records a
// pair new to the issue at the clock it reads under the lock (clock_timestamp(),
// putIssueRoleHoldersFrom), so the second pair is the later in issue_role_holders and in
// issue_role_session_holders alike, and the fold's newest holder (foldWins) is the one that came
// last. Control: read now() there in place of clock_timestamp(), and the second pair, recorded at
// its transaction's start, is the earlier in both tables.
func TestARoleHolderWriteThatWaitedForTheOwnerLockRecordsItsPairAfterTheWriteBeforeIt(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	handler, database, deps := newTestServer(t, testServerOptions{})
	issue := roleHolderIssue(t, handler)
	owner := store.IssueOwner(issue)
	first := issueRoleHolderSetEntry{Role: "architect", Session: "ses-first"}
	second := issueRoleHolderSetEntry{Role: "tester", Session: "ses-second"}
	publish := func(handler http.Handler, holders ...issueRoleHolderSetEntry) *httptest.ResponseRecorder {
		return bearerRequest(t, handler, http.MethodPut, "/api/v2/issues/"+issue+"/role-holder-session-set",
			map[string]any{"holders": holders, "actor": daemonSessionOf(legionProjectOf(issue))})
	}

	// The first write's routes run on a store of one connection, as oneConnectionHandler's do, and
	// the test takes the issue's owner lock at session level on that connection's backend before
	// either write begins.
	firstStore, firstPID := oneConnectionStore(t, deps)
	firstDeps := deps
	firstDeps.Store = firstStore
	firstHandler := http.NewServeMux()
	t.Cleanup(Register(firstHandler, t.Context(), firstDeps).Wait)
	conn, err := firstStore.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire the first write's connection: %v", err)
	}
	_, err = conn.Exec(ctx, `select pg_advisory_lock($1, hashtext($2::text))`, store.OwnerLockNamespace, owner.LockKey())
	conn.Release()
	if err != nil {
		t.Fatalf("hold %s at session level on backend %d: %v", owner.LockKey(), firstPID, err)
	}
	held := true
	// release lets go of the session's lock; a failed row's deferred call frees the second write,
	// so its one-connection pool closes.
	release := func() bool {
		if !held {
			return true
		}
		held = false
		conn, err := firstStore.Pool.Acquire(ctx)
		if err != nil {
			t.Errorf("acquire the first write's connection to let go of %s: %v", owner.LockKey(), err)
			return false
		}
		defer conn.Release()
		var freed bool
		if err := conn.QueryRow(ctx, `select pg_advisory_unlock($1, hashtext($2::text))`, store.OwnerLockNamespace, owner.LockKey()).Scan(&freed); err != nil || !freed {
			t.Errorf("let go of %s on backend %d: freed %t, %v", owner.LockKey(), firstPID, freed, err)
			return false
		}
		return true
	}
	defer release()

	secondHandler, secondPID := oneConnectionHandler(t, deps)
	secondAnswered := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondAnswered <- publish(secondHandler, first, second) }()
	if early := testwait.Until(t, "the second write to queue for "+owner.LockKey()+", its transaction begun", func() (*httptest.ResponseRecorder, bool) {
		select {
		case response := <-secondAnswered:
			return response, true
		default:
		}
		return nil, waitsForIssueOwnerLock(t, database, issue, secondPID)
	}); early != nil {
		t.Fatalf("the second write answered %d before it queued for %s: %s", early.Code, owner.LockKey(), early.Body.String())
	}

	firstAnswered := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstAnswered <- publish(firstHandler, first) }()
	if response := testwait.Receive(t, "the first write, on the backend that holds "+owner.LockKey(), firstAnswered); response.Code != http.StatusOK {
		t.Fatalf("the first write: status=%d body=%s", response.Code, response.Body.String())
	}
	select {
	case response := <-secondAnswered:
		t.Fatalf("the second write answered %d while the test held %s: %s", response.Code, owner.LockKey(), response.Body.String())
	default:
	}
	if !waitsForIssueOwnerLock(t, database, issue, secondPID) {
		t.Fatalf("the second write no longer waits for %s once the first write committed, though the test holds it", owner.LockKey())
	}

	if !release() {
		t.FailNow()
	}
	if response := testwait.Receive(t, "the second write, once the test let go of "+owner.LockKey(), secondAnswered); response.Code != http.StatusOK {
		t.Fatalf("the second write: status=%d body=%s", response.Code, response.Body.String())
	}

	for _, table := range []string{"issue_role_holders", "issue_role_session_holders"} {
		recorded := recordedAtBySession(t, database, table, issue)
		firstAt, firstStored := recorded[first.Session]
		secondAt, secondStored := recorded[second.Session]
		if len(recorded) != 2 || !firstStored || !secondStored || !secondAt.After(firstAt) {
			t.Errorf("%s records %s at %s and %s at %s (%d rows), want %s, whose write waited for the owner lock, after %s, whose write held it",
				table, first.Session, firstAt.Format(time.RFC3339Nano), second.Session, secondAt.Format(time.RFC3339Nano), len(recorded),
				second.Session, first.Session)
		}
	}
}

// recordedAtBySession is the recorded_at of each session table, issue_role_holders or
// issue_role_session_holders, stores for issue.
func recordedAtBySession(t *testing.T, database *store.Store, table, issue string) map[string]time.Time {
	t.Helper()
	rows, err := database.Pool.Query(context.Background(), `select session, recorded_at from `+table+` where issue_key = $1`, issue)
	if err != nil {
		t.Fatalf("read %s of %s: %v", table, issue, err)
	}
	defer rows.Close()
	recorded := map[string]time.Time{}
	for rows.Next() {
		var session string
		var at time.Time
		if err := rows.Scan(&session, &at); err != nil {
			t.Fatalf("scan %s of %s: %v", table, issue, err)
		}
		recorded[session] = at
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read %s of %s: %v", table, issue, err)
	}
	return recorded
}
