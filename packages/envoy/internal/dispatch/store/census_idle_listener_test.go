package store

import (
	"context"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/sjawhar/envoy/internal/pgmigrate"
	"github.com/sjawhar/envoy/internal/testwait"
)

// A LISTEN backend starts a transaction with a snapshot to deliver notifications
// (ProcessIncomingNotify, async.c). It can block writing them while pg_stat_activity
// shows it idle and dates its transaction from its last statement. The batch must
// exceed what the connection can buffer to keep that transaction open through the census.
// A concurrent index build witnesses the real transaction (WaitForOlderSnapshots).
// The census must list it. Skipping every idle session hides a session that holds
// a concurrent build of a pending migration until its lock_timeout.
func TestCensusListsAnIdleSessionHeldInATransactionByNotificationsItDoesNotRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, url := migratedToOne(t)
	config, err := pgx.ParseConfig(url)
	if err != nil {
		t.Fatalf("configure the listener: %v", err)
	}
	dial := config.DialFunc
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		// A unix-socket connection has no TCP receive buffer to bound; its capacity is the sender's.
		if tcp, ok := conn.(*net.TCPConn); ok {
			// Pin this socket's receive buffer at the kernel's minimum (the request of 1 is
			// clamped up) before LISTEN. An explicit size also stops the kernel growing it, so a
			// client that never reads cannot absorb the batch in its own receive queue. This does
			// not bound the sender's buffer or any intermediary.
			if err := tcp.SetReadBuffer(1); err != nil {
				_ = conn.Close()
				return nil, err
			}
		}
		return conn, nil
	}
	listener, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		t.Fatalf("connect the listener: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	if _, err := listener.Exec(ctx, "listen census_flood"); err != nil {
		t.Fatalf("listen: %v", err)
	}
	pid := listener.PgConn().PID()
	// The listener's client never reads again, so notification delivery can block.
	if _, err := store.Pool.Exec(ctx, "select pg_notify('census_flood', repeat('x', 7900) || i) from generate_series(1, 3000) i"); err != nil {
		t.Fatalf("notify: %v", err)
	}
	testwait.Until(t, "the listener's backend to block writing to its client inside a transaction, shown idle", func() (bool, bool) {
		var state, waitEvent *string
		var started *time.Time
		if err := store.Pool.QueryRow(ctx, "select state, wait_event, xact_start from pg_stat_activity where pid = $1", pid).Scan(&state, &waitEvent, &started); err != nil {
			t.Fatalf("read the listener's activity: %v", err)
		}
		held := state != nil && *state == "idle" && waitEvent != nil && *waitEvent == "ClientWrite" && started != nil
		return held, held
	})

	// The transaction is one a concurrent index build in the database waits for.
	if _, err := store.Pool.Exec(ctx, "create table census_flood_built (id integer)"); err != nil {
		t.Fatal(err)
	}
	build, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect the build: %v", err)
	}
	t.Cleanup(func() { _ = build.Close(context.Background()) })
	buildPID := build.PgConn().PID()
	built := make(chan error, 1)
	go func() {
		_, err := build.Exec(ctx, "create index concurrently census_flood_built_id on census_flood_built (id)")
		built <- err
	}()
	testwait.Until(t, "the concurrent build to wait for the listener's transaction", func() (bool, bool) {
		select {
		case err := <-built:
			t.Fatalf("the concurrent build returned (%v) without waiting for the listener's transaction", err)
		default:
		}
		var waits bool
		if err := store.Pool.QueryRow(ctx, `select exists (select from pg_locks w join pg_locks h
			on h.locktype = 'virtualxid' and h.virtualxid = w.virtualxid and h.granted
			where w.pid = $1 and not w.granted and h.pid = $2)`, buildPID, pid).Scan(&waits); err != nil {
			t.Fatalf("read the build's lock wait: %v", err)
		}
		return waits, waits
	})
	if _, err := store.Pool.Exec(ctx, "select pg_cancel_backend($1)", buildPID); err != nil {
		t.Fatalf("cancel the build: %v", err)
	}
	testwait.Receive(t, "the cancelled build to return", built)

	waitUntilOpenFor(t, store, pid, 100*time.Millisecond)
	report, err := census(ctx, url, withCheck("select 0"), pgmigrate.CensusOptions{LongTransaction: 100 * time.Millisecond})
	if err != nil {
		t.Fatalf("census: %v", err)
	}
	if !slices.ContainsFunc(report.LongTransactions, func(s pgmigrate.Session) bool { return s.PID == pid }) {
		t.Errorf("long transactions = %v, want pid %d, the idle session whose transaction delivering notifications a concurrent index build waits for:\n%s", report.LongTransactions, pid, reportText(report))
	}
}
